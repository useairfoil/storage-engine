use std::{collections::HashMap, sync::Arc, time::Duration};

use arrow_array::{Int64Array, RecordBatch, StringArray};
use arrow_flight::{
    FlightClient, FlightData, FlightDescriptor, PutResult, SchemaAsIpc,
    encode::FlightDataEncoderBuilder, error::FlightError,
    flight_service_server::FlightServiceServer, sql::client::FlightSqlServiceClient,
};
use arrow_schema::{DataType, Field, Schema as ArrowSchema, SchemaRef};
use datafusion::arrow::util::pretty::pretty_format_batches;
use futures::stream::BoxStream;
use iceberg::{
    Catalog, NamespaceIdent, TableCommit, TableIdent, TableRequirement, TableUpdate,
    arrow::schema_to_arrow_schema,
    spec::{
        DataContentType, DataFileBuilder, DataFileFormat, FormatVersion, MAIN_BRANCH, NestedField,
        PrimitiveType, Schema, SortOrder, Struct, Type,
    },
    table::Table,
    transaction::Transaction,
};
use object_store::{ObjectStore, memory::InMemory};
use parquet::{arrow::AsyncArrowWriter, file::properties::WriterProperties};
use se_common::{
    clock::{MockSystemClock, SystemClock},
    rand::SeRand,
};
use se_flight_server::FlightService;
use se_iceberg::testing::{
    MockRestCatalog, RecordedRequest, SharedMemoryStorageFactory, test_table_with_schema,
};
use se_metadata::{CatalogConfig, CatalogId, Metadata, RestCatalogConfig};
use se_metadata_client::{HttpMetadataClient, MetadataClient, WalClient};
use se_secret_store::testing::MockSecretStore;
use se_wal::ReadOnlyConsumer;
use serde::Deserialize;
use tokio::sync::mpsc;
use tokio_stream::{StreamExt, wrappers::ReceiverStream};
use tokio_util::{sync::CancellationToken, task::AbortOnDropHandle};
use tonic::{service::Routes, transport::Endpoint};
use uuid::Uuid;

const INGEST_COMMAND: &[u8] = b"se.ingestion.v1.Ingest";

struct TestFlightStack {
    catalog_id: CatalogId,
    server: MockRestCatalog,
    storage_factory: Arc<SharedMemoryStorageFactory>,
    object_store: Arc<dyn ObjectStore>,
    secrets: Arc<MockSecretStore>,
    clock: Arc<MockSystemClock>,
    metadata: Metadata,
    metadata_client: Arc<dyn MetadataClient>,
    flight: FlightService,
    endpoint: String,
    ct: CancellationToken,
    _http_task: AbortOnDropHandle<std::io::Result<()>>,
}

#[derive(Deserialize)]
struct AckMetadata {
    request_id: u64,
}

impl TestFlightStack {
    async fn start() -> Self {
        let server = MockRestCatalog::start().await.unwrap();
        let storage_factory = SharedMemoryStorageFactory::new().unwrap();
        let object_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let secrets = Arc::new(MockSecretStore::new());
        let clock = Arc::new(MockSystemClock::with_time(1_700_000_000_000));
        let sys_clock: Arc<dyn SystemClock> = clock.clone();
        let rng = Arc::new(SeRand::new(7));
        let ct = CancellationToken::new();

        let db = slatedb::Db::builder("metadata", object_store.clone())
            .with_settings(slatedb::config::Settings {
                flush_interval: Some(Duration::from_millis(1)),
                ..Default::default()
            })
            .build()
            .await
            .unwrap();
        let metadata = Metadata::from_db(db, secrets.clone(), sys_clock.clone())
            .await
            .unwrap();

        let catalog_id = CatalogId::from(Uuid::from_u128(1));
        metadata
            .create_catalog(
                catalog_id.clone(),
                CatalogConfig::Rest(RestCatalogConfig {
                    uri: server.uri(),
                    warehouse: Some("memory://warehouse".into()),
                    properties: HashMap::from([("credential".into(), "client:secret".into())]),
                }),
            )
            .await
            .unwrap();

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let endpoint = format!("http://{addr}");
        let metadata_client: Arc<dyn MetadataClient> =
            Arc::new(HttpMetadataClient::new(endpoint.parse().unwrap()));

        let flight = FlightService::new(
            metadata_client.clone(),
            storage_factory.clone(),
            object_store.clone(),
            rng,
            sys_clock.clone(),
            ct.clone(),
        );

        let router = Routes::from(se_metadata_server::router(metadata.clone(), sys_clock))
            .add_service(FlightServiceServer::new(flight.clone()))
            .into_axum_router();

        let http_task =
            AbortOnDropHandle::new(tokio::spawn(
                async move { axum::serve(listener, router).await },
            ));

        Self {
            catalog_id,
            server,
            storage_factory,
            object_store,
            secrets,
            clock,
            metadata,
            metadata_client,
            flight,
            endpoint,
            ct,
            _http_task: http_task,
        }
    }

    async fn sql_client(&self) -> FlightSqlServiceClient<tonic::transport::Channel> {
        let channel = Endpoint::from_shared(self.endpoint.clone())
            .unwrap()
            .connect()
            .await
            .unwrap();
        let mut client = FlightSqlServiceClient::new(channel);
        client.set_header(
            "query-metadata",
            serde_json::json!({ "catalog": self.catalog_id }).to_string(),
        );
        client
    }

    async fn query_pretty(&self, sql: &str) -> String {
        let mut client = self.sql_client().await;
        let info = client.execute(sql.to_owned(), None).await.unwrap();
        let schema = Arc::new(ArrowSchema::try_from(info.clone()).unwrap());
        let mut batches = Vec::new();
        for endpoint in info.endpoint {
            let ticket = endpoint.ticket.unwrap();
            let mut stream = client.do_get(ticket).await.unwrap();
            while let Some(batch) = stream.next().await {
                batches.push(batch.unwrap());
            }
        }
        if batches.is_empty() {
            batches.push(RecordBatch::new_empty(schema));
        }
        pretty_format_batches(&batches).unwrap().to_string()
    }

    async fn close(self) {
        self.ct.cancel();
        self.flight.close().await.unwrap();
        self.metadata.close().await.unwrap();
    }
}

async fn write_parquet_snapshot(catalog: &dyn Catalog, table: &Table, batch: RecordBatch) -> Table {
    let path = format!("{}/data/part-0.parquet", table.metadata().location());
    let mut buffer = Vec::new();
    {
        let mut writer =
            AsyncArrowWriter::try_new(&mut buffer, batch.schema(), Some(WriterProperties::new()))
                .unwrap();
        writer.write(&batch).await.unwrap();
        writer.close().await.unwrap();
    }
    let file_size = buffer.len() as u64;
    table
        .file_io()
        .new_output(&path)
        .unwrap()
        .write(buffer.into())
        .await
        .unwrap();

    let data_file = DataFileBuilder::default()
        .content(DataContentType::Data)
        .file_path(path)
        .file_format(DataFileFormat::Parquet)
        .file_size_in_bytes(file_size)
        .record_count(batch.num_rows() as u64)
        .partition_spec_id(table.metadata().default_partition_spec_id())
        .partition(Struct::empty())
        .build()
        .unwrap();

    let mut action = Transaction::new(table)
        .fast_append()
        .set_commit_uuid(Uuid::from_u128(500))
        .add_data_files(vec![data_file])
        .prepare(table)
        .await
        .unwrap();

    catalog
        .update_table(
            TableCommit::builder()
                .ident(table.identifier().clone())
                .requirements(vec![
                    TableRequirement::UuidMatch {
                        uuid: table.metadata().uuid(),
                    },
                    TableRequirement::RefSnapshotIdMatch {
                        r#ref: MAIN_BRANCH.into(),
                        snapshot_id: table.metadata().current_snapshot_id(),
                    },
                ])
                .updates(action.take_updates())
                .build(),
        )
        .await
        .unwrap()
}

#[tokio::test]
async fn flightsql_resolves_only_referenced_tables_and_caches_catalog_clients() {
    let stack = TestFlightStack::start().await;
    let file_io = stack.storage_factory.file_io();

    let events_schema = Schema::builder()
        .with_fields(vec![
            Arc::new(NestedField::required(
                1,
                "id",
                Type::Primitive(PrimitiveType::Long),
            )),
            Arc::new(NestedField::required(
                2,
                "name",
                Type::Primitive(PrimitiveType::String),
            )),
        ])
        .build()
        .unwrap();
    let events_ident = TableIdent::from_strs(["analytics", "events"]).unwrap();
    let events_table = test_table_with_schema(
        events_ident,
        Uuid::from_u128(101),
        events_schema,
        SortOrder::unsorted_order(),
        FormatVersion::V3,
        HashMap::new(),
        file_io.clone(),
    )
    .unwrap();
    stack.server.put_table(events_table.clone());

    let logs_schema = Schema::builder()
        .with_fields(vec![Arc::new(NestedField::required(
            1,
            "msg",
            Type::Primitive(PrimitiveType::String),
        ))])
        .build()
        .unwrap();
    let logs_ident = TableIdent::from_strs(["archive", "raw", "logs"]).unwrap();
    let logs_table = test_table_with_schema(
        logs_ident,
        Uuid::from_u128(102),
        logs_schema,
        SortOrder::unsorted_order(),
        FormatVersion::V3,
        HashMap::new(),
        file_io.clone(),
    )
    .unwrap();
    stack.server.put_table(logs_table.clone());

    for (ns, name, id) in [
        (vec!["public"], "unreferenced_users", 103_u128),
        (vec!["analytics"], "unreferenced_metrics", 104_u128),
    ] {
        let schema = Schema::builder()
            .with_fields(vec![Arc::new(NestedField::required(
                1,
                "value",
                Type::Primitive(PrimitiveType::String),
            ))])
            .build()
            .unwrap();
        let ident = TableIdent::new(NamespaceIdent::from_strs(ns).unwrap(), name.into());
        stack.server.put_table(
            test_table_with_schema(
                ident,
                Uuid::from_u128(id),
                schema,
                SortOrder::unsorted_order(),
                FormatVersion::V3,
                HashMap::new(),
                file_io.clone(),
            )
            .unwrap(),
        );
    }

    let setup_catalog = CatalogConfig::Rest(RestCatalogConfig {
        uri: stack.server.uri(),
        warehouse: Some("memory://warehouse".into()),
        properties: HashMap::from([("credential".into(), "client:secret".into())]),
    })
    .to_catalog(&stack.catalog_id, stack.storage_factory.clone())
    .await
    .unwrap();

    let events_arrow =
        Arc::new(schema_to_arrow_schema(events_table.metadata().current_schema()).unwrap());
    write_parquet_snapshot(
        setup_catalog.as_ref(),
        &events_table,
        RecordBatch::try_new(
            events_arrow,
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3])),
                Arc::new(StringArray::from(vec!["skip", "alpha", "beta"])),
            ],
        )
        .unwrap(),
    )
    .await;

    let logs_arrow =
        Arc::new(schema_to_arrow_schema(logs_table.metadata().current_schema()).unwrap());
    write_parquet_snapshot(
        setup_catalog.as_ref(),
        &logs_table,
        RecordBatch::try_new(logs_arrow, vec![Arc::new(StringArray::from(vec!["ok"]))]).unwrap(),
    )
    .await;

    stack.secrets.clear_operations();
    stack.server.clear_requests();

    let events_out = stack
        .query_pretty("SELECT id, name FROM analytics.events WHERE id > 1 ORDER BY id")
        .await;
    let logs_out = stack
        .query_pretty(r#"SELECT msg FROM "archive.raw".logs"#)
        .await;
    let scalar_out = stack.query_pretty("SELECT 40 + 2 AS answer").await;

    let query_requests = stack.server.requests();
    let secret_ops = stack.secrets.operations();

    stack.server.clear_requests();
    let info_tables_out = stack
        .query_pretty(
            "SELECT table_schema, table_name FROM information_schema.tables WHERE table_schema != 'information_schema' ORDER BY table_schema, table_name",
        )
        .await;
    let info_schema_load_tables = stack
        .server
        .requests()
        .into_iter()
        .filter(|req| matches!(req, RecordedRequest::LoadTable { .. }))
        .count();

    let missing_status = stack
        .sql_client()
        .await
        .execute("SELECT * FROM analytics.missing_table".into(), None)
        .await
        .unwrap_err();

    insta::assert_snapshot!(
        format!("{events_out}\n---\n{logs_out}\n---\n{scalar_out}\n---\n{info_tables_out}"),
        @r"
    +----+-------+
    | id | name  |
    +----+-------+
    | 2  | alpha |
    | 3  | beta  |
    +----+-------+
    ---
    +-----+
    | msg |
    +-----+
    | ok  |
    +-----+
    ---
    +--------+
    | answer |
    +--------+
    | 42     |
    +--------+
    ---
    +--------------+----------------------+
    | table_schema | table_name           |
    +--------------+----------------------+
    | analytics    | events               |
    | analytics    | unreferenced_metrics |
    | archive.raw  | logs                 |
    | public       | unreferenced_users   |
    +--------------+----------------------+
    "
    );

    insta::assert_debug_snapshot!(
        (
            secret_ops.len(),
            query_requests,
            info_schema_load_tables,
            missing_status.to_string().contains("analytics.missing_table"),
        ),
        @r#"
    (
        0,
        [
            OAuthToken {
                prefix: None,
            },
            Config {
                prefix: None,
            },
            LoadTable {
                prefix: None,
                ident: TableIdent {
                    namespace: NamespaceIdent(
                        [
                            "analytics",
                        ],
                    ),
                    name: "events",
                },
            },
            LoadTable {
                prefix: None,
                ident: TableIdent {
                    namespace: NamespaceIdent(
                        [
                            "analytics",
                        ],
                    ),
                    name: "events",
                },
            },
            LoadTable {
                prefix: None,
                ident: TableIdent {
                    namespace: NamespaceIdent(
                        [
                            "archive",
                            "raw",
                        ],
                    ),
                    name: "logs",
                },
            },
            LoadTable {
                prefix: None,
                ident: TableIdent {
                    namespace: NamespaceIdent(
                        [
                            "archive",
                            "raw",
                        ],
                    ),
                    name: "logs",
                },
            },
        ],
        0,
        true,
    )
    "#
    );

    stack.close().await;
}

#[tokio::test]
async fn flight_ingestion_adapts_when_table_schema_evolves() {
    let stack = TestFlightStack::start().await;
    let file_io = stack.storage_factory.file_io();
    let table_uuid = Uuid::from_u128(303);
    let ident = TableIdent::from_strs(["analytics", "streamed"]).unwrap();

    let schema_v0 = Schema::builder()
        .with_fields(vec![Arc::new(NestedField::required(
            1,
            "id",
            Type::Primitive(PrimitiveType::Long),
        ))])
        .build()
        .unwrap();
    let table_v0 = test_table_with_schema(
        ident.clone(),
        table_uuid,
        schema_v0,
        SortOrder::unsorted_order(),
        FormatVersion::V3,
        HashMap::from([("airfoil.checkpoint.interval-sec".into(), "60".into())]),
        file_io,
    )
    .unwrap();
    stack.server.put_table(table_v0);

    let channel = Endpoint::from_shared(stack.endpoint.clone())
        .unwrap()
        .connect()
        .await
        .unwrap();

    let stream1_schema: SchemaRef = Arc::new(ArrowSchema::new(vec![Field::new(
        "id",
        DataType::Int64,
        false,
    )]));
    let (tx1, mut acks1) = open_ingest_stream(
        channel.clone(),
        &stack.catalog_id,
        ident.namespace(),
        ident.name(),
        stream1_schema.clone(),
    )
    .await;

    send_ingest_batch(
        &tx1,
        1,
        RecordBatch::try_new(
            stream1_schema.clone(),
            vec![Arc::new(Int64Array::from(vec![10, 20]))],
        )
        .unwrap(),
    )
    .await;
    let ack_b1 = recv_ack(&mut acks1, &stack.clock).await;

    // Evolve the Iceberg table schema in-place (adding optional `tag` -> schema_id 1) BEFORE TTL expires.
    let schema_v1 = Schema::builder()
        .with_schema_id(1)
        .with_fields(vec![
            Arc::new(NestedField::required(
                1,
                "id",
                Type::Primitive(PrimitiveType::Long),
            )),
            Arc::new(NestedField::optional(
                2,
                "tag",
                Type::Primitive(PrimitiveType::String),
            )),
        ])
        .build()
        .unwrap();
    let catalog = CatalogConfig::Rest(RestCatalogConfig {
        uri: stack.server.uri(),
        warehouse: Some("memory://warehouse".into()),
        properties: HashMap::from([("credential".into(), "client:secret".into())]),
    })
    .to_catalog(&stack.catalog_id, stack.storage_factory.clone())
    .await
    .unwrap();
    catalog
        .update_table(
            TableCommit::builder()
                .ident(ident.clone())
                .requirements(vec![TableRequirement::UuidMatch { uuid: table_uuid }])
                .updates(vec![
                    TableUpdate::AddSchema { schema: schema_v1 },
                    TableUpdate::SetCurrentSchema { schema_id: -1 },
                ])
                .build(),
        )
        .await
        .unwrap();

    // Start Stream 2 immediately sending the new `(id, tag)` schema without waiting for TTL.
    let stream2_schema: SchemaRef = Arc::new(ArrowSchema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("tag", DataType::Utf8, true),
    ]));
    let (tx2, mut acks2) = open_ingest_stream(
        channel,
        &stack.catalog_id,
        ident.namespace(),
        ident.name(),
        stream2_schema.clone(),
    )
    .await;

    send_ingest_batch(
        &tx2,
        1,
        RecordBatch::try_new(
            stream2_schema,
            vec![
                Arc::new(Int64Array::from(vec![30])),
                Arc::new(StringArray::from(vec![Some("evolved")])),
            ],
        )
        .unwrap(),
    )
    .await;
    let ack_b2 = recv_ack(&mut acks2, &stack.clock).await;

    // Also send another `[id]` batch on already-open Stream 1; it adapts `tag = NULL` into schema_id 1.
    send_ingest_batch(
        &tx1,
        2,
        RecordBatch::try_new(stream1_schema, vec![Arc::new(Int64Array::from(vec![40]))]).unwrap(),
    )
    .await;
    let ack_b3 = recv_ack(&mut acks1, &stack.clock).await;

    drop(tx1);
    drop(tx2);

    let wal = Arc::new(WalClient::new(
        stack.metadata_client.clone(),
        stack.catalog_id.clone(),
        table_uuid,
        ident,
    ));
    let mut consumer = ReadOnlyConsumer::new(wal, stack.object_store.clone(), None);
    let descriptors = consumer.next_descriptors(10).await.unwrap();
    let fetcher = consumer.fetch_handle();

    assert_eq!((ack_b1, ack_b2, ack_b3), (1, 1, 2));

    let mut rendered_wal = Vec::new();
    for descriptor in descriptors {
        let schema_id = descriptor.metadata.schema_id;
        let consumed = fetcher.fetch(descriptor).await.unwrap();
        let table = pretty_format_batches(&consumed.batches).unwrap();
        rendered_wal.push(format!("schema_id={schema_id}\n{table}"));
    }

    insta::assert_snapshot!(rendered_wal.join("\n\n"), @"
    schema_id=0
    +----+
    | id |
    +----+
    | 10 |
    | 20 |
    +----+

    schema_id=1
    +----+---------+
    | id | tag     |
    +----+---------+
    | 30 | evolved |
    +----+---------+

    schema_id=1
    +----+-----+
    | id | tag |
    +----+-----+
    | 40 |     |
    +----+-----+
    ");

    stack.close().await;
}

async fn open_ingest_stream(
    channel: tonic::transport::Channel,
    catalog_id: &CatalogId,
    namespace: &NamespaceIdent,
    table_name: &str,
    schema: SchemaRef,
) -> (
    mpsc::Sender<FlightData>,
    BoxStream<'static, Result<PutResult, FlightError>>,
) {
    let mut schema_msg: FlightData = SchemaAsIpc::new(&schema, &Default::default()).into();
    let mut cmd = vec![0x0a, INGEST_COMMAND.len() as u8];
    cmd.extend_from_slice(INGEST_COMMAND);
    schema_msg.flight_descriptor = Some(FlightDescriptor::new_cmd(cmd));
    schema_msg.app_metadata = serde_json::to_vec(&serde_json::json!({
        "request_id": 0,
        "catalog": catalog_id,
        "namespace": namespace.as_ref(),
        "table_name": table_name,
    }))
    .unwrap()
    .into();

    let (tx, rx) = mpsc::channel(16);
    tx.send(schema_msg).await.unwrap();

    let mut client = FlightClient::new(channel);
    let mut responses = client
        .do_put(ReceiverStream::new(rx).map(Ok))
        .await
        .unwrap();
    let first = responses.next().await.unwrap().unwrap();
    let ack: AckMetadata = serde_json::from_slice(&first.app_metadata).unwrap();
    assert_eq!(ack.request_id, 0);

    (tx, responses)
}

async fn send_ingest_batch(tx: &mpsc::Sender<FlightData>, request_id: u64, batch: RecordBatch) {
    let schema = batch.schema();
    let mut messages = FlightDataEncoderBuilder::new()
        .with_schema(schema)
        .build(tokio_stream::iter([Ok(batch)]));
    // Skip schema message emitted by encoder.
    messages.next().await.unwrap().unwrap();

    let metadata = serde_json::to_vec(&serde_json::json!({ "request_id": request_id })).unwrap();
    while let Some(frame) = messages.next().await {
        let mut frame = frame.unwrap();
        frame.app_metadata = metadata.clone().into();
        tx.send(frame).await.unwrap();
    }
}

async fn recv_ack(
    responses: &mut BoxStream<'static, Result<PutResult, FlightError>>,
    clock: &MockSystemClock,
) -> u64 {
    loop {
        tokio::select! {
            item = responses.next() => {
                let put = item.unwrap().unwrap();
                let ack: AckMetadata = serde_json::from_slice(&put.app_metadata).unwrap();
                return ack.request_id;
            }
            _ = tokio::time::sleep(Duration::from_millis(50)) => {
                clock.advance(Duration::from_secs(1)).await;
            }
        }
    }
}
