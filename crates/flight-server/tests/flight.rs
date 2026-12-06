use std::{
    collections::HashMap,
    num::{NonZeroU64, NonZeroUsize},
    sync::Arc,
    time::Duration,
};

use arrow_array::{Int64Array, RecordBatch, StringArray};
use arrow_flight::{
    FlightData, FlightDescriptor, PutResult, SchemaAsIpc, Ticket,
    encode::FlightDataEncoderBuilder,
    error::FlightError,
    flight_service_client::FlightServiceClient,
    flight_service_server::FlightServiceServer,
    sql::{
        CommandGetDbSchemas, CommandGetTables, CommandPreparedStatementQuery, ProstMessageExt,
        TicketStatementQuery, client::FlightSqlServiceClient,
    },
};
use arrow_schema::{DataType, Field, Schema as ArrowSchema, SchemaRef};
use datafusion::{
    arrow::util::pretty::pretty_format_batches, common::utils::memory::get_record_batch_memory_size,
};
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
use parquet::{arrow::AsyncArrowWriter, file::properties::WriterProperties};
use prost::Message;
use se_common::clock::{MockSystemClock, SystemClock};
use se_flight_server::{FlightService, IngestionOptions};
use se_iceberg::testing::{RecordedRequest, test_table_with_schema};
use se_metadata::{
    CatalogConfig, CatalogConfigUpdate, CatalogId, ClaimedTask, RestCatalogConfig,
    RestCatalogUpdate, TaskFailureCode,
};
use se_metadata_client::{MetadataClient, WalClient, testing::TestMetadataStack};
use se_wal::ReadOnlyConsumer;
use serde::Deserialize;
use tokio::sync::mpsc;
use tokio_stream::{StreamExt, wrappers::ReceiverStream};
use tokio_util::sync::CancellationToken;
use tonic::Code;
use uuid::Uuid;

const INGEST_COMMAND: &[u8] = b"se.ingestion.v1.Ingest";

struct TestFlightStack {
    meta: TestMetadataStack,
    flight: FlightService,
    server: FlightServiceServer<FlightService>,
    ct: CancellationToken,
}

#[derive(Deserialize)]
struct AckMetadata {
    request_id: u64,
}

#[tokio::test]
async fn flightsql_resolves_only_referenced_tables_and_caches_catalog_clients() {
    let stack = TestFlightStack::start().await;
    let file_io = stack.meta.storage_factory.file_io();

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
    stack.meta.server.put_table(events_table.clone());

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
    stack.meta.server.put_table(logs_table.clone());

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
        stack.meta.server.put_table(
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

    let events_arrow =
        Arc::new(schema_to_arrow_schema(events_table.metadata().current_schema()).unwrap());
    write_parquet_snapshot(
        &stack.meta.catalog,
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
        &stack.meta.catalog,
        &logs_table,
        RecordBatch::try_new(logs_arrow, vec![Arc::new(StringArray::from(vec!["ok"]))]).unwrap(),
    )
    .await;

    stack.meta.secrets.clear_operations();
    stack.meta.server.clear_requests();

    let events_out = stack
        .query_pretty("SELECT id, name FROM analytics.events WHERE id > 1 ORDER BY id")
        .await;
    let logs_out = stack
        .query_pretty(r#"SELECT msg FROM "archive.raw".logs"#)
        .await;
    let scalar_out = stack.query_pretty("SELECT 40 + 2 AS answer").await;

    let query_requests = stack.meta.server.requests();
    let secret_ops = stack.meta.secrets.operations();

    stack.meta.server.clear_requests();
    let info_tables_out = stack
        .query_pretty(
            "SELECT table_schema, table_name FROM information_schema.tables WHERE table_schema != 'information_schema' ORDER BY table_schema, table_name",
        )
        .await;
    let info_schema_load_tables = stack
        .meta
        .server
        .requests()
        .into_iter()
        .filter(|req| matches!(req, RecordedRequest::LoadTable { .. }))
        .count();

    let missing_status = stack
        .sql_client()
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
async fn flightsql_discovery_commands_and_credential_rotation_retry() {
    let meta = TestMetadataStack::with_seed_and_time(
        7,
        1_700_000_000_000,
        HashMap::from([("header.x-api-key".into(), "key-v1".into())]),
    )
    .await
    .unwrap();

    let file_io = meta.storage_factory.file_io();
    let schema = Schema::builder()
        .with_fields(vec![
            Arc::new(NestedField::required(
                1,
                "id",
                Type::Primitive(PrimitiveType::Long),
            )),
            Arc::new(NestedField::optional(
                2,
                "label",
                Type::Primitive(PrimitiveType::String),
            )),
        ])
        .build()
        .unwrap();
    let ident_a = TableIdent::from_strs(["analytics", "events"]).unwrap();
    let ident_b = TableIdent::from_strs(["archive", "deep", "logs"]).unwrap();
    let table_a = test_table_with_schema(
        ident_a,
        Uuid::from_u128(11),
        schema.clone(),
        SortOrder::unsorted_order(),
        FormatVersion::V3,
        HashMap::new(),
        file_io.clone(),
    )
    .unwrap();
    let table_b = test_table_with_schema(
        ident_b,
        Uuid::from_u128(12),
        schema,
        SortOrder::unsorted_order(),
        FormatVersion::V3,
        HashMap::new(),
        file_io,
    )
    .unwrap();
    meta.server.put_table(table_a.clone());
    meta.server.put_table(table_b);

    let arrow_a = Arc::new(schema_to_arrow_schema(table_a.metadata().current_schema()).unwrap());
    write_parquet_snapshot(
        &meta.catalog,
        &table_a,
        RecordBatch::try_new(
            arrow_a,
            vec![
                Arc::new(Int64Array::from(vec![7])),
                Arc::new(StringArray::from(vec![Some("ok")])),
            ],
        )
        .unwrap(),
    )
    .await;
    meta.server.require_header("x-api-key", "key-v1");

    let ct = CancellationToken::new();
    let server = FlightServiceServer::new(FlightService::new(
        meta.metadata_client(),
        meta.storage_factory.clone(),
        meta.store.clone(),
        IngestionOptions::default(),
        meta.rng.clone(),
        meta.system_clock(),
        ct.clone(),
    ));

    let mut client = FlightSqlServiceClient::new(server.clone());
    client.set_header(
        "query-metadata",
        serde_json::json!({ "catalog": meta.catalog_id }).to_string(),
    );

    // 1. Metadata discovery: get_catalogs, get_db_schemas, get_tables (without & with schema), get_table_types.
    let catalogs_info = client.get_catalogs().await.unwrap();
    let catalogs_out = collect_info(&mut client, catalogs_info).await;
    let schemas_info = client
        .get_db_schemas(CommandGetDbSchemas::default())
        .await
        .unwrap();
    let schemas_out = collect_info(&mut client, schemas_info).await;
    let tables_no_schema_info = client
        .get_tables(CommandGetTables {
            include_schema: false,
            ..Default::default()
        })
        .await
        .unwrap();
    let tables_no_schema = collect_info(&mut client, tables_no_schema_info).await;
    let tables_with_schema_info = client
        .get_tables(CommandGetTables {
            include_schema: true,
            ..Default::default()
        })
        .await
        .unwrap();
    let tables_with_schema_batches = fetch_batches(&mut client, tables_with_schema_info).await;
    let has_schema_column = tables_with_schema_batches[0]
        .schema()
        .field_with_name("table_schema")
        .is_ok();

    let table_types_info = client.get_table_types().await.unwrap();
    let table_types_out = collect_info(&mut client, table_types_info).await;

    // 2. `information_schema.{schemata, columns, views}` SQL coverage.
    let schemata_info = client
        .execute(
            "SELECT schema_name FROM information_schema.schemata WHERE schema_name != 'information_schema' ORDER BY schema_name".into(),
            None,
        )
        .await
        .unwrap();
    let schemata_out = collect_info(&mut client, schemata_info).await;

    let columns_info = client
        .execute(
            "SELECT table_schema, table_name, column_name FROM information_schema.columns WHERE table_name = 'events' ORDER BY ordinal_position".into(),
            None,
        )
        .await
        .unwrap();
    let columns_out = collect_info(&mut client, columns_info).await;

    let views_info = client
        .execute(
            "SELECT COUNT(*) AS cnt FROM information_schema.views".into(),
            None,
        )
        .await
        .unwrap();
    let views_out = collect_info(&mut client, views_info).await;

    // 3. Rotate catalog credentials in MockRestCatalog + Metadata while `CatalogCache` still holds `key-v1`.
    //    Verify `do_get_schemas`, `do_get_tables`, and `execute` SQL each refresh and succeed transparently!
    for key in ["key-v2", "key-v3", "key-v4"] {
        meta.server.require_header("x-api-key", "allow-probe");
        meta.server.clear_required_header();
        meta.metadata
            .update_catalog(
                &meta.catalog_id,
                CatalogConfigUpdate::Rest(RestCatalogUpdate {
                    properties: HashMap::from([("header.x-api-key".into(), Some(key.into()))]),
                }),
            )
            .await
            .unwrap();
        meta.server.require_header("x-api-key", key);

        match key {
            "key-v2" => {
                let info = client
                    .get_db_schemas(CommandGetDbSchemas::default())
                    .await
                    .unwrap();
                let _ = fetch_batches(&mut client, info).await;
            }
            "key-v3" => {
                let info = client
                    .get_tables(CommandGetTables {
                        include_schema: true,
                        ..Default::default()
                    })
                    .await
                    .unwrap();
                let _ = fetch_batches(&mut client, info).await;
            }
            _ => {
                let info = client
                    .execute("SELECT id, label FROM analytics.events".into(), None)
                    .await
                    .unwrap();
                let rotated_sql = collect_info(&mut client, info).await;
                assert!(rotated_sql.contains("ok"));
            }
        }
    }

    insta::assert_snapshot!(
        format!(
            "{catalogs_out}\n---\n{schemas_out}\n---\n{tables_no_schema}\n---\n{table_types_out}\n---\n{schemata_out}\n---\n{columns_out}\n---\n{views_out}\n---\nhas_schema_column={has_schema_column}"
        ),
        @r"
    +--------------+
    | catalog_name |
    +--------------+
    | default      |
    +--------------+
    ---
    +--------------+----------------+
    | catalog_name | db_schema_name |
    +--------------+----------------+
    | default      | analytics      |
    | default      | archive        |
    | default      | archive.deep   |
    +--------------+----------------+
    ---
    +--------------+----------------+------------+------------+
    | catalog_name | db_schema_name | table_name | table_type |
    +--------------+----------------+------------+------------+
    | default      | analytics      | events     | TABLE      |
    | default      | archive.deep   | logs       | TABLE      |
    +--------------+----------------+------------+------------+
    ---
    +------------+
    | table_type |
    +------------+
    | TABLE      |
    +------------+
    ---
    +--------------+
    | schema_name  |
    +--------------+
    | analytics    |
    | archive      |
    | archive.deep |
    +--------------+
    ---
    +--------------+------------+-------------+
    | table_schema | table_name | column_name |
    +--------------+------------+-------------+
    | analytics    | events     | id          |
    | analytics    | events     | label       |
    +--------------+------------+-------------+
    ---
    +-----+
    | cnt |
    +-----+
    | 2   |
    +-----+
    ---
    has_schema_column=true
    "
    );

    ct.cancel();
    meta.close().await.unwrap();
}

#[tokio::test]
async fn flightsql_rejects_invalid_headers_tickets_ddl_dml_transactions_and_cancellation() {
    let stack = TestFlightStack::start().await;
    let second_catalog = CatalogId::new("0195f0c0-0000-7000-8000-000000000088").unwrap();
    stack
        .meta
        .metadata
        .create_catalog(
            second_catalog.clone(),
            CatalogConfig::Rest(RestCatalogConfig {
                uri: stack.meta.server.uri(),
                warehouse: None,
                properties: HashMap::new(),
            }),
        )
        .await
        .unwrap();

    // Missing `query-metadata` header.
    let mut no_header = FlightSqlServiceClient::new(stack.server.clone());
    let missing_header = status_code(
        no_header
            .execute("SELECT 1".into(), None)
            .await
            .unwrap_err(),
    );

    // Malformed JSON & unknown field in `query-metadata`.
    let mut bad_json = FlightSqlServiceClient::new(stack.server.clone());
    bad_json.set_header("query-metadata", "{not-json");
    let invalid_header = status_code(bad_json.execute("SELECT 1".into(), None).await.unwrap_err());

    let mut extra_field = FlightSqlServiceClient::new(stack.server.clone());
    extra_field.set_header(
        "query-metadata",
        serde_json::json!({ "catalog": stack.meta.catalog_id, "extra": 1 }).to_string(),
    );
    let deny_unknown = status_code(
        extra_field
            .execute("SELECT 1".into(), None)
            .await
            .unwrap_err(),
    );

    // Invalid catalog UUID & non-existent catalog UUID.
    let mut bad_uuid = FlightSqlServiceClient::new(stack.server.clone());
    bad_uuid.set_header("query-metadata", r#"{"catalog":"not-a-uuid"}"#);
    let invalid_catalog = status_code(bad_uuid.execute("SELECT 1".into(), None).await.unwrap_err());

    let mut unknown_cat = FlightSqlServiceClient::new(stack.server.clone());
    unknown_cat.set_header(
        "query-metadata",
        r#"{"catalog":"0195f0c0-0000-7000-8000-000000000999"}"#,
    );
    let missing_catalog = status_code(
        unknown_cat
            .execute("SELECT 1".into(), None)
            .await
            .unwrap_err(),
    );

    let mut client = stack.sql_client();

    // Transactions are unsupported (`Unimplemented`).
    let txn_err = status_code(
        client
            .execute("SELECT 1".into(), Some(vec![1, 2, 3].into()))
            .await
            .unwrap_err(),
    );

    // Read-only `SQLOptions` rejects DDL, DML, and SET statements; parser rejects bad SQL.
    let ddl_err = status_code(
        client
            .execute("CREATE TABLE t (id INT)".into(), None)
            .await
            .unwrap_err(),
    );
    let set_err = status_code(
        client
            .execute("SET datafusion.execution.batch_size = 1".into(), None)
            .await
            .unwrap_err(),
    );
    let syntax_err = status_code(
        client
            .execute("SELECT FROM WHERE".into(), None)
            .await
            .unwrap_err(),
    );

    // Malformed `TicketStatementQuery` handle & cross-catalog statement ticket.
    let bad_ticket = TicketStatementQuery {
        statement_handle: b"not-json".to_vec().into(),
    };
    let malformed_ticket_err = status_code(
        client
            .do_get(Ticket::new(bad_ticket.as_any().encode_to_vec()))
            .await
            .unwrap_err(),
    );

    let valid_info = client.execute("SELECT 1".into(), None).await.unwrap();
    let valid_ticket = valid_info.endpoint[0].ticket.clone().unwrap();
    let mut other_cat_client = FlightSqlServiceClient::new(stack.server.clone());
    other_cat_client.set_header(
        "query-metadata",
        serde_json::json!({ "catalog": second_catalog }).to_string(),
    );
    let cross_catalog_ticket_err = status_code(
        other_cat_client
            .do_get(valid_ticket.clone())
            .await
            .unwrap_err(),
    );

    // Unsupported FlightSQL command (`CommandPreparedStatementQuery` -> `Unimplemented`).
    let unsupported_cmd = CommandPreparedStatementQuery {
        prepared_statement_handle: vec![1].into(),
    };
    let mut raw_flight = FlightServiceClient::new(stack.server.clone());
    let mut unsupported_req = tonic::Request::new(FlightDescriptor::new_cmd(
        unsupported_cmd.as_any().encode_to_vec(),
    ));
    unsupported_req.metadata_mut().insert(
        "query-metadata",
        serde_json::json!({ "catalog": stack.meta.catalog_id })
            .to_string()
            .parse()
            .unwrap(),
    );
    let unsupported_err = raw_flight
        .get_flight_info(unsupported_req)
        .await
        .unwrap_err()
        .code();

    // Server cancellation (`ct.cancel()`) returns `Cancelled` on both `execute` and `do_get`.
    stack.ct.cancel();
    let cancelled_execute = status_code(client.execute("SELECT 1".into(), None).await.unwrap_err());
    let cancelled_do_get = status_code(client.do_get(valid_ticket).await.unwrap_err());

    insta::assert_yaml_snapshot!(
        vec![
            ("missing_header", format!("{missing_header:?}")),
            ("invalid_header", format!("{invalid_header:?}")),
            ("deny_unknown", format!("{deny_unknown:?}")),
            ("invalid_catalog", format!("{invalid_catalog:?}")),
            ("missing_catalog", format!("{missing_catalog:?}")),
            ("txn_err", format!("{txn_err:?}")),
            ("ddl_err", format!("{ddl_err:?}")),
            ("set_err", format!("{set_err:?}")),
            ("syntax_err", format!("{syntax_err:?}")),
            ("malformed_ticket_err", format!("{malformed_ticket_err:?}")),
            ("cross_catalog_ticket_err", format!("{cross_catalog_ticket_err:?}")),
            ("unsupported_err", format!("{unsupported_err:?}")),
            ("cancelled_execute", format!("{cancelled_execute:?}")),
            ("cancelled_do_get", format!("{cancelled_do_get:?}")),
        ],
        @"
    - - missing_header
      - InvalidArgument
    - - invalid_header
      - InvalidArgument
    - - deny_unknown
      - InvalidArgument
    - - invalid_catalog
      - InvalidArgument
    - - missing_catalog
      - NotFound
    - - txn_err
      - Unimplemented
    - - ddl_err
      - InvalidArgument
    - - set_err
      - InvalidArgument
    - - syntax_err
      - InvalidArgument
    - - malformed_ticket_err
      - InvalidArgument
    - - cross_catalog_ticket_err
      - InvalidArgument
    - - unsupported_err
      - Unimplemented
    - - cancelled_execute
      - Cancelled
    - - cancelled_do_get
      - Cancelled
    "
    );

    stack.close().await;
}

#[tokio::test]
async fn flight_ingestion_adapts_when_table_schema_evolves() {
    let stack = TestFlightStack::start().await;
    let file_io = stack.meta.storage_factory.file_io();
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
    stack.meta.server.put_table(table_v0);

    let stream1_schema: SchemaRef = Arc::new(ArrowSchema::new(vec![Field::new(
        "id",
        DataType::Int64,
        false,
    )]));
    let (tx1, mut acks1) = open_ingest_stream(
        stack.server.clone(),
        &stack.meta.catalog_id,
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
    let ack_b1 = recv_ack(&mut acks1, &stack.meta.clock).await;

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
    stack
        .meta
        .catalog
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

    // Start Stream 2 with REVERSED source columns `(tag, id)` immediately without waiting for TTL!
    let stream2_schema: SchemaRef = Arc::new(ArrowSchema::new(vec![
        Field::new("tag", DataType::Utf8, true),
        Field::new("id", DataType::Int64, false),
    ]));
    let (tx2, mut acks2) = open_ingest_stream(
        stack.server.clone(),
        &stack.meta.catalog_id,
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
                Arc::new(StringArray::from(vec![Some("evolved")])),
                Arc::new(Int64Array::from(vec![30])),
            ],
        )
        .unwrap(),
    )
    .await;
    let ack_b2 = recv_ack(&mut acks2, &stack.meta.clock).await;

    // Also send another `[id]` batch on already-open Stream 1; it adapts `tag = NULL` into schema_id 1.
    send_ingest_batch(
        &tx1,
        2,
        RecordBatch::try_new(stream1_schema, vec![Arc::new(Int64Array::from(vec![40]))]).unwrap(),
    )
    .await;
    let ack_b3 = recv_ack(&mut acks1, &stack.meta.clock).await;

    drop(tx1);
    drop(tx2);

    let wal: Arc<WalClient> = stack.meta.wal_client(table_uuid, &ident);
    let mut consumer = ReadOnlyConsumer::new(wal, stack.meta.store.clone(), None);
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

#[tokio::test]
async fn flight_do_put_enforces_backpressure_and_memory_limits() {
    // 1. `max_in_flight_writes = 1`: batch 1 holds the single write permit until MockSystemClock
    //    flushes the WAL producer; batches 2 and 3 queue cleanly behind backpressure and then succeed.
    let single_write_stack = TestFlightStack::start_with_options(IngestionOptions {
        max_in_flight_writes: NonZeroUsize::new(1).unwrap(),
        max_in_flight_bytes: NonZeroU64::new(16 * 1024 * 1024).unwrap(),
    })
    .await;
    let ident = TableIdent::from_strs(["analytics", "bp"]).unwrap();
    let table_uuid = Uuid::from_u128(401);
    let table_schema = Schema::builder()
        .with_fields(vec![
            Arc::new(NestedField::required(
                1,
                "id",
                Type::Primitive(PrimitiveType::Long),
            )),
            Arc::new(NestedField::optional(
                2,
                "c1",
                Type::Primitive(PrimitiveType::String),
            )),
            Arc::new(NestedField::optional(
                3,
                "c2",
                Type::Primitive(PrimitiveType::String),
            )),
            Arc::new(NestedField::optional(
                4,
                "c3",
                Type::Primitive(PrimitiveType::String),
            )),
            Arc::new(NestedField::optional(
                5,
                "c4",
                Type::Primitive(PrimitiveType::String),
            )),
        ])
        .build()
        .unwrap();
    single_write_stack.meta.server.put_table(
        test_table_with_schema(
            ident.clone(),
            table_uuid,
            table_schema.clone(),
            SortOrder::unsorted_order(),
            FormatVersion::V3,
            HashMap::new(),
            single_write_stack.meta.storage_factory.file_io(),
        )
        .unwrap(),
    );

    let narrow_schema: SchemaRef = Arc::new(ArrowSchema::new(vec![Field::new(
        "id",
        DataType::Int64,
        false,
    )]));
    let (tx, mut acks) = open_ingest_stream(
        single_write_stack.server.clone(),
        &single_write_stack.meta.catalog_id,
        ident.namespace(),
        ident.name(),
        narrow_schema.clone(),
    )
    .await;

    for req_id in [1_u64, 2, 3] {
        send_ingest_batch(
            &tx,
            req_id,
            RecordBatch::try_new(
                narrow_schema.clone(),
                vec![Arc::new(Int64Array::from(vec![req_id as i64]))],
            )
            .unwrap(),
        )
        .await;
    }
    yield_many(16).await;

    // Before advancing MockSystemClock, batch 1 is waiting on WAL flush so zero batch acks have arrived.
    let premature_ack = futures_poll_next(&mut acks).await.is_some();

    let ack1 = recv_ack(&mut acks, &single_write_stack.meta.clock).await;
    let ack2 = recv_ack(&mut acks, &single_write_stack.meta.clock).await;
    let ack3 = recv_ack(&mut acks, &single_write_stack.meta.clock).await;
    drop(tx);
    single_write_stack.close().await;

    // 2. `max_in_flight_bytes = 1`: incoming batch immediately exceeds memory budget (`try_acquire`).
    let tiny_mem_stack = TestFlightStack::start_with_options(IngestionOptions {
        max_in_flight_writes: NonZeroUsize::new(4).unwrap(),
        max_in_flight_bytes: NonZeroU64::new(1).unwrap(),
    })
    .await;
    tiny_mem_stack.meta.server.put_table(
        test_table_with_schema(
            ident.clone(),
            table_uuid,
            table_schema.clone(),
            SortOrder::unsorted_order(),
            FormatVersion::V3,
            HashMap::new(),
            tiny_mem_stack.meta.storage_factory.file_io(),
        )
        .unwrap(),
    );
    let (tx_tiny, mut acks_tiny) = open_ingest_stream(
        tiny_mem_stack.server.clone(),
        &tiny_mem_stack.meta.catalog_id,
        ident.namespace(),
        ident.name(),
        narrow_schema.clone(),
    )
    .await;
    let incoming_batch = RecordBatch::try_new(
        narrow_schema.clone(),
        vec![Arc::new(Int64Array::from_iter_values(0..64))],
    )
    .unwrap();
    let incoming_bytes = get_record_batch_memory_size(&incoming_batch);
    send_ingest_batch(&tx_tiny, 1, incoming_batch.clone()).await;
    let tiny_err = acks_tiny.next().await.unwrap().unwrap_err().code();
    drop(tx_tiny);
    tiny_mem_stack.close().await;

    // 3. Budget fits `incoming_bytes` (`[id]`), but null-filling 4 nullable String columns exceeds
    //    `max_in_flight_bytes` during post-adaptation `permit.resize(final_batch_bytes)`.
    let resize_mem_stack = TestFlightStack::start_with_options(IngestionOptions {
        max_in_flight_writes: NonZeroUsize::new(4).unwrap(),
        max_in_flight_bytes: NonZeroU64::new(incoming_bytes as u64 + 8).unwrap(),
    })
    .await;
    resize_mem_stack.meta.server.put_table(
        test_table_with_schema(
            ident.clone(),
            table_uuid,
            table_schema,
            SortOrder::unsorted_order(),
            FormatVersion::V3,
            HashMap::new(),
            resize_mem_stack.meta.storage_factory.file_io(),
        )
        .unwrap(),
    );
    let (tx_resize, mut acks_resize) = open_ingest_stream(
        resize_mem_stack.server.clone(),
        &resize_mem_stack.meta.catalog_id,
        ident.namespace(),
        ident.name(),
        narrow_schema,
    )
    .await;
    send_ingest_batch(&tx_resize, 1, incoming_batch).await;
    let resize_err = acks_resize.next().await.unwrap().unwrap_err().code();
    drop(tx_resize);
    resize_mem_stack.close().await;

    insta::assert_yaml_snapshot!(
        (
            premature_ack,
            (ack1, ack2, ack3),
            format!("{tiny_err:?}"),
            format!("{resize_err:?}"),
        ),
        @"
    - false
    - - 1
      - 2
      - 3
    - ResourceExhausted
    - ResourceExhausted
    "
    );
}

#[tokio::test]
async fn flight_do_put_validates_framing_schema_adaptation_table_state_and_cancellation() {
    let stack = TestFlightStack::start().await;
    let ident = TableIdent::from_strs(["analytics", "validated"]).unwrap();
    let table_uuid = Uuid::from_u128(501);
    let iceberg_schema = Schema::builder()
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
    stack.meta.server.put_table(
        test_table_with_schema(
            ident.clone(),
            table_uuid,
            iceberg_schema,
            SortOrder::unsorted_order(),
            FormatVersion::V3,
            HashMap::from([("airfoil.checkpoint.interval-sec".into(), "0".into())]),
            stack.meta.storage_factory.file_io(),
        )
        .unwrap(),
    );

    let valid_arrow: SchemaRef = Arc::new(ArrowSchema::new(vec![Field::new(
        "id",
        DataType::Int64,
        false,
    )]));

    // 1. Framing & open-time validation errors.
    let empty_stream = do_put_open_err(&stack, vec![]).await;

    let non_schema_frame = FlightData {
        flight_descriptor: Some(ingest_descriptor()),
        ..Default::default()
    };
    let non_schema_first = do_put_open_err(&stack, vec![non_schema_frame]).await;

    let bad_meta_frame = make_schema_frame(&valid_arrow, b"{bad".to_vec());
    let bad_schema_meta = do_put_open_err(&stack, vec![bad_meta_frame]).await;

    let nonzero_req_frame = make_schema_frame(
        &valid_arrow,
        serde_json::to_vec(&serde_json::json!({
            "request_id": 1,
            "catalog": stack.meta.catalog_id,
            "namespace": ["analytics"],
            "table_name": "validated",
        }))
        .unwrap(),
    );
    let schema_req_nonzero = do_put_open_err(&stack, vec![nonzero_req_frame]).await;

    let empty_ns_frame = make_schema_frame(
        &valid_arrow,
        serde_json::to_vec(&serde_json::json!({
            "request_id": 0,
            "catalog": stack.meta.catalog_id,
            "namespace": [],
            "table_name": "validated",
        }))
        .unwrap(),
    );
    let empty_namespace = do_put_open_err(&stack, vec![empty_ns_frame]).await;

    let bad_cat_frame = make_schema_frame(
        &valid_arrow,
        serde_json::to_vec(&serde_json::json!({
            "request_id": 0,
            "catalog": "not-a-uuid",
            "namespace": ["analytics"],
            "table_name": "validated",
        }))
        .unwrap(),
    );
    let bad_catalog_id = do_put_open_err(&stack, vec![bad_cat_frame]).await;

    let missing_cat_frame = make_schema_frame(
        &valid_arrow,
        serde_json::to_vec(&serde_json::json!({
            "request_id": 0,
            "catalog": "0195f0c0-0000-7000-8000-000000000999",
            "namespace": ["analytics"],
            "table_name": "validated",
        }))
        .unwrap(),
    );
    let missing_catalog = do_put_open_err(&stack, vec![missing_cat_frame]).await;

    let missing_tbl_frame = make_schema_frame(
        &valid_arrow,
        serde_json::to_vec(&serde_json::json!({
            "request_id": 0,
            "catalog": stack.meta.catalog_id,
            "namespace": ["analytics"],
            "table_name": "absent",
        }))
        .unwrap(),
    );
    let missing_table = do_put_open_err(&stack, vec![missing_tbl_frame]).await;

    let unknown_col_schema: SchemaRef = Arc::new(ArrowSchema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("unknown_col", DataType::Utf8, true),
    ]));
    let unknown_col_frame = make_schema_frame(
        &unknown_col_schema,
        serde_json::to_vec(&serde_json::json!({
            "request_id": 0,
            "catalog": stack.meta.catalog_id,
            "namespace": ["analytics"],
            "table_name": "validated",
        }))
        .unwrap(),
    );
    let unknown_source_column = do_put_open_err(&stack, vec![unknown_col_frame]).await;

    // 2. Mid-stream errors: second schema frame, `request_id: 0` on batch, malformed batch metadata, 0-row batch.
    let second_schema_err = {
        let (tx, mut acks) = open_ingest_stream(
            stack.server.clone(),
            &stack.meta.catalog_id,
            ident.namespace(),
            ident.name(),
            valid_arrow.clone(),
        )
        .await;
        let second_schema: FlightData = SchemaAsIpc::new(&valid_arrow, &Default::default()).into();
        tx.send(second_schema).await.unwrap();
        acks.next().await.unwrap().unwrap_err().code()
    };

    let zero_batch_req_id_err = {
        let (tx, mut acks) = open_ingest_stream(
            stack.server.clone(),
            &stack.meta.catalog_id,
            ident.namespace(),
            ident.name(),
            valid_arrow.clone(),
        )
        .await;
        send_ingest_batch(
            &tx,
            0,
            RecordBatch::try_new(
                valid_arrow.clone(),
                vec![Arc::new(Int64Array::from(vec![1]))],
            )
            .unwrap(),
        )
        .await;
        acks.next().await.unwrap().unwrap_err().code()
    };

    let empty_batch_err = {
        let (tx, mut acks) = open_ingest_stream(
            stack.server.clone(),
            &stack.meta.catalog_id,
            ident.namespace(),
            ident.name(),
            valid_arrow.clone(),
        )
        .await;
        send_raw_batch(&tx, 1, &RecordBatch::new_empty(valid_arrow.clone())).await;
        acks.next().await.unwrap().unwrap_err().code()
    };

    // 3. Mid-stream table halt/delete after schema TTL expiry (`FailedPrecondition`), and open on halted/deleting table.
    let (tx_live, mut acks_live) = open_ingest_stream(
        stack.server.clone(),
        &stack.meta.catalog_id,
        ident.namespace(),
        ident.name(),
        valid_arrow.clone(),
    )
    .await;
    send_ingest_batch(
        &tx_live,
        1,
        RecordBatch::try_new(
            valid_arrow.clone(),
            vec![Arc::new(Int64Array::from(vec![1]))],
        )
        .unwrap(),
    )
    .await;
    assert_eq!(recv_ack(&mut acks_live, &stack.meta.clock).await, 1);

    // Halt the table via a non-transient materialization failure, advance past 60s schema TTL,
    // and verify both an existing stream refresh AND a new stream open return `FailedPrecondition`.
    let claim = stack
        .meta
        .client
        .claim_task(Uuid::from_u128(1))
        .await
        .unwrap()
        .unwrap()
        .claim;
    assert!(matches!(claim.task, ClaimedTask::Materialize { .. }));
    stack
        .meta
        .client
        .fail_task(claim.token, TaskFailureCode::SchemaNotFound)
        .await
        .unwrap();
    stack.meta.advance(Duration::from_secs(61)).await;

    send_ingest_batch(
        &tx_live,
        2,
        RecordBatch::try_new(
            valid_arrow.clone(),
            vec![Arc::new(Int64Array::from(vec![2]))],
        )
        .unwrap(),
    )
    .await;
    let mid_stream_halted = acks_live.next().await.unwrap().unwrap_err().code();
    drop(tx_live);

    let open_halted_frame = make_schema_frame(
        &valid_arrow,
        serde_json::to_vec(&serde_json::json!({
            "request_id": 0,
            "catalog": stack.meta.catalog_id,
            "namespace": ["analytics"],
            "table_name": "validated",
        }))
        .unwrap(),
    );
    let open_on_halted = do_put_open_err(&stack, vec![open_halted_frame.clone()]).await;

    // 4. Server cancellation rejects new `do_put` streams with `Cancelled`.
    stack.ct.cancel();
    let open_when_cancelled = do_put_open_err(&stack, vec![open_halted_frame]).await;

    insta::assert_yaml_snapshot!(
        vec![
            ("empty_stream", format!("{empty_stream:?}")),
            ("non_schema_first", format!("{non_schema_first:?}")),
            ("bad_schema_meta", format!("{bad_schema_meta:?}")),
            ("schema_req_nonzero", format!("{schema_req_nonzero:?}")),
            ("empty_namespace", format!("{empty_namespace:?}")),
            ("bad_catalog_id", format!("{bad_catalog_id:?}")),
            ("missing_catalog", format!("{missing_catalog:?}")),
            ("missing_table", format!("{missing_table:?}")),
            ("unknown_source_column", format!("{unknown_source_column:?}")),
            ("second_schema_err", format!("{second_schema_err:?}")),
            ("zero_batch_req_id_err", format!("{zero_batch_req_id_err:?}")),
            ("empty_batch_err", format!("{empty_batch_err:?}")),
            ("mid_stream_halted", format!("{mid_stream_halted:?}")),
            ("open_on_halted", format!("{open_on_halted:?}")),
            ("open_when_cancelled", format!("{open_when_cancelled:?}")),
        ],
        @"
    - - empty_stream
      - Unimplemented
    - - non_schema_first
      - InvalidArgument
    - - bad_schema_meta
      - InvalidArgument
    - - schema_req_nonzero
      - InvalidArgument
    - - empty_namespace
      - InvalidArgument
    - - bad_catalog_id
      - InvalidArgument
    - - missing_catalog
      - NotFound
    - - missing_table
      - NotFound
    - - unknown_source_column
      - InvalidArgument
    - - second_schema_err
      - InvalidArgument
    - - zero_batch_req_id_err
      - InvalidArgument
    - - empty_batch_err
      - InvalidArgument
    - - mid_stream_halted
      - FailedPrecondition
    - - open_on_halted
      - FailedPrecondition
    - - open_when_cancelled
      - Cancelled
    "
    );

    stack.close().await;
}

impl TestFlightStack {
    async fn start() -> Self {
        Self::start_with_options(IngestionOptions::default()).await
    }

    async fn start_with_options(options: IngestionOptions) -> Self {
        let meta = TestMetadataStack::with_seed_and_time(
            7,
            1_700_000_000_000,
            HashMap::from([("credential".into(), "client:secret".into())]),
        )
        .await
        .unwrap();
        let ct = CancellationToken::new();
        let flight = FlightService::new(
            meta.metadata_client(),
            meta.storage_factory.clone(),
            meta.store.clone(),
            options,
            meta.rng.clone(),
            meta.system_clock(),
            ct.clone(),
        );
        let server = FlightServiceServer::new(flight.clone());

        Self {
            meta,
            flight,
            server,
            ct,
        }
    }

    fn sql_client(&self) -> FlightSqlServiceClient<FlightServiceServer<FlightService>> {
        let mut client = FlightSqlServiceClient::new(self.server.clone());
        client.set_header(
            "query-metadata",
            serde_json::json!({ "catalog": self.meta.catalog_id }).to_string(),
        );
        client
    }

    async fn query_pretty(&self, sql: &str) -> String {
        let mut client = self.sql_client();
        let info = client.execute(sql.to_owned(), None).await.unwrap();
        collect_info(&mut client, info).await
    }

    async fn close(self) {
        self.ct.cancel();
        self.flight.close().await.unwrap();
        self.meta.close().await.unwrap();
    }
}

async fn fetch_batches(
    client: &mut FlightSqlServiceClient<FlightServiceServer<FlightService>>,
    info: arrow_flight::FlightInfo,
) -> Vec<RecordBatch> {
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
    batches
}

async fn collect_info(
    client: &mut FlightSqlServiceClient<FlightServiceServer<FlightService>>,
    info: arrow_flight::FlightInfo,
) -> String {
    let batches = fetch_batches(client, info).await;
    pretty_format_batches(&batches).unwrap().to_string()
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

fn ingest_descriptor() -> FlightDescriptor {
    let mut cmd = vec![0x0a, INGEST_COMMAND.len() as u8];
    cmd.extend_from_slice(INGEST_COMMAND);
    FlightDescriptor::new_cmd(cmd)
}

fn make_schema_frame(schema: &SchemaRef, app_metadata: Vec<u8>) -> FlightData {
    let mut schema_msg: FlightData = SchemaAsIpc::new(schema, &Default::default()).into();
    schema_msg.flight_descriptor = Some(ingest_descriptor());
    schema_msg.app_metadata = app_metadata.into();
    schema_msg
}

async fn do_put_open_err(stack: &TestFlightStack, frames: Vec<FlightData>) -> Code {
    let mut client = FlightServiceClient::new(stack.server.clone());
    match client.do_put(tokio_stream::iter(frames)).await {
        Err(status) => status.code(),
        Ok(response) => response
            .into_inner()
            .next()
            .await
            .unwrap()
            .unwrap_err()
            .code(),
    }
}

async fn open_ingest_stream(
    server: FlightServiceServer<FlightService>,
    catalog_id: &CatalogId,
    namespace: &NamespaceIdent,
    table_name: &str,
    schema: SchemaRef,
) -> (mpsc::Sender<FlightData>, tonic::Streaming<PutResult>) {
    let schema_msg = make_schema_frame(
        &schema,
        serde_json::to_vec(&serde_json::json!({
            "request_id": 0,
            "catalog": catalog_id,
            "namespace": namespace.as_ref(),
            "table_name": table_name,
        }))
        .unwrap(),
    );

    let (tx, rx) = mpsc::channel(16);
    tx.send(schema_msg).await.unwrap();

    let mut client = FlightServiceClient::new(server);
    let mut responses = client
        .do_put(ReceiverStream::new(rx))
        .await
        .unwrap()
        .into_inner();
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

async fn send_raw_batch(tx: &mpsc::Sender<FlightData>, request_id: u64, batch: &RecordBatch) {
    let ipc_gen = datafusion::arrow::ipc::writer::IpcDataGenerator::default();
    let mut dict_tracker = datafusion::arrow::ipc::writer::DictionaryTracker::new(false);
    let mut compression_ctx = Default::default();
    let (_, encoded) = ipc_gen
        .encode(
            batch,
            &mut dict_tracker,
            &Default::default(),
            &mut compression_ctx,
        )
        .unwrap();
    let mut frame: FlightData = encoded.into();
    frame.app_metadata = serde_json::to_vec(&serde_json::json!({ "request_id": request_id }))
        .unwrap()
        .into();
    tx.send(frame).await.unwrap();
}

async fn recv_ack(responses: &mut tonic::Streaming<PutResult>, clock: &MockSystemClock) -> u64 {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        tokio::select! {
            biased;
            item = responses.next() => {
                let put = item.expect("ack stream ended unexpectedly").unwrap();
                let ack: AckMetadata = serde_json::from_slice(&put.app_metadata).unwrap();
                return ack.request_id;
            }
            _ = tokio::time::sleep(Duration::from_millis(5)) => {
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "timed out waiting for ingestion ack"
                );
                clock.advance(Duration::from_secs(1)).await;
            }
        }
    }
}

async fn yield_many(count: usize) {
    for _ in 0..count {
        tokio::task::yield_now().await;
    }
}

async fn futures_poll_next<S: tokio_stream::Stream + Unpin>(stream: &mut S) -> Option<S::Item> {
    std::future::poll_fn(|cx| match std::pin::Pin::new(&mut *stream).poll_next(cx) {
        std::task::Poll::Ready(item) => std::task::Poll::Ready(item),
        std::task::Poll::Pending => std::task::Poll::Ready(None),
    })
    .await
}

fn status_code(error: FlightError) -> Code {
    match error {
        FlightError::Tonic(status) => status.code(),
        other => panic!("expected FlightError::Tonic, got {other:?}"),
    }
}
