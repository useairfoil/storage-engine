use std::{collections::HashMap, sync::Arc, time::Duration};

use arrow_array::{Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema as ArrowSchema};
use iceberg::{
    Catalog, CatalogBuilder, TableCommit, TableIdent, TableRequirement, TableUpdate,
    io::{FileIOBuilder, MemoryStorageFactory, Storage, StorageConfig, StorageFactory},
    puffin::{DELETION_VECTOR_V1, PuffinReader},
    spec::{
        DataContentType, DataFile, DataFileBuilder, DataFileFormat, FormatVersion, MAIN_BRANCH,
        ManifestListWriter, ManifestWriterBuilder, NestedField, Operation, PrimitiveType, Schema,
        Snapshot, SnapshotReference, SnapshotRetention, SortOrder, Struct, Summary,
        TableMetadataBuilder, Type, UnboundPartitionSpec,
    },
    table::Table,
    transaction::Transaction,
};
use iceberg_catalog_rest::{REST_CATALOG_PROP_URI, RestCatalog, RestCatalogBuilder};
use object_store::memory::InMemory;
use parquet::arrow::{ArrowWriter, PARQUET_FIELD_ID_META_KEY};
use reqwest::Url;
use se_common::{
    clock::{DefaultSystemClock, SystemClock},
    rand::SeRand,
};
use se_iceberg::testing::MockRestCatalog;
use se_metadata::{
    CHECKPOINT_INTERVAL_PROPERTY, CatalogConfig, CatalogId, Metadata, RestCatalogConfig,
};
use se_metadata_client::{HttpMetadataClient, WalClient};
use se_secret_store::testing::MockSecretStore;
use se_wal::{Producer, ProducerOptions};
use se_worker::Worker;
use serde::{Deserialize, Serialize};
use slatedb::Db;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

#[derive(Debug, Clone)]
struct SharedMemoryStorageFactory {
    storage: Arc<dyn Storage>,
}

impl Serialize for SharedMemoryStorageFactory {
    fn serialize<S: serde::Serializer>(&self, _: S) -> Result<S::Ok, S::Error> {
        Err(serde::ser::Error::custom("test factory is not serializable"))
    }
}

impl<'de> Deserialize<'de> for SharedMemoryStorageFactory {
    fn deserialize<D: serde::Deserializer<'de>>(_: D) -> Result<Self, D::Error> {
        Err(serde::de::Error::custom(
            "test factory is not deserializable",
        ))
    }
}

#[typetag::serde(name = "se.test.shared_memory_storage_factory")]
impl StorageFactory for SharedMemoryStorageFactory {
    fn build(&self, _: &StorageConfig) -> iceberg::Result<Arc<dyn Storage>> {
        Ok(self.storage.clone())
    }
}

struct WorkerHarness {
    store: Arc<InMemory>,
    clock: Arc<dyn SystemClock>,
    metadata: Metadata,
    metadata_client: Arc<HttpMetadataClient>,
    server: MockRestCatalog,
    catalog_id: CatalogId,
    catalog: RestCatalog,
    storage_factory: Arc<SharedMemoryStorageFactory>,
    ct: CancellationToken,
    server_task: tokio::task::JoinHandle<()>,
    worker_task: Option<tokio::task::JoinHandle<se_worker::Result<()>>>,
}

#[tokio::test]
async fn worker_rebases_upsert_table_across_external_compaction_and_subsequent_upserts()
-> Result<(), Box<dyn std::error::Error>> {
    let mut harness = WorkerHarness::start().await?;
    let ident = TableIdent::from_strs(["test", "users"])?;
    let table_uuid = Uuid::from_u128(101);
    let table = harness.create_upsert_table(ident.clone(), table_uuid)?;
    harness.metadata.resolve_table(&harness.catalog_id, &ident).await?;

    let arrow_schema = Arc::new(ArrowSchema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, false),
    ]));

    // 1. Ingest batch 1 (id=1,2,3) and let worker materialize + reconcile -> S1.
    harness.start_worker();
    harness
        .ingest(
            table_uuid,
            &ident,
            arrow_schema.clone(),
            vec![1, 2, 3],
            vec!["Alice", "Bob", "Carol"],
        )
        .await?;
    harness.wait_for_reconciled(table_uuid, 1).await?;

    // 2. Ingest batch 2 (update id=2 -> "Bob2", insert id=4) -> S2 (F1 + F2 + DV1(F1)).
    harness
        .ingest(
            table_uuid,
            &ident,
            arrow_schema.clone(),
            vec![2, 4],
            vec!["Bob2", "Dave"],
        )
        .await?;
    harness.wait_for_reconciled(table_uuid, 2).await?;
    let s2_table = harness.server.table(&ident).ok_or("missing S2")?;
    let (s2_data, s2_dvs) = live_files(&s2_table).await?;
    assert_eq!(s2_data.len(), 2);
    assert_eq!(s2_dvs.len(), 1);
    let f1_path = s2_dvs[0]
        .referenced_data_file()
        .ok_or("missing F1 target")?;
    let f2 = s2_data
        .iter()
        .find(|f| f.file_path() != f1_path)
        .ok_or("missing F2")?
        .clone();

    // Pause worker so we can materialize rev 3 BEFORE external compaction runs, then reconcile AFTER!
    harness.stop_worker().await?;

    // 3. Ingest batch 3 (update id=1 -> "Alice2", insert id=5) and run ONLY Materialize (rev 3 unreconciled!).
    harness
        .ingest(
            table_uuid,
            &ident,
            arrow_schema.clone(),
            vec![1, 5],
            vec!["Alice2", "Eve"],
        )
        .await?;
    harness.start_worker();
    harness.wait_for_desired(table_uuid, 3).await?;
    // Stop worker before Reconcile's 5s delay fires so rev 3 stays unreconciled!
    harness.stop_worker().await?;
    let pre_compaction_state = harness
        .metadata
        .debug_table(&harness.catalog_id, table_uuid)
        .await?;
    assert_eq!(pre_compaction_state.state.reconciled_revision, 2);
    assert_eq!(pre_compaction_state.state.desired_revision, 3);

    // 4. External engine (e.g. S3 Tables) compacts F1 (dropping deleted id=2) into F_compacted
    //    with rows [(3, "Carol"), (1, "Alice")] while leaving F2 untouched!
    let compacted_path = format!(
        "{}/data/s3-tables-compacted.parquet",
        table.metadata().location().trim_end_matches('/')
    );
    let compacted_file = harness
        .write_compacted_parquet(&s2_table, &compacted_path, vec![3, 1], vec!["Carol", "Alice"])
        .await?;
    let s3_table = harness
        .commit_external_replace(&s2_table, vec![compacted_file, f2.clone()], vec![])
        .await?;
    let s3_id = s3_table.metadata().current_snapshot_id().ok_or("missing S3")?;

    // 5. Restart worker! Reconcile sees S3 != S2 -> requests rebase -> RebaseIndex remaps pk-index
    //    and writes new DV targeting F_compacted (deleting row 1 = id 1) -> Reconcile commits on S3!
    harness.start_worker();
    harness.wait_for_reconciled(table_uuid, 4).await?;

    let s4_table = harness.server.table(&ident).ok_or("missing S4")?;
    assert_eq!(
        s4_table
            .metadata()
            .current_snapshot()
            .and_then(|s| s.parent_snapshot_id()),
        Some(s3_id)
    );
    let (s4_data, s4_dvs) = live_files(&s4_table).await?;
    assert_eq!(s4_data.len(), 3); // F_compacted, F2, F3
    assert!(!s4_data.iter().any(|f| f.file_path() == f1_path));
    assert_eq!(s4_dvs.len(), 1);
    assert_eq!(
        s4_dvs[0].referenced_data_file().as_deref(),
        Some(compacted_path.as_str())
    );
    insta::assert_compact_debug_snapshot!(
        read_dv_positions(&s4_table, &s4_dvs[0]).await?,
        @"[1]"
    );

    // 6. Ingest batch 4 updating id=3 -> "Carol2" (which was remapped to F_compacted@0!).
    //    Worker must emit cumulative DV on F_compacted deleting BOTH row 0 and row 1!
    harness
        .ingest(
            table_uuid,
            &ident,
            arrow_schema,
            vec![3],
            vec!["Carol2"],
        )
        .await?;
    harness.wait_for_reconciled(table_uuid, 5).await?;

    let s5_table = harness.server.table(&ident).ok_or("missing S5")?;
    let (s5_data, s5_dvs) = live_files(&s5_table).await?;
    assert_eq!(s5_data.len(), 4); // F_compacted, F2, F3, F4
    assert_eq!(s5_dvs.len(), 1);
    assert_eq!(
        s5_dvs[0].referenced_data_file().as_deref(),
        Some(compacted_path.as_str())
    );
    insta::assert_compact_debug_snapshot!(
        read_dv_positions(&s5_table, &s5_dvs[0]).await?,
        @"[0, 1]"
    );

    harness.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn worker_halts_table_on_external_non_replace_snapshot_conflict()
-> Result<(), Box<dyn std::error::Error>> {
    let mut harness = WorkerHarness::start().await?;
    let ident = TableIdent::from_strs(["test", "events"])?;
    let table_uuid = Uuid::from_u128(102);
    harness.create_append_table(ident.clone(), table_uuid)?;
    harness.metadata.resolve_table(&harness.catalog_id, &ident).await?;

    let arrow_schema = Arc::new(ArrowSchema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, false),
    ]));

    harness.start_worker();
    harness
        .ingest(table_uuid, &ident, arrow_schema.clone(), vec![1], vec!["one"])
        .await?;
    harness.wait_for_reconciled(table_uuid, 1).await?;
    harness.stop_worker().await?;

    // External engine appends data directly (Operation::Append, NOT Replace!).
    let s1 = harness.server.table(&ident).ok_or("missing S1")?;
    let ext_file = DataFileBuilder::default()
        .content(DataContentType::Data)
        .file_path("memory://events/data/external.parquet".into())
        .file_format(DataFileFormat::Parquet)
        .partition(Struct::empty())
        .partition_spec_id(0)
        .record_count(1)
        .file_size_in_bytes(64)
        .build()?;
    let mut action = Transaction::new(&s1)
        .fast_append()
        .set_commit_uuid(Uuid::new_v4())
        .add_data_files(vec![ext_file])
        .prepare(&s1)
        .await?;
    harness
        .catalog
        .update_table(
            TableCommit::builder()
                .ident(ident.clone())
                .requirements(action.take_requirements())
                .updates(action.take_updates())
                .build(),
        )
        .await?;

    // Ingest batch 2; worker must detect the non-Replace conflict and halt the table.
    harness
        .ingest(table_uuid, &ident, arrow_schema, vec![2], vec!["two"])
        .await?;
    harness.start_worker();
    harness.wait_for_halted(table_uuid).await?;

    let status = harness
        .metadata
        .table_status(&harness.catalog_id, table_uuid)
        .await?;
    insta::assert_yaml_snapshot!(
        (
            status.health,
            status
                .ingestion
                .reconciliation
                .failure
                .map(|f| f.code),
        ),
        @"
    - failing
    - reconciliation_conflict
    "
    );

    harness.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn worker_rebases_append_table_directly_across_external_compaction()
-> Result<(), Box<dyn std::error::Error>> {
    let mut harness = WorkerHarness::start().await?;
    let ident = TableIdent::from_strs(["test", "logs"])?;
    let table_uuid = Uuid::from_u128(103);
    let table = harness.create_append_table(ident.clone(), table_uuid)?;
    harness.metadata.resolve_table(&harness.catalog_id, &ident).await?;

    let arrow_schema = Arc::new(ArrowSchema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, false),
    ]));

    // 1. Ingest batch 1 and reconcile -> S1.
    harness.start_worker();
    harness
        .ingest(table_uuid, &ident, arrow_schema.clone(), vec![1, 2], vec!["a", "b"])
        .await?;
    harness.wait_for_reconciled(table_uuid, 1).await?;
    harness.stop_worker().await?;

    // 2. External engine compacts S1 -> S2 (Operation::Replace).
    let s1_table = harness.server.table(&ident).ok_or("missing S1")?;
    let compacted_path = format!(
        "{}/data/compacted-logs.parquet",
        table.metadata().location().trim_end_matches('/')
    );
    let compacted_file = harness
        .write_compacted_parquet(&s1_table, &compacted_path, vec![1, 2], vec!["a", "b"])
        .await?;
    let s2_table = harness
        .commit_external_replace(&s1_table, vec![compacted_file], vec![])
        .await?;
    let s2_id = s2_table.metadata().current_snapshot_id().ok_or("missing S2")?;

    // 3. Ingest batch 2; worker must detect S2, rebase directly (no index rebase), and commit on S2.
    harness
        .ingest(table_uuid, &ident, arrow_schema, vec![3], vec!["c"])
        .await?;
    harness.start_worker();
    harness.wait_for_reconciled(table_uuid, 2).await?;

    let s3_table = harness.server.table(&ident).ok_or("missing S3")?;
    assert_eq!(
        s3_table
            .metadata()
            .current_snapshot()
            .and_then(|s| s.parent_snapshot_id()),
        Some(s2_id)
    );
    let (s3_data, s3_dvs) = live_files(&s3_table).await?;
    assert_eq!(s3_data.len(), 2); // compacted-logs + batch 2 file
    assert!(s3_dvs.is_empty());

    let debug = harness.metadata.debug_table(&harness.catalog_id, table_uuid).await?;
    assert!(debug.index_rebase_deltas.is_empty());

    harness.shutdown().await?;
    Ok(())
}

impl WorkerHarness {
    async fn start() -> Result<Self, Box<dyn std::error::Error>> {
        let store = Arc::new(InMemory::new());
        let clock: Arc<dyn SystemClock> = Arc::new(DefaultSystemClock::new());
        let db = Db::open("metadata", store.clone()).await?;
        let secrets = Arc::new(MockSecretStore::new());
        let metadata = Metadata::from_db(db, secrets, clock.clone()).await?;
        let server = MockRestCatalog::start().await?;
        let catalog_id = CatalogId::from(Uuid::from_u128(1));
        metadata
            .create_catalog(
                catalog_id.clone(),
                CatalogConfig::Rest(RestCatalogConfig {
                    uri: server.uri(),
                    warehouse: None,
                    properties: HashMap::new(),
                }),
            )
            .await?;

        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let router = se_metadata_server::router(metadata.clone(), clock.clone());
        let ct = CancellationToken::new();
        let server_ct = ct.clone();
        let server_task = tokio::spawn(async move {
            let _ = axum::serve(listener, router)
                .with_graceful_shutdown(async move { server_ct.cancelled().await })
                .await;
        });

        let metadata_client = Arc::new(HttpMetadataClient::new(Url::parse(&format!(
            "http://{addr}"
        ))?));

        let shared_storage = MemoryStorageFactory.build(&StorageConfig::default())?;
        let storage_factory = Arc::new(SharedMemoryStorageFactory {
            storage: shared_storage,
        });
        let catalog = RestCatalogBuilder::default()
            .with_storage_factory(storage_factory.clone())
            .load(
                "test",
                HashMap::from([(REST_CATALOG_PROP_URI.into(), server.uri())]),
            )
            .await?;

        Ok(Self {
            store,
            clock,
            metadata,
            metadata_client,
            server,
            catalog_id,
            catalog,
            storage_factory,
            ct,
            server_task,
            worker_task: None,
        })
    }

    fn create_upsert_table(
        &self,
        ident: TableIdent,
        uuid: Uuid,
    ) -> Result<Table, Box<dyn std::error::Error>> {
        self.create_table(ident, uuid, true)
    }

    fn create_append_table(
        &self,
        ident: TableIdent,
        uuid: Uuid,
    ) -> Result<Table, Box<dyn std::error::Error>> {
        self.create_table(ident, uuid, false)
    }

    fn create_table(
        &self,
        ident: TableIdent,
        uuid: Uuid,
        upsert: bool,
    ) -> Result<Table, Box<dyn std::error::Error>> {
        let mut builder = Schema::builder().with_fields([
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::required(2, "name", Type::Primitive(PrimitiveType::String)).into(),
        ]);
        if upsert {
            builder = builder.with_identifier_field_ids([1]);
        }
        let schema = builder.build()?;
        let metadata = TableMetadataBuilder::new(
            schema,
            UnboundPartitionSpec::default(),
            SortOrder::unsorted_order(),
            format!("memory://{}", ident.name()),
            FormatVersion::V3,
            HashMap::from([(CHECKPOINT_INTERVAL_PROPERTY.into(), "0".into())]),
        )?
        .assign_uuid(uuid)
        .build()?
        .metadata;
        let file_io = FileIOBuilder::new(self.storage_factory.clone()).build();
        let table = Table::builder()
            .runtime(iceberg::Runtime::try_current()?)
            .identifier(ident.clone())
            .metadata_location(format!(
                "memory://{}/metadata/00000-{uuid}.metadata.json",
                ident.name()
            ))
            .metadata(metadata)
            .file_io(file_io)
            .build()?;
        self.server.put_table(table.clone());
        Ok(table)
    }

    async fn ingest(
        &self,
        table_uuid: Uuid,
        ident: &TableIdent,
        schema: Arc<ArrowSchema>,
        ids: Vec<i64>,
        names: Vec<&str>,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let wal = Arc::new(WalClient::new(
            self.metadata_client.clone(),
            self.catalog_id.clone(),
            table_uuid,
            ident.clone(),
        ));
        let producer = Producer::new(
            ProducerOptions::default(),
            self.catalog_id.clone(),
            table_uuid,
            self.store.clone(),
            wal,
            schema.clone(),
            0,
            Arc::new(SeRand::new(42)),
            self.clock.clone(),
        )?;
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(StringArray::from(names)),
            ],
        )?;
        producer.produce(batch).await?;
        producer.flush().await?;
        producer.close().await?;
        Ok(())
    }

    fn start_worker(&mut self) {
        let worker_ct = self.ct.child_token();
        let worker = Worker::new(
            Uuid::new_v4(),
            self.metadata_client.clone(),
            self.store.clone(),
            self.storage_factory.clone(),
            self.clock.clone(),
        );
        self.worker_task = Some(tokio::spawn(async move { worker.run(worker_ct).await }));
    }

    async fn stop_worker(&mut self) -> Result<(), Box<dyn std::error::Error>> {
        if let Some(handle) = self.worker_task.take() {
            handle.abort();
            let _ = handle.await;
        }
        Ok(())
    }

    async fn wait_for_desired(
        &self,
        table_uuid: Uuid,
        revision: u64,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
        loop {
            let state = self
                .metadata
                .debug_table(&self.catalog_id, table_uuid)
                .await?;
            if state.state.desired_revision >= revision {
                return Ok(());
            }
            if tokio::time::Instant::now() > deadline {
                return Err(format!(
                    "timed out waiting for desired_revision >= {revision}, got {}",
                    state.state.desired_revision
                )
                .into());
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    async fn wait_for_reconciled(
        &self,
        table_uuid: Uuid,
        revision: u64,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        loop {
            let state = self
                .metadata
                .debug_table(&self.catalog_id, table_uuid)
                .await?;
            if state.state.halted {
                return Err("table halted unexpectedly".into());
            }
            if state.state.reconciled_revision >= revision {
                return Ok(());
            }
            if tokio::time::Instant::now() > deadline {
                let status = self
                    .metadata
                    .table_status(&self.catalog_id, table_uuid)
                    .await?;
                let apply_err = state.prepared_commit.as_ref().and_then(|prepared| {
                    let current = self.server.table(&state.state.table_ident)?;
                    let commit = TableCommit::builder()
                        .ident(state.state.table_ident.clone())
                        .updates(prepared.updates.clone())
                        .requirements(prepared.requirements.clone())
                        .build();
                    Some(format!("{:?}", commit.apply(current).err()))
                });
                return Err(format!(
                    "timed out waiting for reconciled_revision >= {revision}, got {} (desired={}, apply_err={apply_err:?}, status={status:?})",
                    state.state.reconciled_revision,
                    state.state.desired_revision,
                )
                .into());
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    async fn wait_for_halted(&self, table_uuid: Uuid) -> Result<(), Box<dyn std::error::Error>> {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        loop {
            let state = self
                .metadata
                .debug_table(&self.catalog_id, table_uuid)
                .await?;
            if state.state.halted {
                return Ok(());
            }
            if tokio::time::Instant::now() > deadline {
                return Err("timed out waiting for table to halt".into());
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    async fn write_compacted_parquet(
        &self,
        table: &Table,
        path: &str,
        ids: Vec<i64>,
        names: Vec<&str>,
    ) -> Result<DataFile, Box<dyn std::error::Error>> {
        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("name", DataType::Utf8, false).with_metadata(HashMap::from([(
                PARQUET_FIELD_ID_META_KEY.into(),
                "2".into(),
            )])),
            Field::new("id", DataType::Int64, false).with_metadata(HashMap::from([(
                PARQUET_FIELD_ID_META_KEY.into(),
                "1".into(),
            )])),
        ]));
        let row_count = ids.len() as u64;
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(names)),
                Arc::new(Int64Array::from(ids)),
            ],
        )?;
        let mut buf = Vec::new();
        {
            let mut writer = ArrowWriter::try_new(&mut buf, schema, None)?;
            writer.write(&batch)?;
            writer.close()?;
        }
        let size = buf.len() as u64;
        table
            .file_io()
            .new_output(path)?
            .write(buf.into())
            .await?;

        Ok(DataFileBuilder::default()
            .content(DataContentType::Data)
            .file_path(path.into())
            .file_format(DataFileFormat::Parquet)
            .partition(Struct::empty())
            .partition_spec_id(0)
            .record_count(row_count)
            .file_size_in_bytes(size)
            .build()?)
    }

    async fn commit_external_replace(
        &self,
        table: &Table,
        live_data: Vec<DataFile>,
        live_deletes: Vec<DataFile>,
    ) -> Result<Table, Box<dyn std::error::Error>> {
        let metadata = table.metadata();
        let token = Uuid::new_v4();
        let snapshot_id = i64::from_be_bytes(token.as_bytes()[..8].try_into()?) & i64::MAX;
        let sequence = metadata.next_sequence_number();
        let root = format!(
            "{}/metadata/{token}",
            metadata.location().trim_end_matches('/')
        );
        let mut manifests = Vec::new();
        for (files, is_deletes) in [(live_data, false), (live_deletes, true)] {
            if files.is_empty() {
                continue;
            }
            let builder = ManifestWriterBuilder::new(
                table
                    .file_io()
                    .new_output(format!("{root}-{}.avro", manifests.len()))?,
                Some(snapshot_id),
                metadata.current_schema().clone(),
                metadata.default_partition_spec().as_ref().clone(),
            );
            let mut writer = if is_deletes {
                builder.build_v3_deletes()
            } else {
                builder.build_v3_data()
            };
            for file in files {
                writer.add_file(file, sequence)?;
            }
            manifests.push(writer.write_manifest_file().await?);
        }
        let manifest_list = format!("{root}-list.avro");
        let mut list_writer = ManifestListWriter::v3(
            table.file_io().new_output(&manifest_list)?.writer().await?,
            snapshot_id,
            metadata.current_snapshot_id(),
            sequence,
            Some(metadata.next_row_id()),
        );
        list_writer.add_manifests(manifests.into_iter())?;
        let assigned_rows =
            list_writer.next_row_id().ok_or("missing row ids")? - metadata.next_row_id();
        list_writer.close().await?;

        let snapshot = Snapshot::builder()
            .with_snapshot_id(snapshot_id)
            .with_parent_snapshot_id(metadata.current_snapshot_id())
            .with_sequence_number(sequence)
            .with_schema_id(metadata.current_schema_id())
            .with_manifest_list(manifest_list)
            .with_timestamp_ms(metadata.last_updated_ms() + 1)
            .with_row_range(metadata.next_row_id(), assigned_rows)
            .with_summary(Summary {
                operation: Operation::Replace,
                additional_properties: HashMap::new(),
            })
            .build();

        self.catalog
            .update_table(
                TableCommit::builder()
                    .ident(table.identifier().clone())
                    .requirements(vec![
                        TableRequirement::UuidMatch {
                            uuid: metadata.uuid(),
                        },
                        TableRequirement::RefSnapshotIdMatch {
                            r#ref: MAIN_BRANCH.into(),
                            snapshot_id: metadata.current_snapshot_id(),
                        },
                    ])
                    .updates(vec![
                        TableUpdate::AddSnapshot { snapshot },
                        TableUpdate::SetSnapshotRef {
                            ref_name: MAIN_BRANCH.into(),
                            reference: SnapshotReference::new(
                                snapshot_id,
                                SnapshotRetention::branch(None, None, None),
                            ),
                        },
                    ])
                    .build(),
            )
            .await?;

        Ok(self
            .server
            .table(table.identifier())
            .ok_or("missing updated table")?)
    }

    async fn shutdown(mut self) -> Result<(), Box<dyn std::error::Error>> {
        self.ct.cancel();
        if let Some(handle) = self.worker_task.take() {
            let _ = handle.await;
        }
        let _ = self.server_task.await;
        self.metadata.close().await?;
        Ok(())
    }
}

async fn live_files(table: &Table) -> Result<(Vec<DataFile>, Vec<DataFile>), Box<dyn std::error::Error>> {
    let snapshot = table
        .metadata()
        .current_snapshot()
        .ok_or("missing snapshot")?;
    let list = table.manifest_list_reader(snapshot).load().await?;
    let mut data = Vec::new();
    let mut dvs = Vec::new();
    for manifest in list.entries() {
        let entries = manifest.load_manifest(table.file_io()).await?;
        for entry in entries.entries().iter().filter(|entry| entry.is_alive()) {
            let file = entry.data_file().clone();
            if file.content_type() == DataContentType::Data {
                data.push(file);
            } else {
                dvs.push(file);
            }
        }
    }
    Ok((data, dvs))
}

async fn read_dv_positions(
    table: &Table,
    dv: &DataFile,
) -> Result<Vec<u64>, Box<dyn std::error::Error>> {
    let reader = PuffinReader::new(table.file_io().new_input(dv.file_path())?);
    let metadata = reader.file_metadata().await?;
    let blob_meta = metadata
        .blobs()
        .iter()
        .find(|blob| blob.blob_type() == DELETION_VECTOR_V1)
        .ok_or("missing dv blob")?;
    let blob = reader.blob(blob_meta).await?;
    let data = blob.data();
    let payload_len = u32::from_be_bytes([data[0], data[1], data[2], data[3]]) as usize;
    let payload = &data[4..4 + payload_len];
    let bitmap = roaring::RoaringTreemap::deserialize_from(&payload[4..])?;
    Ok(bitmap.iter().collect())
}
