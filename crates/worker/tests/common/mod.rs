#![allow(dead_code)]

use std::{
    collections::{BTreeMap, HashMap},
    sync::Arc,
    time::Duration,
};

use arrow_array::RecordBatch;
use futures::TryStreamExt;
use iceberg::{
    Catalog, CatalogBuilder, TableCommit, TableIdent, TableRequirement, TableUpdate,
    spec::{
        DataContentType, DataFile, DataFileBuilder, DataFileFormat, Datum, FormatVersion, Schema,
        SortOrder, Struct,
    },
    table::Table,
};
use iceberg_catalog_rest::{REST_CATALOG_PROP_URI, RestCatalog, RestCatalogBuilder};
use object_store::{ObjectStore, memory::InMemory, path::Path};
use parquet::arrow::{ArrowWriter, arrow_reader::ParquetRecordBatchReaderBuilder};
use reqwest::Url;
use roaring::RoaringTreemap;
use se_common::{
    clock::{DefaultSystemClock, SystemClock},
    rand::SeRand,
};
use se_iceberg::testing::{
    MockRestCatalog, SharedMemoryStorageFactory, commit_external_replace, live_manifest_files,
    read_and_verify_dv, test_table_with_schema,
};
use se_metadata::{
    CHECKPOINT_INTERVAL_PROPERTY, CatalogConfig, CatalogId, ClaimedTask, Metadata,
    ReconciliationOutcome, RestCatalogConfig, TaskClaim, TaskCompletion,
};
use se_metadata_client::{Heartbeat, HttpMetadataClient, MetadataClient, WalClient};
use se_secret_store::testing::MockSecretStore;
use se_wal::{Producer, ProducerOptions};
use se_worker::{Worker, reconciliation};
use slatedb::Db;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

pub struct WorkerHarness {
    pub store: Arc<InMemory>,
    pub clock: Arc<dyn SystemClock>,
    pub metadata: Metadata,
    pub metadata_client: Arc<HttpMetadataClient>,
    pub server: MockRestCatalog,
    pub catalog_id: CatalogId,
    pub catalog: RestCatalog,
    pub storage_factory: Arc<SharedMemoryStorageFactory>,
    ct: CancellationToken,
    server_task: tokio::task::JoinHandle<()>,
    workers: Vec<tokio::task::JoinHandle<se_worker::Result<()>>>,
}

impl WorkerHarness {
    /// Starts an in-memory metadata server, mock REST catalog, and shared storage for worker tests.
    pub async fn start() -> Result<Self, Box<dyn std::error::Error>> {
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
        let storage_factory = SharedMemoryStorageFactory::new()?;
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
            workers: Vec::new(),
        })
    }

    /// Registers an Iceberg v3 table in the mock catalog and resolves it in metadata.
    pub async fn create_table(
        &self,
        ident: TableIdent,
        uuid: Uuid,
        schema: Schema,
        sort_order: SortOrder,
        properties: HashMap<String, String>,
    ) -> Result<Table, Box<dyn std::error::Error>> {
        self.create_table_with_version(
            ident,
            uuid,
            schema,
            sort_order,
            FormatVersion::V3,
            properties,
        )
        .await
    }

    /// Registers an Iceberg table with an explicit format version and resolves it in metadata.
    pub async fn create_table_with_version(
        &self,
        ident: TableIdent,
        uuid: Uuid,
        schema: Schema,
        sort_order: SortOrder,
        format_version: FormatVersion,
        mut properties: HashMap<String, String>,
    ) -> Result<Table, Box<dyn std::error::Error>> {
        properties
            .entry(CHECKPOINT_INTERVAL_PROPERTY.into())
            .or_insert_with(|| "0".into());
        let table = test_table_with_schema(
            ident.clone(),
            uuid,
            schema,
            sort_order,
            format_version,
            properties,
            self.storage_factory.file_io(),
        )?;
        self.server.put_table(table.clone());
        self.metadata
            .resolve_table(&self.catalog_id, &ident)
            .await?;
        Ok(table)
    }

    /// Writes a single Arrow batch with schema ID 0 to the table WAL and flushes it durably.
    pub async fn ingest_batch(
        &self,
        table_uuid: Uuid,
        ident: &TableIdent,
        batch: RecordBatch,
    ) -> Result<(), Box<dyn std::error::Error>> {
        self.ingest_batch_with_schema(table_uuid, ident, 0, batch)
            .await
    }

    /// Writes a single Arrow batch with an explicit Iceberg schema ID to the table WAL.
    pub async fn ingest_batch_with_schema(
        &self,
        table_uuid: Uuid,
        ident: &TableIdent,
        schema_id: i32,
        batch: RecordBatch,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let options = ProducerOptions {
            data_path_prefix: self.table_prefix(table_uuid).join("wal").to_string(),
            ..Default::default()
        };
        let producer = Producer::new(
            options,
            self.catalog_id.clone(),
            table_uuid,
            self.store.clone(),
            self.wal_client(table_uuid, ident),
            batch.schema(),
            schema_id,
            Arc::new(SeRand::new(42)),
            self.clock.clone(),
        )?;
        producer.produce(batch).await?;
        producer.flush().await?;
        producer.close().await?;
        Ok(())
    }

    /// Returns the object-store prefix containing all internal objects for a table.
    pub fn table_prefix(&self, table_uuid: Uuid) -> Path {
        Path::from("catalogs")
            .join(self.catalog_id.to_string())
            .join("tables")
            .join(table_uuid.to_string())
    }

    /// Lists all object paths currently stored under `prefix`.
    pub async fn list_objects(
        &self,
        prefix: &Path,
    ) -> Result<Vec<Path>, Box<dyn std::error::Error>> {
        let metas: Vec<_> = self.store.list(Some(prefix)).try_collect().await?;
        Ok(metas.into_iter().map(|m| m.location).collect())
    }

    /// Builds a WAL client for the given table.
    pub fn wal_client(&self, table_uuid: Uuid, ident: &TableIdent) -> Arc<WalClient> {
        Arc::new(WalClient::new(
            self.metadata_client.clone(),
            self.catalog_id.clone(),
            table_uuid,
            ident.clone(),
        ))
    }

    /// Returns the object-store path for a table's primary-key index.
    pub fn index_path(&self, table_uuid: Uuid) -> Path {
        Path::from("catalogs")
            .join(self.catalog_id.to_string())
            .join("tables")
            .join(table_uuid.to_string())
            .join("pk-index")
    }

    /// Spawns `count` concurrent background workers against this harness.
    pub fn start_workers(&mut self, count: usize) {
        for _ in 0..count {
            let worker_ct = self.ct.child_token();
            let worker = Worker::new(
                Uuid::new_v4(),
                self.metadata_client.clone(),
                self.store.clone(),
                self.storage_factory.clone(),
                self.clock.clone(),
            );
            self.workers
                .push(tokio::spawn(async move { worker.run(worker_ct).await }));
        }
    }

    /// Aborts all running workers immediately to simulate worker shutdown or restart.
    pub async fn stop_workers(&mut self) {
        for handle in self.workers.drain(..) {
            handle.abort();
            let _ = handle.await;
        }
    }

    /// Polls until the table's desired revision reaches at least `revision`.
    pub async fn wait_for_desired(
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

    /// Polls until reconciliation reaches at least `revision` and catches up with desired work.
    pub async fn wait_for_reconciled(
        &self,
        table_uuid: Uuid,
        revision: u64,
    ) -> Result<u64, Box<dyn std::error::Error>> {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        loop {
            let state = self
                .metadata
                .debug_table(&self.catalog_id, table_uuid)
                .await?;
            if state.state.is_halted() {
                let status = self
                    .metadata
                    .table_status(&self.catalog_id, table_uuid)
                    .await?;
                return Err(format!("table halted unexpectedly: {status:?}").into());
            }
            if state.state.reconciled_revision >= revision
                && state.state.reconciled_revision == state.state.desired_revision
                && state.pending_rebase.is_none()
            {
                return Ok(state.state.reconciled_revision);
            }
            if tokio::time::Instant::now() > deadline {
                let status = self
                    .metadata
                    .table_status(&self.catalog_id, table_uuid)
                    .await?;
                return Err(format!(
                    "timed out waiting for reconciled >= {revision} (reconciled={}, desired={}, pending_rebase={:?}, status={status:?})",
                    state.state.reconciled_revision,
                    state.state.desired_revision,
                    state.pending_rebase.as_ref().map(|r| r.id),
                )
                .into());
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Polls until all queued WAL deletions for the table have been garbage collected.
    pub async fn wait_for_wal_gc(
        &self,
        table_uuid: Uuid,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        loop {
            let status = self
                .metadata
                .table_status(&self.catalog_id, table_uuid)
                .await?;
            let state = self
                .metadata
                .debug_table(&self.catalog_id, table_uuid)
                .await?;
            if status.maintenance.wal_gc.pending_batches == 0 && state.state.wal_cleanup().is_none()
            {
                return Ok(());
            }
            if tokio::time::Instant::now() > deadline {
                return Err(format!(
                    "timed out waiting for WAL GC (pending={})",
                    status.maintenance.wal_gc.pending_batches
                )
                .into());
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Polls until a table marked for deletion has been completely removed from metadata.
    pub async fn wait_for_deleted(
        &self,
        table_uuid: Uuid,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        loop {
            match self
                .metadata
                .debug_table(&self.catalog_id, table_uuid)
                .await
            {
                Err(se_metadata::Error::TableNotResolved(_)) => return Ok(()),
                Ok(_) => {}
                Err(err) => return Err(err.into()),
            }
            if tokio::time::Instant::now() > deadline {
                return Err("timed out waiting for table deletion".into());
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Polls until a materialization failure is recorded in table status.
    pub async fn wait_for_materialization_failure(
        &self,
        table_uuid: Uuid,
    ) -> Result<se_metadata::TableStatus, Box<dyn std::error::Error>> {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        loop {
            let status = self
                .metadata
                .table_status(&self.catalog_id, table_uuid)
                .await?;
            if status.ingestion.materialization.failure.is_some() {
                return Ok(status);
            }
            if tokio::time::Instant::now() > deadline {
                return Err("timed out waiting for materialization failure".into());
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Polls until the table is marked halted in metadata.
    pub async fn wait_for_halted(
        &self,
        table_uuid: Uuid,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        loop {
            let state = self
                .metadata
                .debug_table(&self.catalog_id, table_uuid)
                .await?;
            if state.state.is_halted() {
                return Ok(());
            }
            if tokio::time::Instant::now() > deadline {
                return Err("timed out waiting for table to halt".into());
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// Claims the next non-WAL-GC task claim, completing any background GC tasks encountered.
    pub async fn claim_foreground(
        &self,
        worker_id: Uuid,
    ) -> Result<TaskClaim, Box<dyn std::error::Error>> {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
        loop {
            if let Some(claimed) = self.metadata_client.claim_task(worker_id).await? {
                let claim = claimed.claim;
                if matches!(claim.task, ClaimedTask::GarbageCollectWal { .. }) {
                    self.metadata_client
                        .complete_task(claim.token, TaskCompletion::GarbageCollectWal)
                        .await?;
                    continue;
                }
                return Ok(claim);
            }
            if tokio::time::Instant::now() > deadline {
                return Err("timed out claiming foreground task".into());
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Drives one foreground reconciliation task, committing or requesting a rebase on external rewrites.
    pub async fn drive_reconcile_once(&self) -> Result<(), Box<dyn std::error::Error>> {
        let claim = self.claim_foreground(Uuid::new_v4()).await?;
        let ClaimedTask::Reconcile(input) = claim.task else {
            return Err(format!("expected Reconcile task, got {:?}", claim.task).into());
        };
        let plan = input.plan;
        let table = self.catalog.load_table(&claim.token.table_ident).await?;

        if table.metadata().current_snapshot_id() != plan.base_snapshot_id {
            let plan_id = plan.id.to_string();
            let target_revision = plan.target_revision.to_string();
            let outcome = se_iceberg::snapshot::inspect_external_snapshots(
                &table,
                plan.base_snapshot_id,
                (se_metadata::RECONCILIATION_ID_PROPERTY, &plan_id),
                (se_metadata::REVISION_PROPERTY, &target_revision),
            )
            .await?;
            let se_iceberg::snapshot::ExternalSnapshotOutcome::PureRewrite(rewrite) = outcome
            else {
                return Err(format!("unexpected external snapshot outcome: {outcome:?}").into());
            };
            let request = reconciliation::build_rebase_request(&table, rewrite)?;
            self.metadata_client
                .complete_task(
                    claim.token,
                    TaskCompletion::Reconcile(ReconciliationOutcome::Rebase(request)),
                )
                .await?;
            return Ok(());
        }

        let commit = reconciliation::prepare_reconciliation(
            &table,
            &plan,
            &input.files,
            &input.added_vectors,
            &input.removed_vectors,
            &Heartbeat::new(|| async { Ok(()) }),
        )
        .await?;
        self.metadata_client
            .complete_task(
                claim.token,
                TaskCompletion::Reconcile(ReconciliationOutcome::Commit(commit)),
            )
            .await?;
        Ok(())
    }

    /// Commits a schema evolution (`AddSchema` + `SetCurrentSchema`) against the catalog.
    pub async fn evolve_schema(
        &self,
        ident: &TableIdent,
        schema: Schema,
    ) -> Result<Table, Box<dyn std::error::Error>> {
        let table = self.catalog.load_table(ident).await?;
        let schema_id = schema.schema_id();
        self.catalog
            .update_table(
                TableCommit::builder()
                    .ident(ident.clone())
                    .requirements(vec![TableRequirement::UuidMatch {
                        uuid: table.metadata().uuid(),
                    }])
                    .updates(vec![
                        TableUpdate::AddSchema { schema },
                        TableUpdate::SetCurrentSchema { schema_id },
                    ])
                    .build(),
            )
            .await?;
        Ok(self.catalog.load_table(ident).await?)
    }

    /// Commits an external `Operation::Replace` snapshot and returns the updated table.
    pub async fn commit_external_replace(
        &self,
        table: &Table,
        live_data: Vec<DataFile>,
        live_deletes: Vec<DataFile>,
    ) -> Result<Table, Box<dyn std::error::Error>> {
        commit_external_replace(&self.catalog, table, live_data, live_deletes).await?;
        Ok(self.catalog.load_table(table.identifier()).await?)
    }

    /// Shuts down workers, the metadata server, and the metadata database cleanly.
    pub async fn shutdown(mut self) -> Result<(), Box<dyn std::error::Error>> {
        self.ct.cancel();
        for handle in self.workers.drain(..) {
            let _ = handle.await;
        }
        let _ = self.server_task.await;
        self.metadata.close().await?;
        Ok(())
    }
}

/// Writes an Arrow batch to a Parquet file in the table's FileIO and returns its `DataFile` metadata.
pub async fn write_parquet(
    table: &Table,
    path: &str,
    batch: &RecordBatch,
) -> Result<DataFile, Box<dyn std::error::Error>> {
    let mut buf = Vec::new();
    {
        let mut writer = ArrowWriter::try_new(&mut buf, batch.schema(), None)?;
        writer.write(batch)?;
        writer.close()?;
    }
    let size = buf.len() as u64;
    table.file_io().new_output(path)?.write(buf.into()).await?;

    Ok(DataFileBuilder::default()
        .content(DataContentType::Data)
        .file_path(path.into())
        .file_format(DataFileFormat::Parquet)
        .partition(Struct::empty())
        .partition_spec_id(0)
        .record_count(batch.num_rows() as u64)
        .file_size_in_bytes(size)
        .build()?)
}

/// Reads a Parquet data file, verifying its size and returning field-ID column indices and batches.
pub async fn read_parquet_batches(
    table: &Table,
    file: &DataFile,
) -> Result<(HashMap<i32, usize>, Vec<RecordBatch>), Box<dyn std::error::Error>> {
    let bytes = table.file_io().new_input(file.file_path())?.read().await?;
    assert_eq!(
        bytes.len() as u64,
        file.file_size_in_bytes(),
        "Parquet file size mismatch for {}",
        file.file_path()
    );

    let builder = ParquetRecordBatchReaderBuilder::try_new(bytes)?;
    let parquet_schema = builder.parquet_schema();
    let mut id_to_col = HashMap::new();
    for idx in 0..parquet_schema.num_columns() {
        let field_id = parquet_schema.column(idx).self_type().get_basic_info().id();
        id_to_col.insert(field_id, idx);
    }

    let batches = builder.build()?.collect::<Result<Vec<_>, _>>()?;
    Ok((id_to_col, batches))
}

/// Loads a table's live files and verifies Iceberg v3 manifest and Puffin deletion vector invariants.
pub async fn verify_snapshot_files(
    catalog: &RestCatalog,
    ident: &TableIdent,
) -> Result<
    (
        Table,
        BTreeMap<String, DataFile>,
        BTreeMap<String, RoaringTreemap>,
    ),
    Box<dyn std::error::Error>,
> {
    let table = catalog.load_table(ident).await?;
    let (live_data, live_dvs) = live_manifest_files(&table).await?;

    let mut data_by_path = BTreeMap::new();
    for file in live_data {
        let path = file.file_path().to_owned();
        assert!(
            data_by_path.insert(path.clone(), file).is_none(),
            "duplicate live data file in manifests: {path}"
        );
    }

    let mut dvs_by_target = BTreeMap::new();
    for dv in live_dvs {
        let target = dv
            .referenced_data_file()
            .ok_or("live deletion vector missing referenced_data_file")?;
        let target_file = data_by_path.get(&target).ok_or_else(|| {
            format!("orphan deletion vector references non-live data file: {target}")
        })?;
        let bitmap = read_and_verify_dv(&table, &dv).await?;
        for pos in bitmap.iter() {
            assert!(
                pos < target_file.record_count(),
                "DV position {pos} out of bounds for {target} (rows={})",
                target_file.record_count()
            );
        }
        assert!(
            dvs_by_target.insert(target.clone(), bitmap).is_none(),
            "multiple live deletion vectors for the same data file: {target}"
        );
    }

    Ok((table, data_by_path, dvs_by_target))
}

/// Verifies Iceberg `lower_bounds` and `upper_bounds` for an `i64` column when populated.
pub fn assert_long_bounds(file: &DataFile, field_id: i32, values: impl IntoIterator<Item = i64>) {
    let mut iter = values.into_iter();
    let Some(first) = iter.next() else {
        return;
    };
    let (min, max) = iter.fold((first, first), |(lo, hi), v| (lo.min(v), hi.max(v)));

    if let Some(lower) = file.lower_bounds().get(&field_id) {
        assert_eq!(
            lower,
            &Datum::long(min),
            "lower_bound mismatch for field {field_id} in {}",
            file.file_path()
        );
    }
    if let Some(upper) = file.upper_bounds().get(&field_id) {
        assert_eq!(
            upper,
            &Datum::long(max),
            "upper_bound mismatch for field {field_id} in {}",
            file.file_path()
        );
    }
}

/// Verifies Iceberg `lower_bounds` and `upper_bounds` for a `String` column when populated.
pub fn assert_string_bounds<'a>(
    file: &DataFile,
    field_id: i32,
    values: impl IntoIterator<Item = &'a str>,
) {
    let mut iter = values.into_iter();
    let Some(first) = iter.next() else {
        return;
    };
    let (min, max) = iter.fold((first, first), |(lo, hi), v| (lo.min(v), hi.max(v)));

    if let Some(lower) = file.lower_bounds().get(&field_id) {
        assert!(
            lower <= &Datum::string(min),
            "lower_bound {lower:?} > actual min {min:?} for field {field_id} in {}",
            file.file_path()
        );
    }
    if let Some(upper) = file.upper_bounds().get(&field_id) {
        assert!(
            upper >= &Datum::string(max),
            "upper_bound {upper:?} < actual max {max:?} for field {field_id} in {}",
            file.file_path()
        );
    }
}

/// Asserts two maps are equal, printing a concise 5-entry sample diff on mismatch.
pub fn assert_map_eq<K, V>(actual: &BTreeMap<K, V>, expected: &BTreeMap<K, V>, context: &str)
where
    K: Ord + std::fmt::Debug,
    V: Eq + std::fmt::Debug,
{
    if actual == expected {
        return;
    }

    let missing_or_wrong: Vec<_> = expected
        .iter()
        .filter(|(k, v)| actual.get(*k) != Some(*v))
        .take(5)
        .map(|(k, v)| (k, v, actual.get(k)))
        .collect();
    let extra: Vec<_> = actual
        .iter()
        .filter(|(k, _)| !expected.contains_key(*k))
        .take(5)
        .collect();

    panic!(
        "{context}: actual_len={}, expected_len={}, missing_or_wrong(sample)={missing_or_wrong:?}, extra(sample)={extra:?}",
        actual.len(),
        expected.len()
    );
}
