#![allow(dead_code)]

use std::{
    collections::{BTreeMap, HashMap},
    sync::Arc,
    time::Duration,
};

use chrono::DateTime;
use iceberg::{
    TableIdent,
    spec::{DataContentType, DataFileBuilder, DataFileFormat, FormatVersion, Struct},
    table::Table,
};
use object_store::memory::InMemory;
use se_common::{
    clock::{MockSystemClock, SystemClock},
    id::IdGenerator,
    rand::SeRand,
};
use se_iceberg::testing::{MockRestCatalog, test_table};
use se_metadata::{
    CHECKPOINT_INTERVAL_PROPERTY, CatalogConfig, CatalogId, ClaimedTask, DataFileMetadata,
    DeletionVectorReplacement, Error, MaterializationResult, Metadata, PreparedCommit,
    RECONCILIATION_ID_PROPERTY, REVISION_PROPERTY, ReconciliationInput, ReconciliationOutcome,
    RestCatalogConfig, TaskClaim, TaskCompletion, TaskToken,
};
use se_secret_store::testing::MockSecretStore;
use slatedb::Db;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

pub struct TestEnvironment {
    pub store: Arc<InMemory>,
    pub db: Db,
    pub secrets: Arc<MockSecretStore>,
    pub rng: Arc<SeRand>,
    pub clock: Arc<MockSystemClock>,
    pub server: MockRestCatalog,
    pub metadata: Metadata,
}

pub struct TableFixture {
    pub env: TestEnvironment,
    pub catalog: CatalogId,
    pub table: Table,
}

/// Returns the default test table identifier for a UUID.
pub fn table_ident(uuid: Uuid) -> TableIdent {
    // PANIC: Fixed namespace and UUID string form a valid Iceberg table identifier.
    TableIdent::from_strs(["test", &uuid.to_string()]).expect("valid test table ident")
}

/// Resolves a test table through the provided mock Iceberg REST catalog.
pub async fn resolve(
    metadata: &Metadata,
    server: &MockRestCatalog,
    catalog: &CatalogId,
    uuid: Uuid,
) -> Result<TableIdent, Box<dyn std::error::Error>> {
    resolve_with_properties(
        metadata,
        server,
        catalog,
        uuid,
        HashMap::from([(CHECKPOINT_INTERVAL_PROPERTY.into(), "15".into())]),
    )
    .await
}

/// Resolves a test table with custom Iceberg properties through the provided mock catalog.
pub async fn resolve_with_properties(
    metadata: &Metadata,
    server: &MockRestCatalog,
    catalog: &CatalogId,
    uuid: Uuid,
    properties: HashMap<String, String>,
) -> Result<TableIdent, Box<dyn std::error::Error>> {
    let ident = TableIdent::from_strs(["test", &uuid.to_string()])?;
    let table = test_table(ident.clone(), uuid, FormatVersion::V2, properties)?;
    server.put_table(table);

    if metadata.get_catalog(catalog).await?.is_none() {
        let config = CatalogConfig::Rest(RestCatalogConfig {
            uri: server.uri(),
            warehouse: None,
            properties: HashMap::new(),
        });
        metadata.create_catalog(catalog.clone(), config).await?;
    }

    assert_eq!(metadata.resolve_table(catalog, &ident).await?.uuid(), uuid);

    Ok(ident)
}

/// Completes independent WAL cleanup before returning foreground work.
pub async fn claim_foreground(
    metadata: &Metadata,
    worker: Uuid,
) -> Result<Option<TaskClaim>, se_metadata::Error> {
    loop {
        let claim = metadata.claim_task(worker).await?;

        match claim {
            Some(claim) if matches!(claim.task, ClaimedTask::GarbageCollectWal { .. }) => {
                metadata
                    .complete_task(&claim.token, TaskCompletion::GarbageCollectWal)
                    .await?;
            }
            claim => return Ok(claim),
        }
    }
}

/// Builds an empty materialization result matching the supplied claim.
pub fn empty_materialization_result(claim: &TaskClaim) -> Result<MaterializationResult, Error> {
    let ClaimedTask::Materialize {
        range, schema_id, ..
    } = claim.task
    else {
        return Err(Error::InvalidTaskResult);
    };

    Ok(MaterializationResult {
        range,
        schema_id,
        index_delta: None,
        data_files: Vec::new(),
        deletion_vectors: Vec::new(),
    })
}

/// Completes a materialization claim with no data files or deletion vectors.
pub async fn complete_empty_materialization(
    metadata: &Metadata,
    claim: &TaskClaim,
) -> Result<(), Error> {
    let result = empty_materialization_result(claim)?;
    metadata
        .complete_task(&claim.token, TaskCompletion::Materialize(result))
        .await
}

impl TestEnvironment {
    /// Creates an isolated test environment with its mock clock initialized to `1000` ms.
    pub async fn new() -> Result<Self, Box<dyn std::error::Error>> {
        Self::with_time(1_000).await
    }

    /// Creates an isolated test environment with its mock clock initialized to `timestamp_ms`.
    pub async fn with_time(timestamp_ms: i64) -> Result<Self, Box<dyn std::error::Error>> {
        let store = Arc::new(InMemory::new());
        let db = open_test_db(store.clone()).await?;
        let secrets = Arc::new(MockSecretStore::new());
        let rng = Arc::new(SeRand::new(42));
        let clock = Arc::new(MockSystemClock::with_time(timestamp_ms));
        let server = MockRestCatalog::start().await?;
        let metadata =
            Metadata::from_db(db.clone(), secrets.clone(), rng.clone(), clock.clone()).await?;

        Ok(Self {
            store,
            db,
            secrets,
            rng,
            clock,
            server,
            metadata,
        })
    }

    /// Resolves a test table through this environment's mock catalog.
    pub async fn resolve(
        &self,
        catalog: &CatalogId,
        uuid: Uuid,
    ) -> Result<TableIdent, Box<dyn std::error::Error>> {
        resolve(&self.metadata, &self.server, catalog, uuid).await
    }

    /// Resolves a test table with custom Iceberg properties through this environment's mock catalog.
    pub async fn resolve_with_properties(
        &self,
        catalog: &CatalogId,
        uuid: Uuid,
        properties: HashMap<String, String>,
    ) -> Result<TableIdent, Box<dyn std::error::Error>> {
        resolve_with_properties(&self.metadata, &self.server, catalog, uuid, properties).await
    }

    /// Closes and reopens the metadata database against the same object store, secrets, and clock.
    pub async fn reopen(&mut self) -> Result<(), Box<dyn std::error::Error>> {
        self.metadata.close().await?;
        let db = open_test_db(self.store.clone()).await?;
        self.metadata = Metadata::from_db(
            db.clone(),
            self.secrets.clone(),
            self.rng.clone(),
            self.clock.clone(),
        )
        .await?;
        self.db = db;

        Ok(())
    }
}

/// Builds sample Parquet data file metadata under `memory://table/data/{name}.parquet`.
pub fn sample_file(name: &str) -> DataFileMetadata {
    DataFileMetadata {
        path: format!("memory://table/data/{name}.parquet"),
        format: DataFileFormat::Parquet,
        size: 100,
        num_rows: 10,
        partition_spec_id: 0,
        partition: BTreeMap::new(),
        sort_order_id: Some(0),
        column_sizes: BTreeMap::new(),
        value_counts: BTreeMap::new(),
        null_value_counts: BTreeMap::new(),
        nan_value_counts: BTreeMap::new(),
        lower_bounds: BTreeMap::new(),
        upper_bounds: BTreeMap::new(),
    }
}

/// Prepares an Iceberg append commit for all data files in `input`.
pub async fn prepare_append(
    table: &Table,
    input: &ReconciliationInput,
) -> Result<PreparedCommit, Box<dyn std::error::Error>> {
    let files = input
        .files
        .iter()
        .map(|file| {
            DataFileBuilder::default()
                .content(DataContentType::Data)
                .file_path(file.metadata.path.clone())
                .file_format(file.metadata.format)
                .partition(Struct::empty())
                .partition_spec_id(file.metadata.partition_spec_id)
                .record_count(file.metadata.num_rows)
                .file_size_in_bytes(file.metadata.size)
                .build()
        })
        .collect::<Result<Vec<_>, _>>()?;

    let prepared = se_iceberg::snapshot::prepare_append(
        table,
        input.plan.id,
        files,
        HashMap::from([
            (RECONCILIATION_ID_PROPERTY.into(), input.plan.id.to_string()),
            (
                REVISION_PROPERTY.into(),
                input.plan.target_revision.to_string(),
            ),
        ]),
        Arc::new(MockSystemClock::with_time(
            table.metadata().last_updated_ms() + 1,
        )),
        CancellationToken::new(),
    )
    .await?;

    Ok(PreparedCommit {
        updates: prepared.updates,
        requirements: prepared.requirements,
    })
}

impl TableFixture {
    /// Creates a test environment with a single resolved V3 Iceberg table.
    pub async fn new() -> Result<Self, Box<dyn std::error::Error>> {
        let env = TestEnvironment::new().await?;
        let catalog = CatalogId::from(Uuid::from_u128(1));
        let table = test_table(
            TableIdent::from_strs(["test", "table"])?,
            Uuid::from_u128(42),
            FormatVersion::V3,
            HashMap::from([(CHECKPOINT_INTERVAL_PROPERTY.into(), "15".into())]),
        )?;
        env.server.put_table(table.clone());

        let config = CatalogConfig::Rest(RestCatalogConfig {
            uri: env.server.uri(),
            warehouse: None,
            properties: HashMap::new(),
        });
        env.metadata.create_catalog(catalog.clone(), config).await?;
        env.metadata
            .resolve_table(&catalog, table.identifier())
            .await?;

        Ok(Self {
            env,
            catalog,
            table,
        })
    }

    /// Advances the mock clock by `delta_ms` milliseconds.
    pub fn advance_clock(&self, delta_ms: i64) {
        self.env
            .clock
            .set(self.env.clock.now().timestamp_millis() + delta_ms);
    }

    /// Loads the latest table metadata from the mock REST catalog.
    pub fn published_table(&self) -> Table {
        self.env
            .server
            .table(self.table.identifier())
            .expect("table registered in mock catalog")
    }

    /// Reads the table's metadata debug state.
    pub async fn debug_table(&self) -> Result<se_metadata::TableDebugState, se_metadata::Error> {
        self.env
            .metadata
            .debug_table(&self.catalog, self.table.metadata().uuid())
            .await
    }

    /// Appends a dummy WAL batch for this table.
    pub async fn append_wal_batch(&self) -> Result<(), Box<dyn std::error::Error>> {
        let batch_id = self.env.rng.rng().gen_uuid();
        let location = format!("wal/{batch_id}.batch");
        self.env
            .metadata
            .wal_append(
                &self.catalog,
                self.table.metadata().uuid(),
                self.table.identifier(),
                0,
                &location,
                DateTime::from_timestamp_millis(1_000).expect("valid timestamp"),
                64,
            )
            .await?;
        Ok(())
    }

    /// Appends a WAL batch, claims materialization, and completes it with the supplied outputs.
    pub async fn materialize(
        &self,
        data_files: Vec<DataFileMetadata>,
        deletion_vectors: Vec<DeletionVectorReplacement>,
        with_index_delta: bool,
    ) -> Result<(), Box<dyn std::error::Error>> {
        self.append_wal_batch().await?;
        self.advance_clock(15_000);
        let task = claim_foreground(&self.env.metadata, Uuid::from_u128(1))
            .await?
            .ok_or("missing materialization task")?;
        let ClaimedTask::Materialize {
            range, schema_id, ..
        } = task.task
        else {
            return Err("expected materialization task".into());
        };
        let result = MaterializationResult {
            range,
            schema_id,
            index_delta: with_index_delta.then_some(task.token.attempt_id),
            data_files,
            deletion_vectors,
        };
        self.env
            .metadata
            .complete_task(&task.token, TaskCompletion::Materialize(result))
            .await?;
        Ok(())
    }

    /// Materializes sample data files by short name.
    pub async fn materialize_files(
        &self,
        names: &[&str],
        with_index_delta: bool,
    ) -> Result<(), Box<dyn std::error::Error>> {
        self.materialize(
            names.iter().map(|name| sample_file(name)).collect(),
            Vec::new(),
            with_index_delta,
        )
        .await
    }

    /// Advances the clock and claims the next reconciliation task for `worker`.
    pub async fn claim_reconciliation(
        &self,
        worker: u128,
    ) -> Result<(TaskClaim, ReconciliationInput), Box<dyn std::error::Error>> {
        self.advance_clock(5_000);
        let task = claim_foreground(&self.env.metadata, Uuid::from_u128(worker))
            .await?
            .ok_or("missing reconciliation task")?;
        let ClaimedTask::Reconcile(input) = task.task.clone() else {
            return Err(format!("expected reconciliation task, got {:?}", task.task).into());
        };
        Ok((task, input))
    }

    /// Reclaims the active reconciliation task for `token`'s worker without advancing the clock.
    pub async fn reclaim_reconciliation(
        &self,
        token: &TaskToken,
    ) -> Result<(TaskClaim, ReconciliationInput), Box<dyn std::error::Error>> {
        let task = self
            .env
            .metadata
            .claim_task(token.worker_id)
            .await?
            .ok_or("missing active reconciliation")?;
        let ClaimedTask::Reconcile(input) = task.task.clone() else {
            return Err(format!("expected reconciliation, got {:?}", task.task).into());
        };
        Ok((task, input))
    }

    /// Completes a reconciliation task with a prepared commit.
    pub async fn commit_reconciliation(
        &self,
        token: &TaskToken,
        commit: PreparedCommit,
    ) -> Result<(), se_metadata::Error> {
        self.env
            .metadata
            .complete_task(
                token,
                TaskCompletion::Reconcile(ReconciliationOutcome::Commit(commit)),
            )
            .await
    }

    /// Closes the underlying metadata database.
    pub async fn close(self) -> Result<(), se_metadata::Error> {
        self.env.metadata.close().await
    }
}

async fn open_test_db(store: Arc<InMemory>) -> Result<Db, slatedb::Error> {
    Db::builder("metadata", store)
        .with_settings(slatedb::config::Settings {
            flush_interval: Some(Duration::from_millis(1)),
            ..Default::default()
        })
        .build()
        .await
}
