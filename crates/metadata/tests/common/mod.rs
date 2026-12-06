#![allow(dead_code)]

use std::{collections::HashMap, sync::Arc, time::Duration};

use iceberg::{TableIdent, spec::FormatVersion};
use object_store::memory::InMemory;
use se_common::{clock::MockSystemClock, rand::SeRand};
use se_iceberg::testing::{MockRestCatalog, test_table};
use se_metadata::{
    CHECKPOINT_INTERVAL_PROPERTY, CatalogConfig, CatalogId, ClaimedTask, Error,
    MaterializationResult, Metadata, RestCatalogConfig, TaskClaim, TaskCompletion,
};
use se_secret_store::testing::MockSecretStore;
use slatedb::Db;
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

async fn open_test_db(store: Arc<InMemory>) -> Result<Db, slatedb::Error> {
    Db::builder("metadata", store)
        .with_settings(slatedb::config::Settings {
            flush_interval: Some(Duration::from_millis(1)),
            ..Default::default()
        })
        .build()
        .await
}
