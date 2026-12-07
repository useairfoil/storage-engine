//! Shared deterministic in-process metadata + mock catalog stack for integration tests.

use std::{collections::HashMap, sync::Arc, time::Duration};

use iceberg::{
    CatalogBuilder, TableIdent,
    spec::{FormatVersion, Schema, SortOrder},
    table::Table,
};
use iceberg_catalog_rest::{REST_CATALOG_PROP_URI, RestCatalog, RestCatalogBuilder};
use object_store::{memory::InMemory, path::Path};
use se_common::{
    clock::{MockSystemClock, SystemClock},
    rand::SeRand,
};
use se_iceberg::testing::{MockRestCatalog, SharedMemoryStorageFactory, test_table_with_schema};
use se_metadata::{CHECKPOINT_INTERVAL_PROPERTY, Metadata};
use se_secret_store::testing::MockSecretStore;
use slatedb::Db;
use uuid::Uuid;

use crate::{
    CatalogConfig, CatalogId, InProcessMetadataClient, MetadataClient, RestCatalogConfig, WalClient,
};

pub const DEFAULT_TEST_SEED: u64 = 42;
pub const DEFAULT_TEST_TIME_MS: i64 = 1_700_000_000_000;

pub struct TestMetadataStack {
    pub store: Arc<InMemory>,
    pub rng: Arc<SeRand>,
    pub clock: Arc<MockSystemClock>,
    pub secrets: Arc<MockSecretStore>,
    pub server: MockRestCatalog,
    pub metadata: Metadata,
    pub client: Arc<InProcessMetadataClient>,
    pub catalog_id: CatalogId,
    pub catalog: RestCatalog,
    pub storage_factory: Arc<SharedMemoryStorageFactory>,
}

impl TestMetadataStack {
    /// Starts a deterministic in-process metadata stack with default seed `42` and mock clock.
    pub async fn start() -> Result<Self, Box<dyn std::error::Error>> {
        Self::with_seed_and_time(DEFAULT_TEST_SEED, DEFAULT_TEST_TIME_MS, HashMap::new()).await
    }

    /// Starts a deterministic in-process metadata stack with custom seed, initial timestamp, and catalog properties.
    pub async fn with_seed_and_time(
        seed: u64,
        initial_ms: i64,
        catalog_properties: HashMap<String, String>,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        let store = Arc::new(InMemory::new());
        let rng = Arc::new(SeRand::new(seed));
        let clock = Arc::new(MockSystemClock::with_time(initial_ms));
        let sys_clock: Arc<dyn SystemClock> = clock.clone();
        let secrets = Arc::new(MockSecretStore::new());
        let server = MockRestCatalog::start().await?;

        let db = Db::builder("metadata", store.clone())
            .with_settings(slatedb::config::Settings {
                flush_interval: Some(Duration::from_millis(1)),
                ..Default::default()
            })
            .with_seed(rng.seed())
            .build()
            .await?;
        let metadata =
            Metadata::from_db(db, secrets.clone(), rng.clone(), sys_clock.clone()).await?;
        let catalog_id = CatalogId::from(Uuid::from_u128(1));

        metadata
            .create_catalog(
                catalog_id.clone(),
                CatalogConfig::Rest(RestCatalogConfig {
                    uri: server.uri(),
                    warehouse: Some("memory://warehouse".into()),
                    properties: catalog_properties,
                }),
            )
            .await?;

        let client = Arc::new(InProcessMetadataClient::new(
            metadata.clone(),
            sys_clock.clone(),
        ));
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
            rng,
            clock,
            secrets,
            server,
            metadata,
            client,
            catalog_id,
            catalog,
            storage_factory,
        })
    }

    /// Returns the mock clock cast as `Arc<dyn SystemClock>`.
    pub fn system_clock(&self) -> Arc<dyn SystemClock> {
        self.clock.clone()
    }

    /// Returns the in-process metadata client cast as `Arc<dyn MetadataClient>`.
    pub fn metadata_client(&self) -> Arc<dyn MetadataClient> {
        self.client.clone()
    }

    /// Advances the deterministic mock clock by `duration` and yields so woken timers run.
    pub async fn advance(&self, duration: Duration) {
        self.clock.advance(duration).await;
        tokio::task::yield_now().await;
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

    /// Builds a WAL client for the given table.
    pub fn wal_client(&self, table_uuid: Uuid, ident: &TableIdent) -> Arc<WalClient> {
        Arc::new(WalClient::new(
            self.client.clone(),
            self.catalog_id.clone(),
            table_uuid,
            ident.clone(),
        ))
    }

    /// Returns the object-store prefix containing all internal objects for a table.
    pub fn table_prefix(&self, table_uuid: Uuid) -> Path {
        Path::from("catalogs")
            .join(self.catalog_id.to_string())
            .join("tables")
            .join(table_uuid.to_string())
    }

    /// Returns the object-store path for a table's primary-key index.
    pub fn index_path(&self, table_uuid: Uuid) -> Path {
        self.table_prefix(table_uuid).join("pk-index")
    }

    /// Closes the underlying SlateDB metadata database.
    pub async fn close(&self) -> se_metadata::Result<()> {
        self.metadata.close().await
    }
}
