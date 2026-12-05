use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use iceberg::TableIdent;
use se_common::clock::{MockSystemClock, SystemClock};
use se_iceberg::{storage::ObjectStoreStorageFactory, testing::MockRestCatalog};
use se_metadata_client::{
    CatalogCache, CatalogConfig, CatalogId, ClaimTaskResponse, DEFAULT_CATALOG_CACHE_TTL,
    Heartbeat, MetadataClient, RestCatalogConfig, TablePatch, TaskCompletion, TaskFailureCode,
    TaskToken,
};
use se_wal::{BatchDescriptor, BatchMetadata};
use uuid::Uuid;

struct CountingMetadataClient {
    config: Mutex<Option<CatalogConfig>>,
    get_calls: AtomicUsize,
}

impl CountingMetadataClient {
    fn new(config: Option<CatalogConfig>) -> Self {
        Self {
            config: Mutex::new(config),
            get_calls: AtomicUsize::new(0),
        }
    }

    fn set_config(&self, config: Option<CatalogConfig>) {
        *self.config.lock().unwrap() = config;
    }

    fn get_calls(&self) -> usize {
        self.get_calls.load(Ordering::Acquire)
    }
}

#[async_trait]
impl MetadataClient for CountingMetadataClient {
    async fn get_catalog(
        &self,
        _id: &CatalogId,
    ) -> se_metadata_client::Result<Option<CatalogConfig>> {
        self.get_calls.fetch_add(1, Ordering::AcqRel);
        Ok(self.config.lock().unwrap().clone())
    }

    async fn resolve_table(
        &self,
        _catalog_id: &CatalogId,
        _table: &TableIdent,
    ) -> se_metadata_client::Result<iceberg::spec::TableMetadata> {
        // PANIC: CatalogCache tests only exercise get_catalog.
        unreachable!("CatalogCache does not call resolve_table")
    }

    async fn update_table(
        &self,
        _catalog_id: &CatalogId,
        _table_uuid: Uuid,
        _patch: TablePatch,
    ) -> se_metadata_client::Result<()> {
        // PANIC: CatalogCache tests only exercise get_catalog.
        unreachable!("CatalogCache does not call update_table")
    }

    async fn claim_task(
        &self,
        _worker_id: Uuid,
    ) -> se_metadata_client::Result<Option<ClaimTaskResponse>> {
        // PANIC: CatalogCache tests only exercise get_catalog.
        unreachable!("CatalogCache does not call claim_task")
    }

    fn heartbeat_task(
        &self,
        _token: TaskToken,
        _timeout: Duration,
        _clock: Arc<dyn SystemClock>,
    ) -> Heartbeat {
        // PANIC: CatalogCache tests only exercise get_catalog.
        unreachable!("CatalogCache does not call heartbeat_task")
    }

    async fn complete_task(
        &self,
        _token: TaskToken,
        _completion: TaskCompletion,
    ) -> se_metadata_client::Result<()> {
        // PANIC: CatalogCache tests only exercise get_catalog.
        unreachable!("CatalogCache does not call complete_task")
    }

    async fn fail_task(
        &self,
        _token: TaskToken,
        _failure: TaskFailureCode,
    ) -> se_metadata_client::Result<()> {
        // PANIC: CatalogCache tests only exercise get_catalog.
        unreachable!("CatalogCache does not call fail_task")
    }

    async fn wal_append(
        &self,
        _catalog_id: &CatalogId,
        _table_uuid: Uuid,
        _table_ident: &TableIdent,
        _batch: BatchMetadata,
    ) -> se_wal::Result<()> {
        // PANIC: CatalogCache tests only exercise get_catalog.
        unreachable!("CatalogCache does not call wal_append")
    }

    async fn wal_read_after(
        &self,
        _catalog_id: &CatalogId,
        _table_uuid: Uuid,
        _sequence: Option<u64>,
        _max: usize,
    ) -> se_wal::Result<Vec<BatchDescriptor>> {
        // PANIC: CatalogCache tests only exercise get_catalog.
        unreachable!("CatalogCache does not call wal_read_after")
    }
}

#[tokio::test]
async fn caches_catalog_clients_reuses_unchanged_config_and_refreshes_on_error() {
    let server = MockRestCatalog::start().await.unwrap();
    server.require_header("x-api-key", "key-v1");

    let id = CatalogId::from(Uuid::from_u128(1));
    let config_v1 = CatalogConfig::Rest(RestCatalogConfig {
        uri: server.uri(),
        warehouse: Some("warehouse".into()),
        properties: HashMap::from([("header.x-api-key".into(), "key-v1".into())]),
    });
    let metadata = Arc::new(CountingMetadataClient::new(Some(config_v1)));
    let clock = Arc::new(MockSystemClock::with_time(10_000));
    let cache = CatalogCache::new(
        metadata.clone(),
        Arc::new(ObjectStoreStorageFactory),
        clock.clone(),
    );

    let (first, first_cached) = cache.get_with_status(&id).await.unwrap().unwrap();
    let _ = first.list_namespaces(None).await.unwrap();
    let (second, second_cached) = cache.get_with_status(&id).await.unwrap().unwrap();
    let _ = second.list_namespaces(None).await.unwrap();

    let calls_within_ttl = metadata.get_calls();
    let probes_within_ttl = server.config_probes();

    // Advancing past the TTL re-fetches metadata once, but keeps the warm RestCatalog client
    // because the CatalogConfig is unchanged.
    clock.advance(DEFAULT_CATALOG_CACHE_TTL).await;
    let (after_ttl, after_ttl_cached) = cache.get_with_status(&id).await.unwrap().unwrap();
    let _ = after_ttl.list_namespaces(None).await.unwrap();
    let same_client_after_ttl = Arc::ptr_eq(&first, &after_ttl);
    let calls_after_ttl = metadata.get_calls();
    let probes_after_ttl = server.config_probes();

    // Rotating the credential on the server + metadata before TTL expiry causes refresh_after_error
    // to rebuild the RestCatalog and report config_changed = true.
    server.require_header("x-api-key", "key-v2");
    metadata.set_config(Some(CatalogConfig::Rest(RestCatalogConfig {
        uri: server.uri(),
        warehouse: Some("warehouse".into()),
        properties: HashMap::from([("header.x-api-key".into(), "key-v2".into())]),
    })));
    let stale_err = after_ttl.list_namespaces(None).await.is_err();
    let (rotated, config_changed) = cache
        .refresh_after_error(&id, &after_ttl)
        .await
        .unwrap()
        .unwrap();
    let _ = rotated.list_namespaces(None).await.unwrap();

    // Deleting the catalog clears the cache on refresh.
    metadata.set_config(None);
    clock.advance(DEFAULT_CATALOG_CACHE_TTL).await;
    let missing = cache.get(&id).await.unwrap().is_none();

    insta::assert_yaml_snapshot!(
        (
            first_cached,
            second_cached,
            calls_within_ttl,
            probes_within_ttl,
            after_ttl_cached,
            same_client_after_ttl,
            calls_after_ttl,
            probes_after_ttl,
            stale_err,
            config_changed,
            missing,
        ),
        @r"
    - false
    - true
    - 1
    - 1
    - false
    - true
    - 2
    - 1
    - true
    - true
    - true
    "
    );
}
