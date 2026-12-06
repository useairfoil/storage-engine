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

#[tokio::test]
async fn invalidates_rotates_aged_clients_evicts_expired_slots_and_reports_unchanged_refresh() {
    let server = MockRestCatalog::start().await.unwrap();
    let config = CatalogConfig::Rest(RestCatalogConfig {
        uri: server.uri(),
        warehouse: Some("warehouse".into()),
        properties: HashMap::new(),
    });
    let metadata = Arc::new(CountingMetadataClient::new(Some(config)));
    let clock = Arc::new(MockSystemClock::with_time(50_000));
    let custom_ttl = Duration::from_secs(5);
    let cache = CatalogCache::with_ttl(
        metadata.clone(),
        Arc::new(ObjectStoreStorageFactory),
        custom_ttl,
        clock.clone(),
    );

    let id = CatalogId::from(Uuid::from_u128(1));
    let (initial, initial_cached) = cache.get_with_status(&id).await.unwrap().unwrap();

    // Explicit invalidation evicts the cached entry so the next lookup rebuilds the client.
    cache.invalidate(&id);
    let (after_invalidate, after_invalidate_cached) =
        cache.get_with_status(&id).await.unwrap().unwrap();
    let rebuilt_on_invalidate = !Arc::ptr_eq(&initial, &after_invalidate);

    // Refreshing after an error when metadata returns the identical config rebuilds the client
    // (recovering from transient OAuth state) while reporting `config_changed = false`.
    let (rebuilt_same_cfg, config_changed_when_identical) = cache
        .refresh_after_error(&id, &after_invalidate)
        .await
        .unwrap()
        .unwrap();
    let rebuilt_ptr_changed = !Arc::ptr_eq(&after_invalidate, &rebuilt_same_cfg);

    // Advancing past MAX_CATALOG_CLIENT_AGE (15 minutes) rotates the RestCatalog client even
    // though the CatalogConfig itself has not changed.
    clock.advance(Duration::from_secs(15 * 60 + 1)).await;
    let (aged_rotated, aged_cached) = cache.get_with_status(&id).await.unwrap().unwrap();
    let rotated_after_max_age = !Arc::ptr_eq(&rebuilt_same_cfg, &aged_rotated);

    // Fill 1,024 slots, expire them via custom TTL, and insert a 1,025th catalog to exercise slot retention.
    for idx in 2..=1025_u128 {
        let cid = CatalogId::from(Uuid::from_u128(idx));
        let _ = cache.get(&cid).await.unwrap().unwrap();
    }
    clock.advance(custom_ttl + Duration::from_secs(1)).await;
    let overflow_id = CatalogId::from(Uuid::from_u128(2000));
    let overflow_loaded = cache.get(&overflow_id).await.unwrap().is_some();

    insta::assert_yaml_snapshot!(
        (
            initial_cached,
            after_invalidate_cached,
            rebuilt_on_invalidate,
            config_changed_when_identical,
            rebuilt_ptr_changed,
            aged_cached,
            rotated_after_max_age,
            overflow_loaded,
        ),
        @"
    - false
    - false
    - true
    - false
    - true
    - false
    - true
    - true
    "
    );
}
