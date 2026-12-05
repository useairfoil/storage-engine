use std::{
    collections::HashMap,
    sync::{Arc, Mutex, RwLock},
    time::Duration,
};

use chrono::{DateTime, TimeDelta, Utc};
use iceberg::{Catalog, io::StorageFactory};
use se_common::clock::SystemClock;
pub use se_metadata::DEFAULT_CATALOG_CACHE_TTL;

use crate::{CatalogConfig, CatalogId, Error, MetadataClient};

const MAX_CACHED_CATALOGS: usize = 1024;
// Bound RestCatalog reuse because iceberg-catalog-rest 0.10.1 does not auto-refresh OAuth2 tokens.
const MAX_CATALOG_CLIENT_AGE: TimeDelta = TimeDelta::minutes(15);

#[derive(Clone)]
pub struct CatalogCache {
    inner: Arc<CatalogCacheInner>,
}

#[derive(Debug, thiserror::Error)]
pub enum CatalogCacheError {
    #[error(transparent)]
    Metadata(#[from] Error),

    #[error(transparent)]
    Iceberg(#[from] iceberg::Error),
}

struct CatalogCacheInner {
    metadata: Arc<dyn MetadataClient>,
    storage_factory: Arc<dyn StorageFactory>,
    clock: Arc<dyn SystemClock>,
    ttl: TimeDelta,
    slots: Mutex<HashMap<CatalogId, Arc<CatalogSlot>>>,
}

#[derive(Default)]
struct CatalogSlot {
    refresh: tokio::sync::Mutex<()>,
    cached: RwLock<Option<CachedCatalog>>,
}

struct CachedCatalog {
    config: CatalogConfig,
    catalog: Arc<dyn Catalog>,
    expires_at: DateTime<Utc>,
    client_expires_at: DateTime<Utc>,
}

impl CatalogCache {
    /// Creates a catalog client cache using the default secret/configuration TTL.
    pub fn new(
        metadata: Arc<dyn MetadataClient>,
        storage_factory: Arc<dyn StorageFactory>,
        clock: Arc<dyn SystemClock>,
    ) -> Self {
        Self::with_ttl(metadata, storage_factory, DEFAULT_CATALOG_CACHE_TTL, clock)
    }

    /// Creates a catalog client cache with a custom configuration TTL.
    pub fn with_ttl(
        metadata: Arc<dyn MetadataClient>,
        storage_factory: Arc<dyn StorageFactory>,
        ttl: Duration,
        clock: Arc<dyn SystemClock>,
    ) -> Self {
        Self {
            inner: Arc::new(CatalogCacheInner {
                metadata,
                storage_factory,
                clock,
                ttl: TimeDelta::from_std(ttl).unwrap_or(TimeDelta::MAX),
                slots: Mutex::new(HashMap::new()),
            }),
        }
    }

    /// Returns a cached catalog client for `id`, fetching and building it on miss or TTL expiry.
    pub async fn get(&self, id: &CatalogId) -> Result<Option<Arc<dyn Catalog>>, CatalogCacheError> {
        Ok(self.get_with_status(id).await?.map(|(catalog, _)| catalog))
    }

    /// Returns the catalog client and whether it was served from cache without a metadata lookup.
    pub async fn get_with_status(
        &self,
        id: &CatalogId,
    ) -> Result<Option<(Arc<dyn Catalog>, bool)>, CatalogCacheError> {
        let now = self.inner.clock.now();
        if let Some(catalog) = self.inner.get_fresh(id, now) {
            return Ok(Some((catalog, true)));
        }

        let slot = self.inner.slot_for(id, now);
        let _guard = slot.refresh.lock().await;

        let now = self.inner.clock.now();
        if let Some(catalog) = slot.get_fresh(now) {
            return Ok(Some((catalog, true)));
        }

        let catalog = self.inner.refresh_slot(id, &slot, false).await?;
        Ok(catalog.map(|catalog| (catalog, false)))
    }

    /// Re-fetches catalog configuration after a client failure, rebuilding if config changed or `failed` is still active.
    pub async fn refresh_after_error(
        &self,
        id: &CatalogId,
        failed: &Arc<dyn Catalog>,
    ) -> Result<Option<(Arc<dyn Catalog>, bool)>, CatalogCacheError> {
        let now = self.inner.clock.now();
        let slot = self.inner.slot_for(id, now);
        let _guard = slot.refresh.lock().await;

        if let Some(current) = slot.get_fresh(self.inner.clock.now())
            && !Arc::ptr_eq(&current, failed)
        {
            return Ok(Some((current, true)));
        }

        let previous_config = slot.current_config();
        let refreshed = self.inner.refresh_slot(id, &slot, true).await?;

        Ok(refreshed.map(|catalog| {
            let config_changed = slot.current_config() != previous_config;
            (catalog, config_changed)
        }))
    }

    /// Evicts any cached configuration and client for `id`.
    pub fn invalidate(&self, id: &CatalogId) {
        self.inner.evict(id);
    }
}

impl CatalogCacheInner {
    fn get_fresh(&self, id: &CatalogId, now: DateTime<Utc>) -> Option<Arc<dyn Catalog>> {
        // PANIC: slots mutex only guards in-memory HashMap lookups.
        let slot = self
            .slots
            .lock()
            .expect("catalog cache lock")
            .get(id)?
            .clone();
        slot.get_fresh(now)
    }

    fn slot_for(&self, id: &CatalogId, now: DateTime<Utc>) -> Arc<CatalogSlot> {
        // PANIC: slots mutex only guards in-memory HashMap operations.
        let mut slots = self.slots.lock().expect("catalog cache lock");
        if let Some(slot) = slots.get(id) {
            return slot.clone();
        }
        if slots.len() >= MAX_CACHED_CATALOGS {
            slots.retain(|_, slot| !slot.is_expired_or_empty(now));
        }
        slots
            .entry(id.clone())
            .or_insert_with(|| Arc::new(CatalogSlot::default()))
            .clone()
    }

    fn evict(&self, id: &CatalogId) {
        // PANIC: slots mutex only guards in-memory HashMap removals.
        let removed = self.slots.lock().expect("catalog cache lock").remove(id);
        if let Some(slot) = removed {
            slot.clear();
        }
    }

    async fn refresh_slot(
        &self,
        id: &CatalogId,
        slot: &CatalogSlot,
        force_rebuild: bool,
    ) -> Result<Option<Arc<dyn Catalog>>, CatalogCacheError> {
        let Some(config) = self.metadata.get_catalog(id).await? else {
            self.evict(id);
            return Ok(None);
        };

        let now = self.inner_now();
        let expires_at = now + self.ttl;

        if !force_rebuild && let Some(reused) = slot.reuse_if_matching(&config, now, expires_at) {
            return Ok(Some(reused));
        }

        let catalog = config.to_catalog(id, self.storage_factory.clone()).await?;
        let now = self.inner_now();
        slot.store(
            config,
            catalog.clone(),
            now + self.ttl,
            now + MAX_CATALOG_CLIENT_AGE,
        );

        Ok(Some(catalog))
    }

    fn inner_now(&self) -> DateTime<Utc> {
        self.clock.now()
    }
}

impl CatalogSlot {
    fn get_fresh(&self, now: DateTime<Utc>) -> Option<Arc<dyn Catalog>> {
        // PANIC: cached RwLock only guards in-memory field clones.
        let guard = self.cached.read().expect("catalog slot lock");
        let entry = guard.as_ref()?;
        (now < entry.expires_at && now < entry.client_expires_at).then(|| entry.catalog.clone())
    }

    fn current_config(&self) -> Option<CatalogConfig> {
        // PANIC: cached RwLock only guards in-memory field clones.
        self.cached
            .read()
            .expect("catalog slot lock")
            .as_ref()
            .map(|entry| entry.config.clone())
    }

    fn reuse_if_matching(
        &self,
        config: &CatalogConfig,
        now: DateTime<Utc>,
        expires_at: DateTime<Utc>,
    ) -> Option<Arc<dyn Catalog>> {
        // PANIC: cached RwLock only guards in-memory field updates.
        let mut guard = self.cached.write().expect("catalog slot lock");
        let entry = guard.as_mut()?;
        if &entry.config == config && now < entry.client_expires_at {
            entry.expires_at = expires_at;
            Some(entry.catalog.clone())
        } else {
            None
        }
    }

    fn store(
        &self,
        config: CatalogConfig,
        catalog: Arc<dyn Catalog>,
        expires_at: DateTime<Utc>,
        client_expires_at: DateTime<Utc>,
    ) {
        // PANIC: cached RwLock only guards in-memory field updates.
        *self.cached.write().expect("catalog slot lock") = Some(CachedCatalog {
            config,
            catalog,
            expires_at,
            client_expires_at,
        });
    }

    fn clear(&self) {
        // PANIC: cached RwLock only guards in-memory Option reset.
        *self.cached.write().expect("catalog slot lock") = None;
    }

    fn is_expired_or_empty(&self, now: DateTime<Utc>) -> bool {
        // PANIC: cached RwLock only guards in-memory timestamp inspection.
        self.cached
            .read()
            .expect("catalog slot lock")
            .as_ref()
            .is_none_or(|entry| now >= entry.expires_at || now >= entry.client_expires_at)
    }
}
