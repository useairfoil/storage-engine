use std::sync::Arc;

use iceberg::{Catalog, io::StorageFactory};
use se_common::clock::SystemClock;
pub use se_metadata::DEFAULT_CATALOG_CACHE_TTL;
use se_metadata::{CatalogSlot, CatalogSlotCache};

use crate::{CatalogId, Error, MetadataClient};

#[derive(Clone)]
pub struct CatalogCache {
    metadata: Arc<dyn MetadataClient>,
    storage_factory: Arc<dyn StorageFactory>,
    clock: Arc<dyn SystemClock>,
    slots: Arc<CatalogSlotCache>,
}

#[derive(Debug, thiserror::Error)]
pub enum CatalogCacheError {
    #[error(transparent)]
    Metadata(#[from] Error),

    #[error(transparent)]
    Iceberg(#[from] iceberg::Error),
}

impl CatalogCache {
    /// Creates a catalog client cache using the default secret/configuration TTL.
    pub fn new(
        metadata: Arc<dyn MetadataClient>,
        storage_factory: Arc<dyn StorageFactory>,
        clock: Arc<dyn SystemClock>,
    ) -> Self {
        Self {
            metadata,
            storage_factory,
            clock,
            slots: Arc::new(CatalogSlotCache::new(DEFAULT_CATALOG_CACHE_TTL)),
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
        let now = self.clock.now();
        if let Some(catalog) = self.slots.get_client(id, now) {
            return Ok(Some((catalog, true)));
        }

        let slot = self.slots.slot_for(id, now);
        let _guard = slot.refresh.lock().await;

        let now = self.clock.now();
        if let Some(catalog) = slot.get_client(now) {
            return Ok(Some((catalog, true)));
        }

        let catalog = self.refresh_slot(id, &slot, false).await?;
        Ok(catalog.map(|catalog| (catalog, false)))
    }

    /// Re-fetches catalog configuration after a client failure, rebuilding if config changed or `failed` is still active.
    pub async fn refresh_after_error(
        &self,
        id: &CatalogId,
        failed: &Arc<dyn Catalog>,
    ) -> Result<Option<(Arc<dyn Catalog>, bool)>, CatalogCacheError> {
        let now = self.clock.now();
        let slot = self.slots.slot_for(id, now);
        let _guard = slot.refresh.lock().await;

        if let Some(current) = slot.get_client(self.clock.now())
            && !Arc::ptr_eq(&current, failed)
        {
            return Ok(Some((current, true)));
        }

        let previous_config = slot.current_config();
        let refreshed = self.refresh_slot(id, &slot, true).await?;

        Ok(refreshed.map(|catalog| {
            let config_changed = slot.current_config() != previous_config;
            (catalog, config_changed)
        }))
    }

    async fn refresh_slot(
        &self,
        id: &CatalogId,
        slot: &CatalogSlot,
        force_rebuild: bool,
    ) -> Result<Option<Arc<dyn Catalog>>, CatalogCacheError> {
        let Some(config) = self.metadata.get_catalog(id).await? else {
            self.slots.evict(id);
            return Ok(None);
        };

        let now = self.clock.now();
        let expires_at = self.slots.expires_at(now);

        if !force_rebuild
            && let Some(reused) = slot.reuse_client_if_matching(&config, now, expires_at)
        {
            return Ok(Some(reused));
        }

        let catalog = config.to_catalog(id, self.storage_factory.clone()).await?;
        let now = self.clock.now();
        slot.store_client_entry(config, catalog.clone(), now, self.slots.expires_at(now));

        Ok(Some(catalog))
    }
}
