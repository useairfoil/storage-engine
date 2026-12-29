use std::{
    collections::HashMap,
    fmt,
    sync::{Arc, Mutex, RwLock},
    time::Duration,
};

use chrono::{DateTime, TimeDelta, Utc};
use iceberg::{Catalog, CatalogBuilder, io::StorageFactory};
use iceberg_catalog_rest::{
    REST_CATALOG_PROP_URI, REST_CATALOG_PROP_WAREHOUSE, RestCatalog, RestCatalogBuilder,
};
use se_common::id::IdGenerator;
use se_iceberg::storage::ObjectStoreStorageFactory;
use se_secret_store::SecretName;
use serde::{Deserialize, Serialize};
use slatedb::{ErrorKind, IsolationLevel};
use tracing::{info, instrument};
use ulid::Ulid;
use uuid::Uuid;

use crate::{
    Error, Metadata, Result,
    encoding::{CatalogKey, CatalogValue, KvRead, put_encoded},
};

pub const DEFAULT_CATALOG_CACHE_TTL: Duration = Duration::from_secs(60);

const RESERVED_REST_PROPERTIES: [&str; 2] = [REST_CATALOG_PROP_URI, REST_CATALOG_PROP_WAREHOUSE];
const MAX_CACHED_CATALOGS: usize = 1024;
// Bound RestCatalog reuse because iceberg-catalog-rest 0.11.0 does not auto-refresh OAuth2 tokens.
const MAX_CATALOG_CLIENT_AGE: TimeDelta = TimeDelta::minutes(15);

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct CatalogId(Uuid);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CatalogConfig {
    Rest(RestCatalogConfig),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RestCatalogConfig {
    pub uri: String,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub warehouse: Option<String>,

    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub properties: HashMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CatalogConfigUpdate {
    Rest(RestCatalogUpdate),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RestCatalogUpdate {
    pub properties: HashMap<String, Option<String>>,
}

pub struct CatalogSlotCache {
    ttl: TimeDelta,
    slots: Mutex<HashMap<CatalogId, Arc<CatalogSlot>>>,
}

#[derive(Default)]
pub struct CatalogSlot {
    pub refresh: tokio::sync::Mutex<()>,
    cached: RwLock<Option<CachedCatalog>>,
}

struct CachedCatalog {
    secret_id: Option<Ulid>,
    config: CatalogConfig,
    catalog: Option<(Arc<dyn Catalog>, DateTime<Utc>)>,
    expires_at: DateTime<Utc>,
}

impl CatalogId {
    pub fn new(id: impl Into<String>) -> Result<Self> {
        let id = id.into();
        Uuid::parse_str(&id)
            .map(Self)
            .map_err(|_| Error::InvalidCatalogId(id))
    }

    pub fn as_uuid(&self) -> &Uuid {
        &self.0
    }
}

impl fmt::Display for CatalogId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl From<Uuid> for CatalogId {
    fn from(value: Uuid) -> Self {
        Self(value)
    }
}

impl TryFrom<String> for CatalogId {
    type Error = Error;

    fn try_from(value: String) -> Result<Self> {
        Self::new(value)
    }
}

impl From<CatalogId> for String {
    fn from(value: CatalogId) -> Self {
        value.to_string()
    }
}

impl CatalogConfig {
    /// Creates a catalog using the supplied storage factory and catalog-vended credentials.
    #[instrument(name = "metadata.to_catalog", skip_all, fields(catalog.id = %id))]
    pub async fn to_catalog(
        &self,
        id: &CatalogId,
        storage_factory: Arc<dyn StorageFactory>,
    ) -> iceberg::Result<Arc<dyn Catalog>> {
        let catalog = self.to_rest_catalog(id, storage_factory).await?;

        Ok(Arc::new(catalog))
    }

    async fn to_rest_catalog(
        &self,
        id: &CatalogId,
        storage_factory: Arc<dyn StorageFactory>,
    ) -> iceberg::Result<RestCatalog> {
        info!(catalog.id = %id, "creating catalog client");

        let Self::Rest(config) = self;
        let mut properties = config.properties.clone();
        properties.insert(REST_CATALOG_PROP_URI.into(), config.uri.clone());

        if let Some(warehouse) = &config.warehouse {
            properties.insert(REST_CATALOG_PROP_WAREHOUSE.into(), warehouse.clone());
        } else {
            properties.remove(REST_CATALOG_PROP_WAREHOUSE);
        }

        properties.insert(
            "header.X-Iceberg-Access-Delegation".into(),
            "vended-credentials".into(),
        );
        properties.insert("s3.disable-config-load".into(), "true".into());
        properties.insert("s3.disable-ec2-metadata".into(), "true".into());

        RestCatalogBuilder::default()
            .with_storage_factory(storage_factory)
            .load(&id.to_string(), properties)
            .await
    }

    fn validate(&self) -> Result<()> {
        let Self::Rest(config) = self;

        validate_rest_properties(&config.properties)
    }

    fn apply_update(&self, update: CatalogConfigUpdate) -> Result<Self> {
        let (Self::Rest(current), CatalogConfigUpdate::Rest(update)) = (self, update);

        validate_rest_properties(&update.properties)?;

        let mut properties = current.properties.clone();

        for (key, value) in update.properties {
            match value {
                Some(value) => {
                    properties.insert(key, value);
                }
                None => {
                    properties.remove(&key);
                }
            }
        }

        Ok(Self::Rest(RestCatalogConfig {
            uri: current.uri.clone(),
            warehouse: current.warehouse.clone(),
            properties,
        }))
    }

    async fn probe(&self, id: &CatalogId) -> Result<()> {
        // RestCatalogBuilder::load is lazy; list_namespaces forces client initialization
        // (OAuth2 token exchange if configured and GET /v1/config) on this ephemeral client.
        let catalog = self
            .to_rest_catalog(id, Arc::new(ObjectStoreStorageFactory))
            .await
            .map_err(Error::CatalogProbeFailed)?;

        catalog
            .list_namespaces(None)
            .await
            .map_err(Error::CatalogProbeFailed)?;

        Ok(())
    }
}

impl CatalogConfigUpdate {
    fn validate(&self) -> Result<()> {
        let Self::Rest(update) = self;

        validate_rest_properties(&update.properties)
    }
}

impl Metadata {
    /// Reads the catalog configuration, returning `None` if no mapping exists.
    #[instrument(name = "metadata.get_catalog", skip_all, fields(catalog.id = %id))]
    pub async fn get_catalog(&self, id: &CatalogId) -> Result<Option<CatalogConfig>> {
        info!(catalog.id = %id, "getting catalog");

        let now = self.clock.now();
        if let Some(config) = self.catalogs.get_config(id, now) {
            return Ok(Some(config));
        }

        let slot = self.catalogs.slot_for(id, now);
        let _guard = slot.refresh.lock().await;

        let now = self.clock.now();
        if let Some(config) = slot.get_config(now) {
            return Ok(Some(config));
        }

        match self.load_catalog_entry(id).await {
            Ok(Some((secret_id, config))) => {
                slot.store_config(
                    Some(secret_id),
                    config.clone(),
                    self.catalogs.expires_at(self.clock.now()),
                );
                Ok(Some(config))
            }
            Ok(None) => {
                self.catalogs.evict(id);
                Ok(None)
            }
            Err(error) => {
                self.catalogs.evict(id);
                Err(error)
            }
        }
    }

    /// Creates a catalog after validating and probing its configuration.
    #[instrument(name = "metadata.create_catalog", skip_all, fields(catalog.id = %id))]
    pub async fn create_catalog(&self, id: CatalogId, config: CatalogConfig) -> Result<()> {
        info!(catalog.id = %id, "creating catalog");

        config.validate()?;

        let key = CatalogKey { id: &id }.encode();

        if self.db.get(&key).await?.is_some() {
            return Err(Error::CatalogAlreadyExists(id));
        }

        config.probe(&id).await?;

        let tx = self.db.begin(IsolationLevel::SerializableSnapshot).await?;

        if tx.get(&key).await?.is_some() {
            return Err(Error::CatalogAlreadyExists(id));
        }

        let secret_id = self.rng.rng().gen_ulid(self.clock.as_ref());
        let name = SecretName::new(secret_id.to_string())?;
        let value = serde_json::to_string(&config)?;
        self.secret_store.put(&name, value).await?;

        let result: Result<()> = async {
            put_encoded(&tx, key, &CatalogValue { secret_id })?;

            if let Some(handle) = tx.commit().await? {
                handle.await_durable().await?;
            }

            Ok(())
        }
        .await;

        match result {
            Ok(()) => {
                self.catalogs
                    .put_committed(&id, secret_id, config, self.clock.now());
                Ok(())
            }
            Err(error) => {
                let _ = self.secret_store.delete(&name).await;
                Err(error)
            }
        }
    }

    /// Updates an existing catalog's mutable configuration after validating and probing it.
    #[instrument(name = "metadata.update_catalog", skip_all, fields(catalog.id = %id))]
    pub async fn update_catalog(&self, id: &CatalogId, update: CatalogConfigUpdate) -> Result<()> {
        info!(catalog.id = %id, "updating catalog");

        update.validate()?;

        let key = CatalogKey { id }.encode();
        let mut probed: Option<CatalogConfig> = None;

        loop {
            let Some(initial) = self.db.get_decoded::<CatalogValue>(&key).await? else {
                self.catalogs.evict(id);
                return Err(Error::CatalogNotFound(id.clone()));
            };

            let current = match self.read_catalog_secret(&initial).await {
                Ok(config) => config,
                Err(Error::SecretStore(se_secret_store::Error::NotFound(_)))
                    if self
                        .db
                        .get_decoded::<CatalogValue>(&key)
                        .await?
                        .is_none_or(|latest| latest.secret_id != initial.secret_id) =>
                {
                    continue;
                }
                Err(error) => return Err(error),
            };

            let updated = current.apply_update(update.clone())?;

            if probed.as_ref() != Some(&updated) {
                updated.probe(id).await?;
                probed = Some(updated.clone());
            }

            if updated == current {
                let Some(latest) = self.db.get_decoded::<CatalogValue>(&key).await? else {
                    self.catalogs.evict(id);
                    return Err(Error::CatalogNotFound(id.clone()));
                };

                if latest.secret_id != initial.secret_id {
                    continue;
                }

                return Ok(());
            }

            let tx = self.db.begin(IsolationLevel::SerializableSnapshot).await?;

            let Some(old) = tx.get_decoded::<CatalogValue>(&key).await? else {
                self.catalogs.evict(id);
                return Err(Error::CatalogNotFound(id.clone()));
            };

            if old.secret_id != initial.secret_id {
                continue;
            }

            let old_name = SecretName::new(old.secret_id.to_string())?;
            let secret_id = self.rng.rng().gen_ulid(self.clock.as_ref());
            let name = SecretName::new(secret_id.to_string())?;
            self.secret_store
                .put(&name, serde_json::to_string(&updated)?)
                .await?;

            let result: Result<()> = async {
                put_encoded(&tx, &key, &CatalogValue { secret_id })?;

                if let Some(handle) = tx.commit().await? {
                    handle.await_durable().await?;
                }

                Ok(())
            }
            .await;

            match result {
                Ok(()) => {
                    self.catalogs
                        .put_committed(id, secret_id, updated, self.clock.now());
                    self.secret_store.delete(&old_name).await?;

                    return Ok(());
                }
                Err(Error::SlateDb(error)) if error.kind() == ErrorKind::Transaction => {
                    let _ = self.secret_store.delete(&name).await;
                    continue;
                }
                Err(error) => {
                    let _ = self.secret_store.delete(&name).await;

                    return Err(error);
                }
            }
        }
    }

    /// Removes the catalog mapping and its secret, doing nothing if the catalog is absent.
    #[instrument(name = "metadata.delete_catalog", skip_all, fields(catalog.id = %id))]
    pub async fn delete_catalog(&self, id: &CatalogId) -> Result<()> {
        info!(catalog.id = %id, "deleting catalog");

        let key = CatalogKey { id }.encode();
        let tx = self.db.begin(IsolationLevel::SerializableSnapshot).await?;

        let Some(CatalogValue { secret_id }) = tx.get_decoded(&key).await? else {
            self.catalogs.evict(id);
            return Ok(());
        };

        let name = SecretName::new(secret_id.to_string())?;

        tx.delete(key)?;

        if let Some(handle) = tx.commit().await? {
            handle.await_durable().await?;
        }

        self.catalogs.evict(id);
        self.secret_store.delete(&name).await?;

        Ok(())
    }

    pub(crate) async fn open_catalog(&self, id: &CatalogId) -> Result<Arc<dyn Catalog>> {
        let now = self.clock.now();
        if let Some(catalog) = self.catalogs.get_client(id, now) {
            return Ok(catalog);
        }

        let slot = self.catalogs.slot_for(id, now);
        let _guard = slot.refresh.lock().await;

        let now = self.clock.now();
        if let Some(catalog) = slot.get_client(now) {
            return Ok(catalog);
        }

        let (secret_id, config) = match slot.get_secret_and_config(now) {
            Some(cached) => cached,
            None => match self.load_catalog_entry(id).await {
                Ok(Some((secret_id, config))) => {
                    let expires_at = self.catalogs.expires_at(self.clock.now());
                    slot.store_config(Some(secret_id), config.clone(), expires_at);
                    if let Some(catalog) = slot.get_client(self.clock.now()) {
                        return Ok(catalog);
                    }
                    (secret_id, config)
                }
                Ok(None) => {
                    self.catalogs.evict(id);
                    return Err(Error::CatalogNotFound(id.clone()));
                }
                Err(error) => {
                    self.catalogs.evict(id);
                    return Err(error);
                }
            },
        };

        let catalog = config
            .to_catalog(id, Arc::new(ObjectStoreStorageFactory))
            .await?;
        slot.store_client(Some(secret_id), catalog.clone(), self.clock.now());

        Ok(catalog)
    }

    pub(crate) fn evict_catalog_client(&self, id: &CatalogId, failed: &Arc<dyn Catalog>) {
        self.catalogs.evict_client(id, failed);
    }

    async fn load_catalog_entry(&self, id: &CatalogId) -> Result<Option<(Ulid, CatalogConfig)>> {
        let Some(catalog) = self
            .db
            .get_decoded::<CatalogValue>(CatalogKey { id }.encode())
            .await?
        else {
            return Ok(None);
        };

        let config = self.read_catalog_secret(&catalog).await?;

        Ok(Some((catalog.secret_id, config)))
    }

    async fn read_catalog_secret(&self, value: &CatalogValue) -> Result<CatalogConfig> {
        let name = SecretName::new(value.secret_id.to_string())?;
        let secret = self.secret_store.get(&name).await?;

        Ok(serde_json::from_str(secret.value())?)
    }
}

impl CatalogSlotCache {
    /// Creates an in-memory TTL catalog cache with per-catalog single-flight refresh slots.
    pub fn new(ttl: Duration) -> Self {
        Self {
            ttl: TimeDelta::from_std(ttl).unwrap_or(TimeDelta::MAX),
            slots: Mutex::new(HashMap::new()),
        }
    }

    /// Computes the cache expiration timestamp relative to `now`.
    pub fn expires_at(&self, now: DateTime<Utc>) -> DateTime<Utc> {
        now + self.ttl
    }

    pub(crate) fn get_config(&self, id: &CatalogId, now: DateTime<Utc>) -> Option<CatalogConfig> {
        // PANIC: slots mutex only guards in-memory HashMap lookups.
        let slot = self
            .slots
            .lock()
            .expect("catalog cache lock")
            .get(id)?
            .clone();
        slot.get_config(now)
    }

    /// Returns a fresh cached catalog client for `id`, if present and unexpired.
    pub fn get_client(&self, id: &CatalogId, now: DateTime<Utc>) -> Option<Arc<dyn Catalog>> {
        // PANIC: slots mutex only guards in-memory HashMap lookups.
        let slot = self
            .slots
            .lock()
            .expect("catalog cache lock")
            .get(id)?
            .clone();
        slot.get_client(now)
    }

    /// Returns or creates the refresh slot for `id`, pruning expired entries when full.
    pub fn slot_for(&self, id: &CatalogId, now: DateTime<Utc>) -> Arc<CatalogSlot> {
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

    pub(crate) fn put_committed(
        &self,
        id: &CatalogId,
        secret_id: Ulid,
        config: CatalogConfig,
        now: DateTime<Utc>,
    ) {
        let slot = self.slot_for(id, now);
        slot.store_config(Some(secret_id), config, self.expires_at(now));
    }

    /// Removes `id` from the cache and clears its slot.
    pub fn evict(&self, id: &CatalogId) {
        // PANIC: slots mutex only guards in-memory HashMap removals.
        let removed = self.slots.lock().expect("catalog cache lock").remove(id);
        if let Some(slot) = removed {
            slot.clear();
        }
    }

    pub(crate) fn evict_client(&self, id: &CatalogId, failed: &Arc<dyn Catalog>) {
        // PANIC: slots mutex only guards in-memory HashMap lookups.
        let slot = self
            .slots
            .lock()
            .expect("catalog cache lock")
            .get(id)
            .cloned();
        if let Some(slot) = slot {
            slot.evict_client(failed);
        }
    }
}

impl CatalogSlot {
    /// Returns the cached catalog configuration regardless of TTL expiry.
    pub fn current_config(&self) -> Option<CatalogConfig> {
        // PANIC: cached RwLock only guards in-memory field clones.
        self.cached
            .read()
            .expect("catalog slot lock")
            .as_ref()
            .map(|entry| entry.config.clone())
    }

    /// Returns a fresh cached catalog client if both config TTL and client age are unexpired.
    pub fn get_client(&self, now: DateTime<Utc>) -> Option<Arc<dyn Catalog>> {
        // PANIC: cached RwLock only guards in-memory field clones.
        let guard = self.cached.read().expect("catalog slot lock");
        let entry = guard.as_ref()?;
        if now >= entry.expires_at {
            return None;
        }
        let (catalog, client_expires_at) = entry.catalog.as_ref()?;
        (now < *client_expires_at).then(|| catalog.clone())
    }

    /// Reuses the cached client and extends its config TTL if `config` matches and the client has not expired.
    pub fn reuse_client_if_matching(
        &self,
        config: &CatalogConfig,
        now: DateTime<Utc>,
        expires_at: DateTime<Utc>,
    ) -> Option<Arc<dyn Catalog>> {
        // PANIC: cached RwLock only guards in-memory field updates.
        let mut guard = self.cached.write().expect("catalog slot lock");
        let entry = guard.as_mut()?;
        if &entry.config != config {
            return None;
        }
        let (catalog, client_expires_at) = entry.catalog.as_ref()?;
        if now < *client_expires_at {
            let catalog = catalog.clone();
            entry.expires_at = expires_at;
            Some(catalog)
        } else {
            None
        }
    }

    /// Stores a newly built catalog client and its configuration with fresh TTLs.
    pub fn store_client_entry(
        &self,
        config: CatalogConfig,
        catalog: Arc<dyn Catalog>,
        now: DateTime<Utc>,
        expires_at: DateTime<Utc>,
    ) {
        // PANIC: cached RwLock only guards in-memory field updates.
        *self.cached.write().expect("catalog slot lock") = Some(CachedCatalog {
            secret_id: None,
            config,
            catalog: Some((catalog, now + MAX_CATALOG_CLIENT_AGE)),
            expires_at,
        });
    }

    fn get_config(&self, now: DateTime<Utc>) -> Option<CatalogConfig> {
        // PANIC: cached RwLock only guards in-memory field clones.
        let guard = self.cached.read().expect("catalog slot lock");
        let entry = guard.as_ref()?;
        (now < entry.expires_at).then(|| entry.config.clone())
    }

    fn get_secret_and_config(&self, now: DateTime<Utc>) -> Option<(Ulid, CatalogConfig)> {
        // PANIC: cached RwLock only guards in-memory field clones.
        let guard = self.cached.read().expect("catalog slot lock");
        let entry = guard.as_ref()?;
        (now < entry.expires_at).then(|| Some((entry.secret_id?, entry.config.clone())))?
    }

    fn store_config(
        &self,
        secret_id: Option<Ulid>,
        config: CatalogConfig,
        expires_at: DateTime<Utc>,
    ) {
        // PANIC: cached RwLock only guards in-memory field updates.
        let mut guard = self.cached.write().expect("catalog slot lock");
        let catalog = guard
            .as_ref()
            .filter(|existing| existing.secret_id == secret_id && existing.config == config)
            .and_then(|existing| existing.catalog.clone());

        *guard = Some(CachedCatalog {
            secret_id,
            config,
            catalog,
            expires_at,
        });
    }

    fn store_client(&self, secret_id: Option<Ulid>, catalog: Arc<dyn Catalog>, now: DateTime<Utc>) {
        // PANIC: cached RwLock only guards in-memory field updates.
        let mut guard = self.cached.write().expect("catalog slot lock");
        if let Some(entry) = guard.as_mut()
            && entry.secret_id == secret_id
        {
            entry.catalog = Some((catalog, now + MAX_CATALOG_CLIENT_AGE));
        }
    }

    fn evict_client(&self, failed: &Arc<dyn Catalog>) {
        // PANIC: cached RwLock only guards in-memory field updates.
        let mut guard = self.cached.write().expect("catalog slot lock");
        if let Some(entry) = guard.as_mut()
            && entry
                .catalog
                .as_ref()
                .is_some_and(|(current, _)| Arc::ptr_eq(current, failed))
        {
            entry.catalog = None;
        }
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
            .is_none_or(|entry| {
                now >= entry.expires_at
                    || entry
                        .catalog
                        .as_ref()
                        .is_some_and(|(_, client_expires_at)| now >= *client_expires_at)
            })
    }
}

fn validate_rest_properties<V>(properties: &HashMap<String, V>) -> Result<()> {
    for key in RESERVED_REST_PROPERTIES {
        if properties.contains_key(key) {
            return Err(Error::ReservedCatalogProperty(key));
        }
    }

    Ok(())
}
