use std::{collections::BTreeMap, sync::Arc};

use async_trait::async_trait;
use dashmap::DashMap;
use object_store::{
    Error as ObjectStoreError, ObjectStore, ObjectStoreExt, PutMode, UpdateVersion, path::Path,
};
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;
use tracing::{debug, instrument, warn};

use crate::{Error, Result, Secret, SecretName, SecretStore};

pub const DEFAULT_LOCATION: &str = "secrets.json";

#[derive(Debug)]
pub struct FileSecretStore {
    store: Arc<dyn ObjectStore>,
    location: Path,
    secrets: DashMap<SecretName, String>,
    version: Mutex<Option<UpdateVersion>>,
}

pub struct FileSecretStoreBuilder {
    store: Arc<dyn ObjectStore>,
    location: Path,
}

#[derive(Debug, thiserror::Error)]
pub enum FileSecretStoreError {
    #[error("snapshot encoding error: {0}")]
    Encoding(#[from] serde_json::Error),
    #[error("object store error: {0}")]
    ObjectStore(#[from] ObjectStoreError),
}

#[derive(Debug, Default, Serialize, Deserialize)]
struct Snapshot {
    secrets: BTreeMap<String, String>,
}

enum WriteError {
    Conflict,
    Store(FileSecretStoreError),
}

#[async_trait]
impl SecretStore for FileSecretStore {
    #[instrument(
        name = "secret_store.operation",
        skip_all,
        fields(operation = "get", name = %name),
        err
    )]
    async fn get(&self, name: &SecretName) -> Result<Secret> {
        if let Some(entry) = self.secrets.get(name) {
            return Ok(Secret::new(name.clone(), entry.value().clone()));
        }

        let mut version = self.version.lock().await;
        if let Some(entry) = self.secrets.get(name) {
            return Ok(Secret::new(name.clone(), entry.value().clone()));
        }

        *version = self.reload().await?;

        let value = self
            .secrets
            .get(name)
            .ok_or_else(|| Error::NotFound(name.clone()))?
            .value()
            .clone();

        Ok(Secret::new(name.clone(), value))
    }

    #[instrument(
        name = "secret_store.operation",
        skip_all,
        fields(operation = "put", name = %name),
        err
    )]
    async fn put(&self, name: &SecretName, value: String) -> Result<()> {
        self.write_snapshot(|secrets| {
            secrets.insert(name.clone(), value.clone());
        })
        .await
    }

    #[instrument(
        name = "secret_store.operation",
        skip_all,
        fields(operation = "delete", name = %name),
        err
    )]
    async fn delete(&self, name: &SecretName) -> Result<()> {
        self.write_snapshot(|secrets| {
            secrets.remove(name);
        })
        .await
    }
}

impl FileSecretStoreBuilder {
    pub fn new(store: Arc<dyn ObjectStore>) -> Self {
        Self {
            store,
            location: Path::from(DEFAULT_LOCATION),
        }
    }

    pub fn with_location(mut self, location: impl Into<Path>) -> Self {
        self.location = location.into();
        self
    }

    pub async fn build(self) -> Result<FileSecretStore> {
        warn!(location = %self.location, "writing secrets to object storage. DO NOT USE IN PRODUCTION.");

        let store = FileSecretStore {
            store: self.store,
            location: self.location,
            secrets: DashMap::default(),
            version: Mutex::new(None),
        };

        let version = store.reload().await?;
        *store.version.lock().await = version;

        Ok(store)
    }
}

impl From<FileSecretStoreError> for Error {
    fn from(value: FileSecretStoreError) -> Self {
        Self::Generic {
            store: "file",
            source: Box::new(value),
        }
    }
}

impl FileSecretStore {
    #[instrument(skip_all, err)]
    async fn write_snapshot<F>(&self, apply: F) -> Result<()>
    where
        F: Fn(&DashMap<SecretName, String>),
    {
        let mut version = self.version.lock().await;
        debug!(?version, "writing secret store snapshot");

        loop {
            apply(&self.secrets);

            match self.persist(version.as_ref()).await {
                Ok(new_version) => {
                    *version = new_version;
                    return Ok(());
                }
                Err(WriteError::Conflict) => {
                    debug!(location = %self.location, "snapshot changed by another writer, reloading");
                    *version = self.reload().await?;
                }
                Err(WriteError::Store(e)) => return Err(e.into()),
            }
        }
    }

    async fn persist(
        &self,
        version: Option<&UpdateVersion>,
    ) -> Result<Option<UpdateVersion>, WriteError> {
        let snapshot = Snapshot::from_secrets(&self.secrets);
        let payload =
            serde_json::to_vec_pretty(&snapshot).map_err(|e| WriteError::Store(e.into()))?;

        let put_mode = match version {
            None => PutMode::Create,
            Some(version) => PutMode::Update(version.clone()),
        };

        match self
            .store
            .put_opts(&self.location, payload.into(), put_mode.into())
            .await
        {
            Ok(result) => Ok(Some(UpdateVersion {
                e_tag: result.e_tag,
                version: result.version,
            })),
            Err(ObjectStoreError::Precondition { .. } | ObjectStoreError::AlreadyExists { .. }) => {
                debug!("snapshot update rejected");
                Err(WriteError::Conflict)
            }
            Err(e) => Err(WriteError::Store(e.into())),
        }
    }

    async fn reload(&self) -> Result<Option<UpdateVersion>, FileSecretStoreError> {
        match self.store.get(&self.location).await {
            Ok(response) => {
                let meta = response.meta.clone();
                let bytes = response.bytes().await?;
                let snapshot: Snapshot = serde_json::from_slice(&bytes)?;

                self.secrets
                    .retain(|name, _| snapshot.secrets.contains_key(name.as_str()));

                for (name, value) in snapshot.secrets {
                    self.secrets.insert(SecretName::new_unchecked(name), value);
                }

                Ok(Some(UpdateVersion {
                    e_tag: meta.e_tag,
                    version: meta.version,
                }))
            }
            Err(ObjectStoreError::NotFound { .. }) => {
                self.secrets.clear();
                Ok(None)
            }
            Err(e) => Err(e.into()),
        }
    }
}

impl Snapshot {
    fn from_secrets(secrets: &DashMap<SecretName, String>) -> Self {
        let mut snapshot = BTreeMap::new();

        for entry in secrets.iter() {
            snapshot.insert(entry.key().as_str().to_owned(), entry.value().clone());
        }

        Self { secrets: snapshot }
    }
}
