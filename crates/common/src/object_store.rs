//! Object store configuration and a single-object [`TransactionalStorageProtocol`].
//!
//! Unlike slatedb's `ObjectStoreSequencedStorageProtocol`, which writes a new file per
//! version, this protocol always reads and writes the same object and relies on
//! conditional puts (`PutMode::Create`/`PutMode::Update`) for compare-and-swap semantics.

use std::{collections::HashMap, sync::Arc};

use async_trait::async_trait;
use object_store::{
    Error::{AlreadyExists, NotFound, Precondition},
    ObjectStore, ObjectStoreExt, PutMode, PutOptions, PutPayload, PutResult, UpdateVersion,
    aws::AmazonS3Builder,
    azure::MicrosoftAzureBuilder,
    path::Path,
    prefix::PrefixStore,
};
use serde::Deserialize;
use slatedb_txn_obj::{ObjectCodec, TransactionalObjectError, TransactionalStorageProtocol};

#[derive(Deserialize)]
#[serde(tag = "scheme", content = "options", rename_all = "snake_case")]
pub enum ObjectStoreConfig {
    S3(HashMap<String, String>),
    Azblob(HashMap<String, String>),
}

/// The version of an object as observed in an [`ObjectStore`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectVersion(pub Option<UpdateVersion>);

/// Implements [`TransactionalStorageProtocol<T, ObjectVersion>`] on object storage using
/// a single object and compare-and-swap (CAS) updates.
pub struct ObjectStoreStorageProtocol<T> {
    object_store: Arc<dyn ObjectStore>,
    path: Path,
    codec: Box<dyn ObjectCodec<T>>,
}

impl ObjectStoreConfig {
    /// Builds a native object store using ambient configuration, explicit overrides, and an optional root.
    pub fn build(&self) -> object_store::Result<Arc<dyn ObjectStore>> {
        let (store, options): (Arc<dyn ObjectStore>, _) = match self {
            Self::S3(options) => {
                let mut builder = AmazonS3Builder::from_env();
                for (key, value) in options {
                    if key != "root" {
                        let key = match key.as_str() {
                            "enable_virtual_host_style" => "virtual_hosted_style_request",
                            key => key,
                        };
                        builder = builder.with_config(key.parse()?, value);
                    }
                }
                (Arc::new(builder.build()?), options)
            }
            Self::Azblob(options) => {
                let mut builder = MicrosoftAzureBuilder::from_env();
                for (key, value) in options {
                    if key != "root" {
                        let key = match key.as_str() {
                            "container" => "container_name",
                            key => key,
                        };
                        builder = builder.with_config(key.parse()?, value);
                    }
                }
                (Arc::new(builder.build()?), options)
            }
        };
        Ok(match options.get("root") {
            Some(root) => Arc::new(PrefixStore::new(store, root.as_str())),
            None => store,
        })
    }
}

impl ObjectVersion {
    /// The version of an object that does not exist yet.
    pub fn initial() -> Self {
        Self(None)
    }
}

impl<T> ObjectStoreStorageProtocol<T> {
    pub fn new(
        object_store: Arc<dyn ObjectStore>,
        path: Path,
        codec: Box<dyn ObjectCodec<T>>,
    ) -> Self {
        Self {
            object_store,
            path,
            codec,
        }
    }
}

impl From<Option<UpdateVersion>> for ObjectVersion {
    fn from(version: Option<UpdateVersion>) -> Self {
        Self(version)
    }
}

impl From<UpdateVersion> for ObjectVersion {
    fn from(version: UpdateVersion) -> Self {
        Self(Some(version))
    }
}

impl From<PutResult> for ObjectVersion {
    fn from(result: PutResult) -> Self {
        Self(Some(UpdateVersion::from(result)))
    }
}

#[async_trait]
impl<T: Send + Sync> TransactionalStorageProtocol<T, ObjectVersion>
    for ObjectStoreStorageProtocol<T>
{
    async fn write(
        &self,
        current_id: Option<ObjectVersion>,
        new_value: &T,
    ) -> Result<ObjectVersion, TransactionalObjectError> {
        let payload = self.codec.encode(new_value);
        let mode = match current_id {
            None | Some(ObjectVersion(None)) => PutMode::Create,
            Some(ObjectVersion(Some(version))) => PutMode::Update(version),
        };

        match self
            .object_store
            .put_opts(
                &self.path,
                PutPayload::from_bytes(payload),
                PutOptions::from(mode),
            )
            .await
        {
            Ok(result) => Ok(ObjectVersion::from(result)),
            Err(AlreadyExists { .. } | Precondition { .. }) => {
                Err(TransactionalObjectError::ObjectVersionExists)
            }
            Err(e) => Err(e.into()),
        }
    }

    async fn try_read_latest(
        &self,
    ) -> Result<Option<(ObjectVersion, T)>, TransactionalObjectError> {
        match self.object_store.get(&self.path).await {
            Ok(result) => {
                let version = ObjectVersion::from(UpdateVersion {
                    e_tag: result.meta.e_tag.clone(),
                    version: result.meta.version.clone(),
                });
                let bytes = result.bytes().await?;
                let value = self
                    .codec
                    .decode(&bytes)
                    .map_err(TransactionalObjectError::CallbackError)?;
                Ok(Some((version, value)))
            }
            Err(NotFound { .. }) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }
}
