//! Object store configuration.

use std::{collections::HashMap, sync::Arc};

use object_store::ObjectStore;
use object_store_opendal::OpendalStore;
use opendal::{
    Operator,
    layers::RetryLayer,
    services::{Azblob, S3},
};
use serde::Deserialize;

#[derive(Deserialize)]
#[serde(tag = "scheme", content = "options", rename_all = "snake_case")]
pub enum ObjectStoreConfig {
    S3(HashMap<String, String>),
    Azblob(HashMap<String, String>),
}

impl ObjectStoreConfig {
    /// Builds an OpenDAL operator from this configuration.
    pub fn build_operator(&self) -> opendal::Result<Operator> {
        let operator = match self {
            Self::S3(options) => Operator::from_iter::<S3>(options.clone())?,
            Self::Azblob(options) => Operator::from_iter::<Azblob>(options.clone())?,
        };
        Ok(operator.layer(RetryLayer::new()))
    }

    /// Builds an object store client backed by an OpenDAL operator.
    pub fn build(&self) -> object_store::Result<Arc<dyn ObjectStore>> {
        let operator = self
            .build_operator()
            .map_err(|source| object_store::Error::Generic {
                store: "opendal",
                source: Box::new(source),
            })?;
        Ok(Arc::new(OpendalStore::new(operator)))
    }
}
