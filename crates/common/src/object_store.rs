//! Object store configuration.

use std::{collections::HashMap, sync::Arc};

use object_store::{
    ObjectStore, aws::AmazonS3Builder, azure::MicrosoftAzureBuilder, prefix::PrefixStore,
};
use serde::Deserialize;

#[derive(Deserialize)]
#[serde(tag = "scheme", content = "options", rename_all = "snake_case")]
pub enum ObjectStoreConfig {
    S3(HashMap<String, String>),
    Azblob(HashMap<String, String>),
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
