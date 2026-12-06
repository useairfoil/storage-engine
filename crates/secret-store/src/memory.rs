use std::sync::Arc;

use async_trait::async_trait;
use dashmap::DashMap;

use crate::{Error, Result, Secret, SecretName, SecretStore};

#[derive(Debug, Default, Clone)]
pub struct InMemorySecretStore {
    secrets: Arc<DashMap<SecretName, String>>,
}

impl InMemorySecretStore {
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait]
impl SecretStore for InMemorySecretStore {
    async fn get(&self, name: &SecretName) -> Result<Secret> {
        let value = self
            .secrets
            .get(name)
            .ok_or_else(|| Error::NotFound(name.clone()))?
            .value()
            .clone();

        Ok(Secret::new(name.clone(), value))
    }

    async fn put(&self, name: &SecretName, value: String) -> Result<()> {
        self.secrets.insert(name.clone(), value);
        Ok(())
    }

    async fn delete(&self, name: &SecretName) -> Result<()> {
        self.secrets.remove(name);
        Ok(())
    }
}
