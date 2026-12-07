//! Controllable in-memory secret store for tests.

use std::{
    collections::BTreeMap,
    sync::{Mutex, MutexGuard},
};

use async_trait::async_trait;

use crate::{Error, Result, Secret, SecretName, SecretStore};

#[derive(Debug, Default)]
pub struct MockSecretStore {
    inner: Mutex<InnerState>,
}

#[derive(Debug, Default)]
struct InnerState {
    secrets: BTreeMap<SecretName, String>,
    fail_puts: bool,
}

impl MockSecretStore {
    /// Creates an empty controllable mock secret store.
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns the stored value for a secret name if present.
    pub fn value(&self, name: &SecretName) -> Option<String> {
        self.lock().secrets.get(name).cloned()
    }

    /// Returns whether a secret with the given name is currently stored.
    pub fn contains(&self, name: &SecretName) -> bool {
        self.lock().secrets.contains_key(name)
    }

    /// Returns the sorted names of all currently stored secrets.
    pub fn names(&self) -> Vec<SecretName> {
        self.lock().secrets.keys().cloned().collect()
    }

    /// Returns the number of currently stored secrets.
    pub fn len(&self) -> usize {
        self.lock().secrets.len()
    }

    /// Returns whether no secrets are currently stored.
    pub fn is_empty(&self) -> bool {
        self.lock().secrets.is_empty()
    }

    /// Configures whether `put` calls fail with a store error.
    pub fn fail_puts(&self, fail: bool) {
        self.lock().fail_puts = fail;
    }

    fn lock(&self) -> MutexGuard<'_, InnerState> {
        // PANIC: MockSecretStore mutex is only poisoned if a test panics while holding it.
        self.inner.lock().unwrap()
    }
}

#[async_trait]
impl SecretStore for MockSecretStore {
    async fn get(&self, name: &SecretName) -> Result<Secret> {
        let inner = self.lock();
        let value = inner
            .secrets
            .get(name)
            .cloned()
            .ok_or_else(|| Error::NotFound(name.clone()))?;

        Ok(Secret::new(name.clone(), value))
    }

    async fn put(&self, name: &SecretName, value: String) -> Result<()> {
        let mut inner = self.lock();

        if inner.fail_puts {
            return Err(Error::Generic {
                store: "mock",
                source: std::io::Error::other("secret write unavailable").into(),
            });
        }

        inner.secrets.insert(name.clone(), value);

        Ok(())
    }

    async fn delete(&self, name: &SecretName) -> Result<()> {
        self.lock().secrets.remove(name);

        Ok(())
    }
}
