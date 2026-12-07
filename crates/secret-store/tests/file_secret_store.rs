use std::sync::Arc;

use object_store::memory::InMemory;
use se_secret_store::{SecretName, SecretStore, file::FileSecretStoreBuilder};

#[tokio::test]
async fn persists_reloads_and_reconciles_concurrent_replicas() {
    let object_store = Arc::new(InMemory::new());
    let writer = FileSecretStoreBuilder::new(object_store.clone())
        .build()
        .await
        .unwrap();
    let reader = FileSecretStoreBuilder::new(object_store.clone())
        .build()
        .await
        .unwrap();

    let first = SecretName::new_unchecked("catalog/first");
    let second = SecretName::new_unchecked("catalog/second");
    let missing = SecretName::new_unchecked("catalog/missing");

    writer.put(&first, "alpha".into()).await.unwrap();

    // Reader did not have `first` at startup; `get` reloads on miss and caches the new version.
    let loaded_first = reader.get(&first).await.unwrap();
    let not_found = reader.get(&missing).await.unwrap_err();

    // Concurrent writes from `reader` and `writer` resolve ETag conflicts via reload-and-retry.
    reader.put(&second, "beta".into()).await.unwrap();
    writer.delete(&first).await.unwrap();

    let reopened = FileSecretStoreBuilder::new(object_store)
        .build()
        .await
        .unwrap();
    let deleted_first = reopened.get(&first).await.unwrap_err();
    let persisted_second = reopened.get(&second).await.unwrap();

    insta::assert_yaml_snapshot!(
        (
            loaded_first.value(),
            not_found.to_string(),
            deleted_first.to_string(),
            persisted_second.value(),
        ),
        @r#"
    - alpha
    - "secret not found: catalog/missing"
    - "secret not found: catalog/first"
    - beta
    "#
    );
}
