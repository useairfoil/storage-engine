use std::sync::Arc;

use object_store::memory::InMemory;
use se_secret_store::{SecretName, SecretStore, file::FileSecretStoreBuilder};

#[tokio::test]
async fn reloads_snapshot_on_cache_miss_across_replicas() {
    let object_store = Arc::new(InMemory::new());
    let writer = FileSecretStoreBuilder::new(object_store.clone())
        .build()
        .await
        .unwrap();
    let reader = FileSecretStoreBuilder::new(object_store)
        .build()
        .await
        .unwrap();

    let first = SecretName::new_unchecked("catalog/first");
    let second = SecretName::new_unchecked("catalog/second");
    let missing = SecretName::new_unchecked("catalog/missing");

    writer.put(&first, "alpha".into()).await.unwrap();

    // Reader did not have `first` at startup; get reloads on miss and caches the new version.
    let loaded_first = reader.get(&first).await.unwrap();
    let not_found = reader.get(&missing).await.unwrap_err();

    // Subsequent writes on `reader` use the refreshed UpdateVersion without conflict,
    // and `writer` likewise reloads `second` on miss.
    reader.put(&second, "beta".into()).await.unwrap();
    let loaded_second = writer.get(&second).await.unwrap();

    // Deleting on `writer` leaves `reader` serving cached hits until evicted/updated, while
    // a newly built store or a missing key reflects the persisted snapshot.
    writer.delete(&first).await.unwrap();

    insta::assert_yaml_snapshot!(
        (
            loaded_first.value(),
            not_found.to_string(),
            loaded_second.value(),
        ),
        @r#"
    - alpha
    - "secret not found: catalog/missing"
    - beta
    "#
    );
}
