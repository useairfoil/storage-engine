use std::sync::Arc;

use object_store::memory::InMemory;
use se_common::{clock::MockSystemClock, rand::SeRand};
use se_metadata::{Error, FORMAT_VERSION, Metadata};
use se_secret_store::testing::MockSecretStore;
use slatedb::Db;

const FORMAT_VERSION_KEY: &[u8] = &[0x00, 0x00];

#[tokio::test]
async fn open_rejects_incompatible_format_versions() -> Result<(), Box<dyn std::error::Error>> {
    let store = Arc::new(InMemory::new());
    let secrets = Arc::new(MockSecretStore::new());
    let rng = Arc::new(SeRand::new(42));
    let clock = Arc::new(MockSystemClock::with_time(1_000));

    let metadata = Metadata::new(
        "metadata",
        store.clone(),
        secrets.clone(),
        rng.clone(),
        clock.clone(),
    )
    .await?;
    metadata.close().await?;

    let reopened = Metadata::new(
        "metadata",
        store,
        secrets.clone(),
        rng.clone(),
        clock.clone(),
    )
    .await?;
    reopened.close().await?;

    // Unsupported format version is rejected.
    let unsupported_store = Arc::new(InMemory::new());
    let db = Db::open("metadata", unsupported_store.clone()).await?;
    db.put(FORMAT_VERSION_KEY, [0x08, 0x03]).await?;
    db.close().await?;

    let unsupported = Metadata::new(
        "metadata",
        unsupported_store,
        secrets.clone(),
        rng.clone(),
        clock.clone(),
    )
    .await;
    assert!(matches!(
        unsupported,
        Err(Error::UnsupportedFormatVersion {
            found: 3,
            supported: FORMAT_VERSION,
        })
    ));

    // Non-empty database missing format version is rejected.
    let legacy_store = Arc::new(InMemory::new());
    let db = Db::open("metadata", legacy_store.clone()).await?;
    db.put(b"legacy-key", b"legacy-value").await?;
    db.close().await?;

    let missing = Metadata::new("metadata", legacy_store, secrets, rng, clock).await;
    assert!(matches!(missing, Err(Error::MissingFormatVersion)));

    Ok(())
}
