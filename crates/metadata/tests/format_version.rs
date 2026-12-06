use std::sync::Arc;

use object_store::memory::InMemory;
use se_common::{clock::MockSystemClock, rand::SeRand};
use se_metadata::{Error, FORMAT_VERSION, Metadata};
use se_secret_store::testing::MockSecretStore;
use slatedb::Db;

const FORMAT_VERSION_KEY: &[u8] = &[0x00, 0x00];

#[tokio::test]
async fn open_initializes_format_version_and_reopens_cleanly()
-> Result<(), Box<dyn std::error::Error>> {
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

    let db = Db::open("metadata", store.clone()).await?;
    let raw = db
        .get(FORMAT_VERSION_KEY)
        .await?
        .expect("format version key written on open");
    insta::assert_snapshot!(hex::encode(&raw), @"0802");
    db.close().await?;

    let reopened = Metadata::new("metadata", store, secrets, rng, clock).await?;
    reopened.close().await?;

    Ok(())
}

#[tokio::test]
async fn open_rejects_unsupported_format_version() -> Result<(), Box<dyn std::error::Error>> {
    let store = Arc::new(InMemory::new());
    let db = Db::open("metadata", store.clone()).await?;
    // Protobuf encoding of FormatVersionProto { version: Some(3) }.
    db.put(FORMAT_VERSION_KEY, [0x08, 0x03]).await?;
    db.close().await?;

    let result = Metadata::new(
        "metadata",
        store,
        Arc::new(MockSecretStore::new()),
        Arc::new(SeRand::new(42)),
        Arc::new(MockSystemClock::with_time(1_000)),
    )
    .await;

    assert!(matches!(
        result,
        Err(Error::UnsupportedFormatVersion {
            found: 3,
            supported: FORMAT_VERSION,
        })
    ));

    Ok(())
}

#[tokio::test]
async fn open_rejects_non_empty_database_missing_format_version()
-> Result<(), Box<dyn std::error::Error>> {
    let store = Arc::new(InMemory::new());
    let db = Db::open("metadata", store.clone()).await?;
    db.put(b"legacy-key", b"legacy-value").await?;
    db.close().await?;

    let result = Metadata::new(
        "metadata",
        store,
        Arc::new(MockSecretStore::new()),
        Arc::new(SeRand::new(42)),
        Arc::new(MockSystemClock::with_time(1_000)),
    )
    .await;

    assert!(matches!(result, Err(Error::MissingFormatVersion)));

    Ok(())
}

#[tokio::test]
async fn open_rejects_malformed_format_version_payload() -> Result<(), Box<dyn std::error::Error>> {
    let store = Arc::new(InMemory::new());
    let db = Db::open("metadata", store.clone()).await?;
    db.put(FORMAT_VERSION_KEY, []).await?;
    db.close().await?;

    let result = Metadata::new(
        "metadata",
        store,
        Arc::new(MockSecretStore::new()),
        Arc::new(SeRand::new(42)),
        Arc::new(MockSystemClock::with_time(1_000)),
    )
    .await;

    assert!(matches!(
        result,
        Err(Error::InvalidEncoding("missing format version"))
    ));

    Ok(())
}
