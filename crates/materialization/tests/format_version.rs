use std::sync::Arc;

use object_store::memory::InMemory;
use se_common::{clock::MockSystemClock, rand::SeRand};
use se_materialization::{Error, INDEX_FORMAT_VERSION, TableIndex};
use slatedb::Db;

const FORMAT_VERSION_KEY: &[u8] = &[0x00];

#[tokio::test]
async fn open_initializes_format_version_and_reopens_cleanly()
-> Result<(), Box<dyn std::error::Error>> {
    let store = Arc::new(InMemory::new());
    let rng = Arc::new(SeRand::new(42));
    let clock = Arc::new(MockSystemClock::with_time(1_000));

    let index = TableIndex::open("pk-index", store.clone(), 1, rng.clone(), clock.clone()).await?;
    index.close().await?;

    let db = Db::open("pk-index", store.clone()).await?;
    let raw = db
        .get(FORMAT_VERSION_KEY)
        .await?
        .expect("format version key written on open");
    insta::assert_snapshot!(hex::encode(&raw), @"0801");
    db.close().await?;

    let reopened = TableIndex::open("pk-index", store, 1, rng, clock).await?;
    reopened.close().await?;

    Ok(())
}

#[tokio::test]
async fn open_rejects_unsupported_format_version() -> Result<(), Box<dyn std::error::Error>> {
    let store = Arc::new(InMemory::new());
    let db = Db::open("pk-index", store.clone()).await?;
    // Protobuf encoding of FormatVersion { version: Some(2) }.
    db.put(FORMAT_VERSION_KEY, [0x08, 0x02]).await?;
    db.close().await?;

    let result = TableIndex::open(
        "pk-index",
        store,
        1,
        Arc::new(SeRand::new(42)),
        Arc::new(MockSystemClock::with_time(1_000)),
    )
    .await;

    assert!(matches!(
        result,
        Err(Error::UnsupportedFormatVersion {
            found: 2,
            supported: INDEX_FORMAT_VERSION,
        })
    ));

    Ok(())
}

#[tokio::test]
async fn open_rejects_non_empty_database_missing_format_version()
-> Result<(), Box<dyn std::error::Error>> {
    let store = Arc::new(InMemory::new());
    let db = Db::open("pk-index", store.clone()).await?;
    db.put(b"epoch", b"1").await?;
    db.close().await?;

    let result = TableIndex::open(
        "pk-index",
        store,
        1,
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
    let db = Db::open("pk-index", store.clone()).await?;
    db.put(FORMAT_VERSION_KEY, []).await?;
    db.close().await?;

    let result = TableIndex::open(
        "pk-index",
        store,
        1,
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
