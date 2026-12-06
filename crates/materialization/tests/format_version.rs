use std::sync::Arc;

use object_store::memory::InMemory;
use se_common::{clock::MockSystemClock, rand::SeRand};
use se_materialization::{Error, INDEX_FORMAT_VERSION, TableIndex};
use slatedb::Db;

const FORMAT_VERSION_KEY: &[u8] = &[0x00];

#[tokio::test]
async fn open_rejects_incompatible_format_versions() -> Result<(), Box<dyn std::error::Error>> {
    let unsupported_store = Arc::new(InMemory::new());
    let db = Db::open("pk-index", unsupported_store.clone()).await?;
    // Protobuf encoding of FormatVersion { version: Some(2) }.
    db.put(FORMAT_VERSION_KEY, [0x08, 0x02]).await?;
    db.close().await?;

    let unsupported = TableIndex::open(
        "pk-index",
        unsupported_store,
        1,
        Arc::new(SeRand::new(42)),
        Arc::new(MockSystemClock::with_time(1_000)),
    )
    .await;
    assert!(matches!(
        unsupported,
        Err(Error::UnsupportedFormatVersion {
            found: 2,
            supported: INDEX_FORMAT_VERSION,
        })
    ));

    let unversioned_store = Arc::new(InMemory::new());
    let db = Db::open("pk-index", unversioned_store.clone()).await?;
    db.put(b"epoch", b"1").await?;
    db.close().await?;

    let missing = TableIndex::open(
        "pk-index",
        unversioned_store,
        1,
        Arc::new(SeRand::new(42)),
        Arc::new(MockSystemClock::with_time(1_000)),
    )
    .await;
    assert!(matches!(missing, Err(Error::MissingFormatVersion)));

    Ok(())
}
