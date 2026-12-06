//! Persistent metadata schema:
//!
//! - Ordered binary keys and protobuf binary values.
//! - Global keys use scope | record type | suffix, including a FormatVersion record checked on open.
//! - Table keys use scope | catalog ID | table UUID | record type | suffix.
//! - Key strings are escaped and terminated; UUIDs and ULIDs occupy 16 raw bytes.
//! - Only embedded Iceberg commit payloads use JSON inside protobuf byte fields.

mod keys;
mod pb;
#[cfg(feature = "test-util")]
pub mod testing;
mod values;

use std::marker::PhantomData;

use bytes::Bytes;
use slatedb::{Db, DbIterator, DbSnapshot, DbTransaction};

pub(crate) use keys::{
    CatalogKey, FormatVersionKey, ReadyWorkKey, Scan, TableKey, TableRecordType,
    WorkerAssignmentKey,
};
pub(crate) use values::{
    CatalogValue, DataFileRevisionValue, DeletionVectorRevisionValue, FormatVersionValue,
    ProtoValue, ReceiptPruneCursorValue, WalStateValue, decode, encode,
};

use crate::{Error, Result};

pub(crate) struct DecodedScan<T> {
    iter: DbIterator,
    _marker: PhantomData<T>,
}

pub(crate) trait KvRead {
    /// Reads raw bytes for `key`.
    async fn kv_get(&self, key: impl AsRef<[u8]> + Send) -> Result<Option<Bytes>>;

    /// Opens a prefix/suffix scan iterator.
    async fn kv_scan(&self, scan: Scan) -> Result<DbIterator>;

    /// Reads and decodes an optional protobuf value for `key`.
    async fn get_decoded<T: ProtoValue>(&self, key: impl AsRef<[u8]> + Send) -> Result<Option<T>> {
        self.kv_get(key)
            .await?
            .map(|bytes| decode(&bytes))
            .transpose()
    }

    /// Reads and decodes a required protobuf value for `key`, returning `missing` if absent.
    async fn get_required<T: ProtoValue>(
        &self,
        key: impl AsRef<[u8]> + Send,
        missing: Error,
    ) -> Result<T> {
        self.get_decoded(key).await?.ok_or(missing)
    }

    /// Opens a prefix/suffix scan that decodes each value on demand.
    async fn scan_decoded<T: ProtoValue>(&self, scan: Scan) -> Result<DecodedScan<T>> {
        Ok(DecodedScan {
            iter: self.kv_scan(scan).await?,
            _marker: PhantomData,
        })
    }
}

impl<T: ProtoValue> DecodedScan<T> {
    /// Returns the next key and decoded value from the scan.
    pub(crate) async fn next(&mut self) -> Result<Option<(Bytes, T)>> {
        self.iter
            .next()
            .await?
            .map(|entry| Ok((entry.key, decode(&entry.value)?)))
            .transpose()
    }

    /// Collects all decoded values from the scan without retaining keys.
    pub(crate) async fn collect_values(mut self) -> Result<Vec<T>> {
        let mut values = Vec::new();
        while let Some((_, value)) = self.next().await? {
            values.push(value);
        }
        Ok(values)
    }
}

/// Encodes `value` and writes it to `tx` under `key`.
pub(crate) fn put_encoded<T: ProtoValue>(
    tx: &DbTransaction,
    key: impl AsRef<[u8]>,
    value: &T,
) -> Result<()> {
    tx.put(key, encode(value))?;
    Ok(())
}

macro_rules! impl_kv_read {
    ($($ty:ty),+ $(,)?) => {
        $(
            impl KvRead for $ty {
                async fn kv_get(&self, key: impl AsRef<[u8]> + Send) -> Result<Option<Bytes>> {
                    Ok(self.get(key).await?)
                }

                async fn kv_scan(&self, scan: Scan) -> Result<DbIterator> {
                    Ok(self.scan_prefix(scan.prefix, scan.suffix).await?)
                }
            }
        )+
    };
}

impl_kv_read!(Db, DbSnapshot, DbTransaction);
