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

pub(crate) use keys::{
    CatalogKey, FormatVersionKey, ReadyWorkKey, TableKey, TableRecordType, WorkerAssignmentKey,
};
pub(crate) use values::{
    CatalogValue, DataFileRevisionValue, DeletionVectorRevisionValue, FormatVersionValue,
    ProtoValue, ReceiptPruneCursorValue, WalStateValue, decode, encode,
};
