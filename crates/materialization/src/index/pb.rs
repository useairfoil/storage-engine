//! Protobuf (`prost`) persistence schemas for table index values.
//!
//! Field tags are part of the on-disk wire format: never reuse removed tag numbers or change the
//! wire type of an existing tag.

use std::collections::BTreeMap;

use prost::{Enumeration, Message};

#[derive(Message)]
pub(super) struct FormatVersion {
    #[prost(uint32, optional, tag = "1")]
    pub version: Option<u32>,
}

#[derive(Message)]
pub(super) struct Epoch {
    #[prost(uint64, optional, tag = "1")]
    pub epoch: Option<u64>,
}

#[derive(Message)]
pub(super) struct IdentifierField {
    #[prost(sint32, tag = "1")]
    pub id: i32,
    #[prost(string, tag = "2")]
    pub field_type: String,
}

#[derive(Message)]
pub(super) struct IdentifierSchema {
    #[prost(message, repeated, tag = "1")]
    pub fields: Vec<IdentifierField>,
}

#[derive(Message)]
pub(super) struct IndexState {
    #[prost(uint64, tag = "1")]
    pub applied_through: u64,
    #[prost(uint64, tag = "2")]
    pub rebase_seq: u64,
    #[prost(message, optional, tag = "3")]
    pub identifiers: Option<IdentifierSchema>,
}

#[derive(Message)]
pub(super) struct RowLocation {
    #[prost(string, tag = "1")]
    pub file: String,
    #[prost(uint64, tag = "2")]
    pub row: u64,
}

#[derive(Message)]
pub(super) struct DeletionVectorMetadata {
    #[prost(string, tag = "1")]
    pub puffin_path: String,
    #[prost(string, tag = "2")]
    pub target_file: String,
    #[prost(uint64, tag = "3")]
    pub cardinality: u64,
    #[prost(uint64, tag = "4")]
    pub file_size: u64,
    #[prost(uint64, tag = "5")]
    pub offset: u64,
    #[prost(uint64, tag = "6")]
    pub length: u64,
}

#[derive(Message)]
pub(super) struct VectorState {
    #[prost(message, optional, tag = "1")]
    pub metadata: Option<DeletionVectorMetadata>,
    #[prost(bytes = "vec", tag = "2")]
    pub bitmap: Vec<u8>,
}

#[derive(Message)]
pub(super) struct WalRange {
    #[prost(uint64, tag = "1")]
    pub start: u64,
    #[prost(uint64, tag = "2")]
    pub end: u64,
}

#[derive(PartialEq, Message)]
pub(super) struct PartitionValue {
    #[prost(bytes = "vec", optional, tag = "1")]
    pub value: Option<Vec<u8>>,
}

#[derive(Message)]
pub(super) struct DataFileMetadata {
    #[prost(string, tag = "1")]
    pub path: String,
    #[prost(enumeration = "DataFileFormat", tag = "2")]
    pub format: i32,
    #[prost(uint64, tag = "3")]
    pub size: u64,
    #[prost(uint64, tag = "4")]
    pub num_rows: u64,
    #[prost(sint32, tag = "5")]
    pub partition_spec_id: i32,
    #[prost(btree_map = "sint32, message", tag = "6")]
    pub partition: BTreeMap<i32, PartitionValue>,
    #[prost(sint64, optional, tag = "7")]
    pub sort_order_id: Option<i64>,
    #[prost(btree_map = "sint32, uint64", tag = "8")]
    pub column_sizes: BTreeMap<i32, u64>,
    #[prost(btree_map = "sint32, uint64", tag = "9")]
    pub value_counts: BTreeMap<i32, u64>,
    #[prost(btree_map = "sint32, uint64", tag = "10")]
    pub null_value_counts: BTreeMap<i32, u64>,
    #[prost(btree_map = "sint32, uint64", tag = "11")]
    pub nan_value_counts: BTreeMap<i32, u64>,
    #[prost(btree_map = "sint32, bytes", tag = "12")]
    pub lower_bounds: BTreeMap<i32, Vec<u8>>,
    #[prost(btree_map = "sint32, bytes", tag = "13")]
    pub upper_bounds: BTreeMap<i32, Vec<u8>>,
}

#[derive(Message)]
pub(super) struct DeletionVectorReplacement {
    #[prost(message, optional, tag = "1")]
    pub previous: Option<DeletionVectorMetadata>,
    #[prost(message, optional, tag = "2")]
    pub current: Option<DeletionVectorMetadata>,
}

#[derive(Message)]
pub(super) struct MaterializationResult {
    #[prost(message, optional, tag = "1")]
    pub range: Option<WalRange>,
    #[prost(sint32, tag = "2")]
    pub schema_id: i32,
    #[prost(bytes = "vec", optional, tag = "3")]
    pub index_delta: Option<Vec<u8>>,
    #[prost(message, repeated, tag = "4")]
    pub data_files: Vec<DataFileMetadata>,
    #[prost(message, repeated, tag = "5")]
    pub deletion_vectors: Vec<DeletionVectorReplacement>,
}

#[derive(Message)]
pub(super) struct RebaseResult {
    #[prost(bytes = "vec", tag = "1")]
    pub rebase_id: Vec<u8>,
    #[prost(bytes = "vec", tag = "2")]
    pub index_delta: Vec<u8>,
    #[prost(message, repeated, tag = "3")]
    pub deletion_vectors: Vec<DeletionVectorReplacement>,
}

#[derive(Message)]
pub(super) struct RowEntry {
    #[prost(bytes = "vec", tag = "1")]
    pub key: Vec<u8>,
    #[prost(message, optional, tag = "2")]
    pub location: Option<RowLocation>,
}

#[derive(Message)]
pub(super) struct PreparedDelta {
    #[prost(message, optional, tag = "1")]
    pub result: Option<MaterializationResult>,
    #[prost(message, repeated, tag = "2")]
    pub identifiers: Vec<IdentifierField>,
    #[prost(uint32, tag = "3")]
    pub chunk_count: u32,
}

#[derive(Message)]
pub(super) struct PreparedRebaseDelta {
    #[prost(message, optional, tag = "1")]
    pub result: Option<RebaseResult>,
    #[prost(uint64, tag = "2")]
    pub applied_through: u64,
    #[prost(uint64, tag = "3")]
    pub expected_rebase_seq: u64,
    #[prost(string, repeated, tag = "4")]
    pub removed_vectors: Vec<String>,
    #[prost(uint32, tag = "5")]
    pub chunk_count: u32,
}

#[derive(Message)]
pub(super) struct PreparedDeltaChunk {
    #[prost(message, repeated, tag = "1")]
    pub rows: Vec<RowEntry>,
    #[prost(message, repeated, tag = "2")]
    pub vectors: Vec<VectorState>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Enumeration)]
#[repr(i32)]
pub(super) enum DataFileFormat {
    Unspecified = 0,
    Avro = 1,
    Orc = 2,
    Parquet = 3,
    Puffin = 4,
}
