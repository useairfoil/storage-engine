//! Shared protobuf (`prost`) persistence schemas for metadata and table index values.
//!
//! Field tags are part of the on-disk wire format: never reuse removed tag numbers or change the
//! wire type of an existing tag.

use std::collections::BTreeMap;

use prost::{Enumeration, Message};

#[derive(Message)]
pub struct FormatVersion {
    #[prost(uint32, optional, tag = "1")]
    pub version: Option<u32>,
}

#[derive(Message)]
pub struct WalRange {
    #[prost(uint64, tag = "1")]
    pub start: u64,
    #[prost(uint64, tag = "2")]
    pub end: u64,
}

#[derive(PartialEq, Message)]
pub struct PartitionValue {
    #[prost(bytes = "vec", optional, tag = "1")]
    pub value: Option<Vec<u8>>,
}

#[derive(Message)]
pub struct DataFileMetadata {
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
pub struct DeletionVectorMetadata {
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
pub struct DeletionVectorReplacement {
    #[prost(message, optional, tag = "1")]
    pub previous: Option<DeletionVectorMetadata>,
    #[prost(message, optional, tag = "2")]
    pub current: Option<DeletionVectorMetadata>,
}

#[derive(Message)]
pub struct MaterializationResult {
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
pub struct RebaseResult {
    #[prost(bytes = "vec", tag = "1")]
    pub rebase_id: Vec<u8>,
    #[prost(bytes = "vec", tag = "2")]
    pub index_delta: Vec<u8>,
    #[prost(message, repeated, tag = "3")]
    pub deletion_vectors: Vec<DeletionVectorReplacement>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Enumeration)]
#[repr(i32)]
pub enum DataFileFormat {
    Unspecified = 0,
    Avro = 1,
    Orc = 2,
    Parquet = 3,
    Puffin = 4,
}
