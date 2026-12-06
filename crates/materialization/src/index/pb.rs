//! Protobuf (`prost`) persistence schemas for table index values.
//!
//! Field tags are part of the on-disk wire format: never reuse removed tag numbers or change the
//! wire type of an existing tag.

use prost::Message;
use se_metadata::wire::pb::{DeletionVectorMetadata, MaterializationResult, RebaseResult};

#[derive(Message)]
pub struct Epoch {
    #[prost(uint64, optional, tag = "1")]
    pub epoch: Option<u64>,
}

#[derive(Message)]
pub struct IdentifierField {
    #[prost(sint32, tag = "1")]
    pub id: i32,
    #[prost(string, tag = "2")]
    pub field_type: String,
}

#[derive(Message)]
pub struct IdentifierSchema {
    #[prost(message, repeated, tag = "1")]
    pub fields: Vec<IdentifierField>,
}

#[derive(Message)]
pub struct IndexState {
    #[prost(uint64, tag = "1")]
    pub applied_through: u64,
    #[prost(uint64, tag = "2")]
    pub rebase_seq: u64,
    #[prost(message, optional, tag = "3")]
    pub identifiers: Option<IdentifierSchema>,
}

#[derive(Message)]
pub struct RowLocation {
    #[prost(uint64, tag = "1")]
    pub file_id: u64,
    #[prost(uint64, tag = "2")]
    pub row: u64,
}

#[derive(Message)]
pub struct NextFileId {
    #[prost(uint64, optional, tag = "1")]
    pub next_file_id: Option<u64>,
}

#[derive(Message)]
pub struct FileId {
    #[prost(uint64, optional, tag = "1")]
    pub file_id: Option<u64>,
}

#[derive(Message)]
pub struct FileEntry {
    #[prost(string, tag = "1")]
    pub path: String,
    #[prost(uint64, tag = "2")]
    pub live_rows: u64,
}

#[derive(Message)]
pub struct FileRowDelta {
    #[prost(uint64, tag = "1")]
    pub file_id: u64,
    #[prost(sint64, tag = "2")]
    pub delta: i64,
}

#[derive(Message)]
pub struct VectorState {
    #[prost(message, optional, tag = "1")]
    pub metadata: Option<DeletionVectorMetadata>,
    #[prost(bytes = "vec", tag = "2")]
    pub bitmap: Vec<u8>,
}

#[derive(Message)]
pub struct RowEntry {
    #[prost(bytes = "vec", tag = "1")]
    pub key: Vec<u8>,
    #[prost(message, optional, tag = "2")]
    pub location: Option<RowLocation>,
}

#[derive(Message)]
pub struct PreparedDelta {
    #[prost(message, optional, tag = "1")]
    pub result: Option<MaterializationResult>,
    #[prost(message, repeated, tag = "2")]
    pub identifiers: Vec<IdentifierField>,
    #[prost(uint32, tag = "3")]
    pub chunk_count: u32,
    #[prost(message, repeated, tag = "4")]
    pub file_deltas: Vec<FileRowDelta>,
    #[prost(uint64, repeated, tag = "5")]
    pub pinned_file_ids: Vec<u64>,
}

#[derive(Message)]
pub struct PreparedRebaseDelta {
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
    #[prost(message, repeated, tag = "6")]
    pub file_deltas: Vec<FileRowDelta>,
    #[prost(uint64, repeated, tag = "7")]
    pub pinned_file_ids: Vec<u64>,
    #[prost(uint64, repeated, tag = "8")]
    pub removed_file_ids: Vec<u64>,
}

#[derive(Message)]
pub struct PreparedDeltaChunk {
    #[prost(message, repeated, tag = "1")]
    pub rows: Vec<RowEntry>,
    #[prost(message, repeated, tag = "2")]
    pub vectors: Vec<VectorState>,
}
