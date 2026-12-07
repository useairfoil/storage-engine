//! Table index values use protobuf (`prost`) persistence schemas for backward-compatible evolution.

use bytes::Bytes;
pub(super) use se_metadata::wire::{FormatVersionValue, ProtoValue};
use se_metadata::{
    DeletionVectorMetadata, MaterializationResult, RebaseResult,
    wire::{decode_proto, encode_proto},
};
#[cfg(feature = "test-util")]
use serde::Serialize;

use super::{
    FileEntry, FileRowDelta, PreparedDelta, PreparedDeltaChunk, PreparedRebaseDelta,
    StoredRowLocation, VectorState, pb,
};
use crate::Result;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "test-util", derive(Serialize))]
pub(super) struct EpochValue {
    pub epoch: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "test-util", derive(Serialize))]
pub(super) struct NextFileIdValue {
    pub next_file_id: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "test-util", derive(Serialize))]
pub(super) struct FileIdValue {
    pub file_id: u64,
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "test-util", derive(Serialize))]
pub(super) struct IndexStateValue {
    pub applied_through: u64,
    pub rebase_seq: u64,
    pub identifiers: Option<Vec<(i32, String)>>,
}

/// Encodes a table index value in its protobuf persistence format.
pub(super) fn encode<T: ProtoValue>(value: &T) -> Bytes {
    encode_proto(value)
}

/// Decodes a table index value from its protobuf persistence format.
pub(super) fn decode<T: ProtoValue>(bytes: &[u8]) -> Result<T> {
    Ok(decode_proto(bytes)?)
}

impl ProtoValue for EpochValue {
    type Proto = pb::Epoch;

    fn to_proto(&self) -> Self::Proto {
        pb::Epoch {
            epoch: Some(self.epoch),
        }
    }

    fn from_proto(proto: Self::Proto) -> Result<Self, &'static str> {
        Ok(Self {
            epoch: proto.epoch.ok_or("missing writer epoch")?,
        })
    }
}

impl ProtoValue for IndexStateValue {
    type Proto = pb::IndexState;

    fn to_proto(&self) -> Self::Proto {
        pb::IndexState {
            applied_through: self.applied_through,
            rebase_seq: self.rebase_seq,
            identifiers: self
                .identifiers
                .as_ref()
                .map(|fields| pb::IdentifierSchema {
                    fields: to_identifier_fields(fields),
                }),
        }
    }

    fn from_proto(proto: Self::Proto) -> Result<Self, &'static str> {
        Ok(Self {
            applied_through: proto.applied_through,
            rebase_seq: proto.rebase_seq,
            identifiers: proto
                .identifiers
                .map(|schema| from_identifier_fields(schema.fields)),
        })
    }
}

impl ProtoValue for NextFileIdValue {
    type Proto = pb::NextFileId;

    fn to_proto(&self) -> Self::Proto {
        pb::NextFileId {
            next_file_id: Some(self.next_file_id),
        }
    }

    fn from_proto(proto: Self::Proto) -> Result<Self, &'static str> {
        let next_file_id = proto.next_file_id.ok_or("missing next file ID")?;
        if next_file_id == 0 {
            return Err("invalid next file ID");
        }

        Ok(Self { next_file_id })
    }
}

impl ProtoValue for FileIdValue {
    type Proto = pb::FileId;

    fn to_proto(&self) -> Self::Proto {
        pb::FileId {
            file_id: Some(self.file_id),
        }
    }

    fn from_proto(proto: Self::Proto) -> Result<Self, &'static str> {
        let file_id = proto.file_id.ok_or("missing file ID")?;
        if file_id == 0 {
            return Err("invalid file ID");
        }

        Ok(Self { file_id })
    }
}

impl ProtoValue for FileEntry {
    type Proto = pb::FileEntry;

    fn to_proto(&self) -> Self::Proto {
        pb::FileEntry {
            path: self.path.clone(),
            live_rows: self.live_rows,
        }
    }

    fn from_proto(proto: Self::Proto) -> Result<Self, &'static str> {
        if proto.path.is_empty() {
            return Err("missing file entry path");
        }

        Ok(Self {
            path: proto.path,
            live_rows: proto.live_rows,
        })
    }
}

impl ProtoValue for StoredRowLocation {
    type Proto = pb::RowLocation;

    fn to_proto(&self) -> Self::Proto {
        pb::RowLocation {
            file_id: self.file_id,
            row: self.row,
        }
    }

    fn from_proto(proto: Self::Proto) -> Result<Self, &'static str> {
        if proto.file_id == 0 {
            return Err("invalid row location file ID");
        }

        Ok(Self {
            file_id: proto.file_id,
            row: proto.row,
        })
    }
}

impl ProtoValue for VectorState {
    type Proto = pb::VectorState;

    fn to_proto(&self) -> Self::Proto {
        pb::VectorState {
            metadata: Some(self.metadata.to_proto()),
            bitmap: self.bitmap.clone(),
        }
    }

    fn from_proto(proto: Self::Proto) -> Result<Self, &'static str> {
        Ok(Self {
            metadata: DeletionVectorMetadata::from_proto(
                proto.metadata.ok_or("missing deletion vector metadata")?,
            )?,
            bitmap: proto.bitmap,
        })
    }
}

impl ProtoValue for PreparedDelta {
    type Proto = pb::PreparedDelta;

    fn to_proto(&self) -> Self::Proto {
        pb::PreparedDelta {
            result: Some(self.result.to_proto()),
            identifiers: to_identifier_fields(&self.identifiers),
            chunk_count: self.chunk_count,
            file_deltas: to_file_row_deltas(&self.file_deltas),
            pinned_file_ids: self.pinned_file_ids.clone(),
        }
    }

    fn from_proto(proto: Self::Proto) -> Result<Self, &'static str> {
        Ok(Self {
            result: MaterializationResult::from_proto(
                proto.result.ok_or("missing materialization result")?,
            )?,
            identifiers: from_identifier_fields(proto.identifiers),
            chunk_count: proto.chunk_count,
            file_deltas: from_file_row_deltas(proto.file_deltas)?,
            pinned_file_ids: validate_file_ids(proto.pinned_file_ids)?,
        })
    }
}

impl ProtoValue for PreparedRebaseDelta {
    type Proto = pb::PreparedRebaseDelta;

    fn to_proto(&self) -> Self::Proto {
        pb::PreparedRebaseDelta {
            result: Some(self.result.to_proto()),
            applied_through: self.applied_through,
            expected_rebase_seq: self.expected_rebase_seq,
            removed_vectors: self.removed_vectors.clone(),
            chunk_count: self.chunk_count,
            file_deltas: to_file_row_deltas(&self.file_deltas),
            pinned_file_ids: self.pinned_file_ids.clone(),
            removed_file_ids: self.removed_file_ids.clone(),
        }
    }

    fn from_proto(proto: Self::Proto) -> Result<Self, &'static str> {
        Ok(Self {
            result: RebaseResult::from_proto(proto.result.ok_or("missing rebase result")?)?,
            applied_through: proto.applied_through,
            expected_rebase_seq: proto.expected_rebase_seq,
            removed_vectors: proto.removed_vectors,
            chunk_count: proto.chunk_count,
            file_deltas: from_file_row_deltas(proto.file_deltas)?,
            pinned_file_ids: validate_file_ids(proto.pinned_file_ids)?,
            removed_file_ids: validate_file_ids(proto.removed_file_ids)?,
        })
    }
}

impl ProtoValue for PreparedDeltaChunk {
    type Proto = pb::PreparedDeltaChunk;

    fn to_proto(&self) -> Self::Proto {
        pb::PreparedDeltaChunk {
            rows: to_row_entries(&self.rows),
            vectors: self.vectors.iter().map(ProtoValue::to_proto).collect(),
        }
    }

    fn from_proto(proto: Self::Proto) -> Result<Self, &'static str> {
        Ok(Self {
            rows: from_row_entries(proto.rows)?,
            vectors: proto
                .vectors
                .into_iter()
                .map(ProtoValue::from_proto)
                .collect::<Result<_, _>>()?,
        })
    }
}

fn to_identifier_fields(fields: &[(i32, String)]) -> Vec<pb::IdentifierField> {
    fields
        .iter()
        .map(|(id, field_type)| pb::IdentifierField {
            id: *id,
            field_type: field_type.clone(),
        })
        .collect()
}

fn from_identifier_fields(fields: Vec<pb::IdentifierField>) -> Vec<(i32, String)> {
    fields
        .into_iter()
        .map(|field| (field.id, field.field_type))
        .collect()
}

fn to_row_entries(rows: &[(Vec<u8>, StoredRowLocation)]) -> Vec<pb::RowEntry> {
    rows.iter()
        .map(|(key, location)| pb::RowEntry {
            key: key.clone(),
            location: Some(location.to_proto()),
        })
        .collect()
}

fn from_row_entries(
    rows: Vec<pb::RowEntry>,
) -> Result<Vec<(Vec<u8>, StoredRowLocation)>, &'static str> {
    rows.into_iter()
        .map(|entry| {
            let location =
                StoredRowLocation::from_proto(entry.location.ok_or("missing row location")?)?;
            Ok((entry.key, location))
        })
        .collect()
}

fn to_file_row_deltas(deltas: &[FileRowDelta]) -> Vec<pb::FileRowDelta> {
    deltas
        .iter()
        .map(|delta| pb::FileRowDelta {
            file_id: delta.file_id,
            delta: delta.delta,
        })
        .collect()
}

fn from_file_row_deltas(deltas: Vec<pb::FileRowDelta>) -> Result<Vec<FileRowDelta>, &'static str> {
    deltas
        .into_iter()
        .map(|delta| {
            if delta.file_id == 0 {
                return Err("invalid file row delta ID");
            }

            Ok(FileRowDelta {
                file_id: delta.file_id,
                delta: delta.delta,
            })
        })
        .collect()
}

fn validate_file_ids(file_ids: Vec<u64>) -> Result<Vec<u64>, &'static str> {
    if file_ids.contains(&0) {
        return Err("invalid file ID");
    }

    Ok(file_ids)
}
