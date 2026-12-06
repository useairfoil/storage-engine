//! Table index values use protobuf (`prost`) persistence schemas for backward-compatible evolution.

use bytes::Bytes;
pub(super) use se_metadata::wire::{FormatVersionValue, ProtoValue};
use se_metadata::{
    DeletionVectorMetadata, MaterializationResult, RebaseResult,
    wire::{decode_proto, encode_proto},
};
#[cfg(feature = "test-util")]
use serde::Serialize;

use super::{PreparedDelta, PreparedDeltaChunk, PreparedRebaseDelta, RowLocation, VectorState, pb};
use crate::Result;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "test-util", derive(Serialize))]
pub(super) struct EpochValue {
    pub epoch: u64,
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

impl ProtoValue for RowLocation {
    type Proto = pb::RowLocation;

    fn to_proto(&self) -> Self::Proto {
        pb::RowLocation {
            file: self.file.clone(),
            row: self.row,
        }
    }

    fn from_proto(proto: Self::Proto) -> Result<Self, &'static str> {
        if proto.file.is_empty() {
            return Err("missing row location file");
        }

        Ok(Self {
            file: proto.file,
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
        }
    }

    fn from_proto(proto: Self::Proto) -> Result<Self, &'static str> {
        Ok(Self {
            result: MaterializationResult::from_proto(
                proto.result.ok_or("missing materialization result")?,
            )?,
            identifiers: from_identifier_fields(proto.identifiers),
            chunk_count: proto.chunk_count,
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
        }
    }

    fn from_proto(proto: Self::Proto) -> Result<Self, &'static str> {
        Ok(Self {
            result: RebaseResult::from_proto(proto.result.ok_or("missing rebase result")?)?,
            applied_through: proto.applied_through,
            expected_rebase_seq: proto.expected_rebase_seq,
            removed_vectors: proto.removed_vectors,
            chunk_count: proto.chunk_count,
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

fn to_row_entries(rows: &[(Vec<u8>, RowLocation)]) -> Vec<pb::RowEntry> {
    rows.iter()
        .map(|(key, location)| pb::RowEntry {
            key: key.clone(),
            location: Some(location.to_proto()),
        })
        .collect()
}

fn from_row_entries(rows: Vec<pb::RowEntry>) -> Result<Vec<(Vec<u8>, RowLocation)>, &'static str> {
    rows.into_iter()
        .map(|entry| {
            let location = RowLocation::from_proto(entry.location.ok_or("missing row location")?)?;
            Ok((entry.key, location))
        })
        .collect()
}
