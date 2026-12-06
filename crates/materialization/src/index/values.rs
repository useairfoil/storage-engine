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

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use iceberg::spec::DataFileFormat;
    use prost::Message;
    use se_metadata::{DataFileMetadata, DeletionVectorReplacement, WalRange, wire::pb as wire_pb};
    use uuid::Uuid;

    use super::*;
    use crate::Error;

    #[test]
    fn state_preserves_explicit_identifiers_and_defaults_omitted_fields() -> Result<()> {
        let empty: IndexStateValue = decode(&[])?;
        assert_eq!(empty, IndexStateValue::default());

        let populated = IndexStateValue {
            applied_through: 42,
            rebase_seq: 3,
            identifiers: Some(vec![(1, "long".into()), (-2, "string".into())]),
        };
        assert_eq!(decode::<IndexStateValue>(&encode(&populated))?, populated);

        let zero_epoch = EpochValue { epoch: 0 };
        assert_eq!(decode::<EpochValue>(&encode(&zero_epoch))?, zero_epoch);

        Ok(())
    }

    #[test]
    fn deltas_and_rows_roundtrip_across_all_file_formats() -> Result<()> {
        let dv = DeletionVectorMetadata {
            puffin_path: "dv/0001.puffin".into(),
            target_file: "data/part-0001.parquet".into(),
            cardinality: 2,
            file_size: 128,
            offset: 16,
            length: 48,
        };
        let vector = VectorState {
            metadata: dv.clone(),
            bitmap: vec![0x3a, 0x30, 0x00, 0x01],
        };
        assert_eq!(decode::<VectorState>(&encode(&vector))?, vector);

        let location = RowLocation {
            file: "data/part-0001.parquet".into(),
            row: 7,
        };
        assert_eq!(decode::<RowLocation>(&encode(&location))?, location);

        let data_files = [
            DataFileFormat::Avro,
            DataFileFormat::Orc,
            DataFileFormat::Parquet,
            DataFileFormat::Puffin,
        ]
        .into_iter()
        .map(|format| DataFileMetadata {
            path: format!("data/part.{format:?}"),
            format,
            size: 1024,
            num_rows: 10,
            partition_spec_id: 0,
            partition: BTreeMap::from([(-1, None), (1, Some(vec![0x01, 0x02])), (2, Some(vec![]))]),
            sort_order_id: Some(-2),
            column_sizes: BTreeMap::from([(1, 512)]),
            value_counts: BTreeMap::from([(1, 10)]),
            null_value_counts: BTreeMap::from([(1, 1)]),
            nan_value_counts: BTreeMap::from([(1, 0)]),
            lower_bounds: BTreeMap::from([(1, vec![0x00])]),
            upper_bounds: BTreeMap::from([(1, vec![0xff])]),
        })
        .collect();

        let prepared = PreparedDelta {
            result: MaterializationResult {
                range: WalRange { start: 10, end: 25 },
                schema_id: -7,
                index_delta: Some(Uuid::from_u128(9)),
                data_files,
                deletion_vectors: vec![DeletionVectorReplacement {
                    previous: Some(dv.clone()),
                    current: dv,
                }],
            },
            identifiers: vec![(1, "long".into())],
            chunk_count: 3,
        };
        assert_eq!(decode::<PreparedDelta>(&encode(&prepared))?, prepared);

        let chunk = PreparedDeltaChunk {
            rows: vec![(vec![0x00, 0x01], location)],
            vectors: vec![vector.clone()],
        };
        assert_eq!(decode::<PreparedDeltaChunk>(&encode(&chunk))?, chunk);

        let rebase = PreparedRebaseDelta {
            result: RebaseResult {
                rebase_id: Uuid::from_u128(10),
                index_delta: Uuid::from_u128(11),
                deletion_vectors: vec![DeletionVectorReplacement {
                    previous: None,
                    current: vector.metadata,
                }],
            },
            applied_through: 25,
            expected_rebase_seq: 1,
            removed_vectors: vec!["data/old.parquet".into()],
            chunk_count: 2,
        };
        assert_eq!(decode::<PreparedRebaseDelta>(&encode(&rebase))?, rebase);

        Ok(())
    }

    #[test]
    fn malformed_values_are_rejected() {
        assert!(matches!(
            decode::<FormatVersionValue>(&[]),
            Err(Error::InvalidEncoding("missing format version"))
        ));

        assert!(matches!(
            decode::<EpochValue>(&[]),
            Err(Error::InvalidEncoding("missing writer epoch"))
        ));

        assert!(matches!(
            decode::<RowLocation>(&[]),
            Err(Error::InvalidEncoding("missing row location file"))
        ));

        assert!(matches!(
            decode::<VectorState>(&[]),
            Err(Error::InvalidEncoding("missing deletion vector metadata"))
        ));

        assert!(matches!(
            decode::<PreparedDelta>(&[]),
            Err(Error::InvalidEncoding("missing materialization result"))
        ));

        assert!(matches!(
            decode::<PreparedDelta>(
                &pb::PreparedDelta {
                    result: Some(wire_pb::MaterializationResult {
                        range: None,
                        ..Default::default()
                    }),
                    ..Default::default()
                }
                .encode_to_vec()
            ),
            Err(Error::InvalidEncoding("missing WAL range"))
        ));

        assert!(matches!(
            decode::<PreparedDelta>(
                &pb::PreparedDelta {
                    result: Some(wire_pb::MaterializationResult {
                        range: Some(wire_pb::WalRange { start: 0, end: 1 }),
                        index_delta: Some(vec![1, 2, 3]),
                        ..Default::default()
                    }),
                    ..Default::default()
                }
                .encode_to_vec()
            ),
            Err(Error::InvalidEncoding("invalid uuid"))
        ));

        assert!(matches!(
            decode::<PreparedDelta>(
                &pb::PreparedDelta {
                    result: Some(wire_pb::MaterializationResult {
                        range: Some(wire_pb::WalRange { start: 0, end: 1 }),
                        data_files: vec![wire_pb::DataFileMetadata {
                            format: 0,
                            ..Default::default()
                        }],
                        ..Default::default()
                    }),
                    ..Default::default()
                }
                .encode_to_vec()
            ),
            Err(Error::InvalidEncoding("invalid data file format"))
        ));

        assert!(matches!(
            decode::<PreparedDelta>(
                &pb::PreparedDelta {
                    result: Some(wire_pb::MaterializationResult {
                        range: Some(wire_pb::WalRange { start: 0, end: 1 }),
                        deletion_vectors: vec![wire_pb::DeletionVectorReplacement {
                            previous: None,
                            current: None,
                        }],
                        ..Default::default()
                    }),
                    ..Default::default()
                }
                .encode_to_vec()
            ),
            Err(Error::InvalidEncoding("missing deletion vector"))
        ));

        assert!(matches!(
            decode::<PreparedDeltaChunk>(
                &pb::PreparedDeltaChunk {
                    rows: vec![pb::RowEntry {
                        key: vec![0x01],
                        location: None,
                    }],
                    vectors: Vec::new(),
                }
                .encode_to_vec()
            ),
            Err(Error::InvalidEncoding("missing row location"))
        ));

        assert!(matches!(
            decode::<PreparedRebaseDelta>(&[]),
            Err(Error::InvalidEncoding("missing rebase result"))
        ));

        assert!(matches!(
            decode::<PreparedRebaseDelta>(
                &pb::PreparedRebaseDelta {
                    result: Some(wire_pb::RebaseResult {
                        rebase_id: vec![1, 2, 3],
                        index_delta: Uuid::from_u128(1).as_bytes().to_vec(),
                        deletion_vectors: Vec::new(),
                    }),
                    ..Default::default()
                }
                .encode_to_vec()
            ),
            Err(Error::InvalidEncoding("invalid uuid"))
        ));

        assert!(matches!(
            decode::<PreparedRebaseDelta>(
                &pb::PreparedRebaseDelta {
                    result: Some(wire_pb::RebaseResult {
                        rebase_id: Uuid::from_u128(1).as_bytes().to_vec(),
                        index_delta: vec![1, 2, 3],
                        deletion_vectors: Vec::new(),
                    }),
                    ..Default::default()
                }
                .encode_to_vec()
            ),
            Err(Error::InvalidEncoding("invalid uuid"))
        ));

        assert!(matches!(
            decode::<IndexStateValue>(&[0xff, 0xff]),
            Err(Error::ProtobufDecode(_))
        ));
    }
}
