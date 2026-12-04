//! Table index values use protobuf (`prost`) persistence schemas for backward-compatible evolution.

use bytes::Bytes;
use iceberg::spec::DataFileFormat;
use prost::Message;
use se_metadata::{
    DataFileMetadata, DeletionVectorMetadata, DeletionVectorReplacement, MaterializationResult,
    RebaseResult, WalRange,
};
#[cfg(feature = "test-util")]
use serde::Serialize;
use uuid::Uuid;

use super::{PreparedDelta, PreparedRebaseDelta, RowLocation, VectorState, pb};
use crate::{Error, Result};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "test-util", derive(Serialize))]
pub(super) struct FormatVersionValue {
    pub version: u32,
}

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

pub(super) trait Value: Sized {
    fn encode_bytes(&self) -> Result<Bytes>;
    fn decode_bytes(bytes: &[u8]) -> Result<Self>;
}

trait ProtoValue: Sized {
    type Proto: Message + Default;

    fn to_proto(&self) -> Result<Self::Proto>;
    fn from_proto(proto: Self::Proto) -> Result<Self>;
}

/// Encodes a table index value in its protobuf persistence format.
pub(super) fn encode<T: Value>(value: &T) -> Result<Bytes> {
    value.encode_bytes()
}

/// Decodes a table index value from its protobuf persistence format.
pub(super) fn decode<T: Value>(bytes: &[u8]) -> Result<T> {
    T::decode_bytes(bytes)
}

impl<T: ProtoValue> Value for T {
    fn encode_bytes(&self) -> Result<Bytes> {
        Ok(Bytes::from(self.to_proto()?.encode_to_vec()))
    }

    fn decode_bytes(bytes: &[u8]) -> Result<Self> {
        let proto = T::Proto::decode(bytes)?;
        T::from_proto(proto)
    }
}

impl ProtoValue for FormatVersionValue {
    type Proto = pb::FormatVersion;

    fn to_proto(&self) -> Result<Self::Proto> {
        Ok(pb::FormatVersion {
            version: Some(self.version),
        })
    }

    fn from_proto(proto: Self::Proto) -> Result<Self> {
        Ok(Self {
            version: proto
                .version
                .ok_or(Error::InvalidEncoding("missing format version"))?,
        })
    }
}

impl ProtoValue for EpochValue {
    type Proto = pb::Epoch;

    fn to_proto(&self) -> Result<Self::Proto> {
        Ok(pb::Epoch {
            epoch: Some(self.epoch),
        })
    }

    fn from_proto(proto: Self::Proto) -> Result<Self> {
        Ok(Self {
            epoch: proto
                .epoch
                .ok_or(Error::InvalidEncoding("missing writer epoch"))?,
        })
    }
}

impl ProtoValue for IndexStateValue {
    type Proto = pb::IndexState;

    fn to_proto(&self) -> Result<Self::Proto> {
        Ok(pb::IndexState {
            applied_through: self.applied_through,
            rebase_seq: self.rebase_seq,
            identifiers: self
                .identifiers
                .as_ref()
                .map(|fields| pb::IdentifierSchema {
                    fields: to_identifier_fields(fields),
                }),
        })
    }

    fn from_proto(proto: Self::Proto) -> Result<Self> {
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

    fn to_proto(&self) -> Result<Self::Proto> {
        Ok(pb::RowLocation {
            file: self.file.clone(),
            row: self.row,
        })
    }

    fn from_proto(proto: Self::Proto) -> Result<Self> {
        if proto.file.is_empty() {
            return Err(Error::InvalidEncoding("missing row location file"));
        }

        Ok(Self {
            file: proto.file,
            row: proto.row,
        })
    }
}

impl ProtoValue for DeletionVectorMetadata {
    type Proto = pb::DeletionVectorMetadata;

    fn to_proto(&self) -> Result<Self::Proto> {
        Ok(pb::DeletionVectorMetadata {
            puffin_path: self.puffin_path.clone(),
            target_file: self.target_file.clone(),
            cardinality: self.cardinality,
            file_size: self.file_size,
            offset: self.offset,
            length: self.length,
        })
    }

    fn from_proto(proto: Self::Proto) -> Result<Self> {
        Ok(Self {
            puffin_path: proto.puffin_path,
            target_file: proto.target_file,
            cardinality: proto.cardinality,
            file_size: proto.file_size,
            offset: proto.offset,
            length: proto.length,
        })
    }
}

impl ProtoValue for VectorState {
    type Proto = pb::VectorState;

    fn to_proto(&self) -> Result<Self::Proto> {
        Ok(pb::VectorState {
            metadata: Some(self.metadata.to_proto()?),
            bitmap: self.bitmap.clone(),
        })
    }

    fn from_proto(proto: Self::Proto) -> Result<Self> {
        Ok(Self {
            metadata: DeletionVectorMetadata::from_proto(
                proto
                    .metadata
                    .ok_or(Error::InvalidEncoding("missing deletion vector metadata"))?,
            )?,
            bitmap: proto.bitmap,
        })
    }
}

impl ProtoValue for WalRange {
    type Proto = pb::WalRange;

    fn to_proto(&self) -> Result<Self::Proto> {
        Ok(pb::WalRange {
            start: self.start,
            end: self.end,
        })
    }

    fn from_proto(proto: Self::Proto) -> Result<Self> {
        Ok(Self {
            start: proto.start,
            end: proto.end,
        })
    }
}

impl ProtoValue for DataFileMetadata {
    type Proto = pb::DataFileMetadata;

    fn to_proto(&self) -> Result<Self::Proto> {
        let partition = self
            .partition
            .iter()
            .map(|(&field_id, value)| {
                (
                    field_id,
                    pb::PartitionValue {
                        value: value.clone(),
                    },
                )
            })
            .collect();

        Ok(pb::DataFileMetadata {
            path: self.path.clone(),
            format: to_data_file_format(self.format) as i32,
            size: self.size,
            num_rows: self.num_rows,
            partition_spec_id: self.partition_spec_id,
            partition,
            sort_order_id: self.sort_order_id,
            column_sizes: self.column_sizes.clone(),
            value_counts: self.value_counts.clone(),
            null_value_counts: self.null_value_counts.clone(),
            nan_value_counts: self.nan_value_counts.clone(),
            lower_bounds: self.lower_bounds.clone(),
            upper_bounds: self.upper_bounds.clone(),
        })
    }

    fn from_proto(proto: Self::Proto) -> Result<Self> {
        let partition = proto
            .partition
            .into_iter()
            .map(|(field_id, value)| (field_id, value.value))
            .collect();

        Ok(Self {
            path: proto.path,
            format: from_data_file_format(proto.format)?,
            size: proto.size,
            num_rows: proto.num_rows,
            partition_spec_id: proto.partition_spec_id,
            partition,
            sort_order_id: proto.sort_order_id,
            column_sizes: proto.column_sizes,
            value_counts: proto.value_counts,
            null_value_counts: proto.null_value_counts,
            nan_value_counts: proto.nan_value_counts,
            lower_bounds: proto.lower_bounds,
            upper_bounds: proto.upper_bounds,
        })
    }
}

impl ProtoValue for DeletionVectorReplacement {
    type Proto = pb::DeletionVectorReplacement;

    fn to_proto(&self) -> Result<Self::Proto> {
        Ok(pb::DeletionVectorReplacement {
            previous: self
                .previous
                .as_ref()
                .map(ProtoValue::to_proto)
                .transpose()?,
            current: Some(self.current.to_proto()?),
        })
    }

    fn from_proto(proto: Self::Proto) -> Result<Self> {
        Ok(Self {
            previous: proto.previous.map(ProtoValue::from_proto).transpose()?,
            current: DeletionVectorMetadata::from_proto(
                proto
                    .current
                    .ok_or(Error::InvalidEncoding("missing deletion vector"))?,
            )?,
        })
    }
}

impl ProtoValue for MaterializationResult {
    type Proto = pb::MaterializationResult;

    fn to_proto(&self) -> Result<Self::Proto> {
        Ok(pb::MaterializationResult {
            range: Some(self.range.to_proto()?),
            schema_id: self.schema_id,
            index_delta: self.index_delta.map(|id| id.as_bytes().to_vec()),
            data_files: self
                .data_files
                .iter()
                .map(ProtoValue::to_proto)
                .collect::<Result<_>>()?,
            deletion_vectors: self
                .deletion_vectors
                .iter()
                .map(ProtoValue::to_proto)
                .collect::<Result<_>>()?,
        })
    }

    fn from_proto(proto: Self::Proto) -> Result<Self> {
        Ok(Self {
            range: WalRange::from_proto(
                proto
                    .range
                    .ok_or(Error::InvalidEncoding("missing WAL range"))?,
            )?,
            schema_id: proto.schema_id,
            index_delta: proto.index_delta.as_deref().map(decode_uuid).transpose()?,
            data_files: proto
                .data_files
                .into_iter()
                .map(ProtoValue::from_proto)
                .collect::<Result<_>>()?,
            deletion_vectors: proto
                .deletion_vectors
                .into_iter()
                .map(ProtoValue::from_proto)
                .collect::<Result<_>>()?,
        })
    }
}

impl ProtoValue for RebaseResult {
    type Proto = pb::RebaseResult;

    fn to_proto(&self) -> Result<Self::Proto> {
        Ok(pb::RebaseResult {
            rebase_id: self.rebase_id.as_bytes().to_vec(),
            index_delta: self.index_delta.as_bytes().to_vec(),
            deletion_vectors: self
                .deletion_vectors
                .iter()
                .map(ProtoValue::to_proto)
                .collect::<Result<_>>()?,
        })
    }

    fn from_proto(proto: Self::Proto) -> Result<Self> {
        Ok(Self {
            rebase_id: decode_uuid(&proto.rebase_id)?,
            index_delta: decode_uuid(&proto.index_delta)?,
            deletion_vectors: proto
                .deletion_vectors
                .into_iter()
                .map(ProtoValue::from_proto)
                .collect::<Result<_>>()?,
        })
    }
}

impl ProtoValue for PreparedDelta {
    type Proto = pb::PreparedDelta;

    fn to_proto(&self) -> Result<Self::Proto> {
        Ok(pb::PreparedDelta {
            result: Some(self.result.to_proto()?),
            identifiers: to_identifier_fields(&self.identifiers),
            rows: to_row_entries(&self.rows)?,
            vectors: self
                .vectors
                .iter()
                .map(ProtoValue::to_proto)
                .collect::<Result<_>>()?,
        })
    }

    fn from_proto(proto: Self::Proto) -> Result<Self> {
        Ok(Self {
            result: MaterializationResult::from_proto(
                proto
                    .result
                    .ok_or(Error::InvalidEncoding("missing materialization result"))?,
            )?,
            identifiers: from_identifier_fields(proto.identifiers),
            rows: from_row_entries(proto.rows)?,
            vectors: proto
                .vectors
                .into_iter()
                .map(ProtoValue::from_proto)
                .collect::<Result<_>>()?,
        })
    }
}

impl ProtoValue for PreparedRebaseDelta {
    type Proto = pb::PreparedRebaseDelta;

    fn to_proto(&self) -> Result<Self::Proto> {
        Ok(pb::PreparedRebaseDelta {
            result: Some(self.result.to_proto()?),
            applied_through: self.applied_through,
            expected_rebase_seq: self.expected_rebase_seq,
            rows: to_row_entries(&self.rows)?,
            removed_vectors: self.removed_vectors.clone(),
            vectors: self
                .vectors
                .iter()
                .map(ProtoValue::to_proto)
                .collect::<Result<_>>()?,
        })
    }

    fn from_proto(proto: Self::Proto) -> Result<Self> {
        Ok(Self {
            result: RebaseResult::from_proto(
                proto
                    .result
                    .ok_or(Error::InvalidEncoding("missing rebase result"))?,
            )?,
            applied_through: proto.applied_through,
            expected_rebase_seq: proto.expected_rebase_seq,
            rows: from_row_entries(proto.rows)?,
            removed_vectors: proto.removed_vectors,
            vectors: proto
                .vectors
                .into_iter()
                .map(ProtoValue::from_proto)
                .collect::<Result<_>>()?,
        })
    }
}

fn decode_uuid(bytes: &[u8]) -> Result<Uuid> {
    let raw: [u8; 16] = bytes
        .try_into()
        .map_err(|_| Error::InvalidEncoding("invalid uuid"))?;
    Ok(Uuid::from_bytes(raw))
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

fn to_row_entries(rows: &[(Vec<u8>, RowLocation)]) -> Result<Vec<pb::RowEntry>> {
    rows.iter()
        .map(|(key, location)| {
            Ok(pb::RowEntry {
                key: key.clone(),
                location: Some(location.to_proto()?),
            })
        })
        .collect()
}

fn from_row_entries(rows: Vec<pb::RowEntry>) -> Result<Vec<(Vec<u8>, RowLocation)>> {
    rows.into_iter()
        .map(|entry| {
            let location = RowLocation::from_proto(
                entry
                    .location
                    .ok_or(Error::InvalidEncoding("missing row location"))?,
            )?;
            Ok((entry.key, location))
        })
        .collect()
}

fn to_data_file_format(value: DataFileFormat) -> pb::DataFileFormat {
    match value {
        DataFileFormat::Avro => pb::DataFileFormat::Avro,
        DataFileFormat::Orc => pb::DataFileFormat::Orc,
        DataFileFormat::Parquet => pb::DataFileFormat::Parquet,
        DataFileFormat::Puffin => pb::DataFileFormat::Puffin,
    }
}

fn from_data_file_format(value: i32) -> Result<DataFileFormat> {
    match pb::DataFileFormat::try_from(value) {
        Ok(pb::DataFileFormat::Avro) => Ok(DataFileFormat::Avro),
        Ok(pb::DataFileFormat::Orc) => Ok(DataFileFormat::Orc),
        Ok(pb::DataFileFormat::Parquet) => Ok(DataFileFormat::Parquet),
        Ok(pb::DataFileFormat::Puffin) => Ok(DataFileFormat::Puffin),
        Ok(pb::DataFileFormat::Unspecified) | Err(_) => {
            Err(Error::InvalidEncoding("invalid data file format"))
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;

    #[test]
    fn state_preserves_explicit_identifiers_and_defaults_omitted_fields() -> Result<()> {
        let empty: IndexStateValue = decode(&[])?;
        assert_eq!(empty, IndexStateValue::default());

        let populated = IndexStateValue {
            applied_through: 42,
            rebase_seq: 3,
            identifiers: Some(vec![(1, "long".into()), (-2, "string".into())]),
        };
        assert_eq!(decode::<IndexStateValue>(&encode(&populated)?)?, populated);

        let zero_epoch = EpochValue { epoch: 0 };
        assert_eq!(decode::<EpochValue>(&encode(&zero_epoch)?)?, zero_epoch);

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
        assert_eq!(decode::<VectorState>(&encode(&vector)?)?, vector);

        let location = RowLocation {
            file: "data/part-0001.parquet".into(),
            row: 7,
        };
        assert_eq!(decode::<RowLocation>(&encode(&location)?)?, location);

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
            rows: vec![(vec![0x00, 0x01], location.clone())],
            vectors: vec![vector.clone()],
        };
        assert_eq!(decode::<PreparedDelta>(&encode(&prepared)?)?, prepared);

        let rebase = PreparedRebaseDelta {
            result: RebaseResult {
                rebase_id: Uuid::from_u128(10),
                index_delta: Uuid::from_u128(11),
                deletion_vectors: vec![DeletionVectorReplacement {
                    previous: None,
                    current: vector.metadata.clone(),
                }],
            },
            applied_through: 25,
            expected_rebase_seq: 1,
            rows: vec![(vec![0x00, 0x02], location)],
            removed_vectors: vec!["data/old.parquet".into()],
            vectors: vec![vector],
        };
        assert_eq!(decode::<PreparedRebaseDelta>(&encode(&rebase)?)?, rebase);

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
                    result: Some(pb::MaterializationResult {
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
                    result: Some(pb::MaterializationResult {
                        range: Some(pb::WalRange { start: 0, end: 1 }),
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
                    result: Some(pb::MaterializationResult {
                        range: Some(pb::WalRange { start: 0, end: 1 }),
                        data_files: vec![pb::DataFileMetadata {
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
                    result: Some(pb::MaterializationResult {
                        range: Some(pb::WalRange { start: 0, end: 1 }),
                        deletion_vectors: vec![pb::DeletionVectorReplacement {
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
            decode::<PreparedDelta>(
                &pb::PreparedDelta {
                    result: Some(pb::MaterializationResult {
                        range: Some(pb::WalRange { start: 0, end: 1 }),
                        ..Default::default()
                    }),
                    rows: vec![pb::RowEntry {
                        key: vec![0x01],
                        location: None,
                    }],
                    ..Default::default()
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
                    result: Some(pb::RebaseResult {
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
                    result: Some(pb::RebaseResult {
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
