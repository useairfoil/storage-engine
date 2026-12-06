//! Shared protobuf wire persistence primitives and converters used across storage crates.

pub mod pb;

use bytes::Bytes;
use iceberg::spec::DataFileFormat;
use prost::Message;
use serde::Serialize;
use ulid::Ulid;
use uuid::Uuid;

use crate::{
    DataFileMetadata, DeletionVectorMetadata, DeletionVectorReplacement, MaterializationResult,
    RebaseResult, WalRange,
};

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("invalid wire encoding: {0}")]
    InvalidEncoding(&'static str),

    #[error("protobuf decoding error: {0}")]
    ProtobufDecode(#[from] prost::DecodeError),
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct FormatVersionValue {
    pub version: u32,
}

pub trait ProtoValue: Sized {
    type Proto: Message + Default;

    /// Converts this value into its protobuf persistence message.
    fn to_proto(&self) -> Self::Proto;

    /// Validates and converts a decoded protobuf persistence message into this value.
    fn from_proto(proto: Self::Proto) -> Result<Self, &'static str>;
}

/// Encodes a protobuf-backed persistence value into bytes.
pub fn encode_proto<T: ProtoValue>(value: &T) -> Bytes {
    Bytes::from(value.to_proto().encode_to_vec())
}

/// Decodes a protobuf-backed persistence value from bytes.
pub fn decode_proto<T: ProtoValue>(bytes: &[u8]) -> Result<T> {
    let proto = T::Proto::decode(bytes)?;
    T::from_proto(proto).map_err(Error::InvalidEncoding)
}

/// Decodes a 16-byte big-endian UUID slice.
pub fn decode_uuid(bytes: &[u8]) -> Result<Uuid, &'static str> {
    let raw: [u8; 16] = bytes.try_into().map_err(|_| "invalid uuid")?;
    Ok(Uuid::from_bytes(raw))
}

/// Decodes a 16-byte big-endian ULID slice.
pub fn decode_ulid(bytes: &[u8]) -> Result<Ulid, &'static str> {
    let raw: [u8; 16] = bytes.try_into().map_err(|_| "invalid ulid")?;
    Ok(Ulid::from_bytes(raw))
}

impl ProtoValue for FormatVersionValue {
    type Proto = pb::FormatVersion;

    fn to_proto(&self) -> Self::Proto {
        pb::FormatVersion {
            version: Some(self.version),
        }
    }

    fn from_proto(proto: Self::Proto) -> Result<Self, &'static str> {
        Ok(Self {
            version: proto.version.ok_or("missing format version")?,
        })
    }
}

impl ProtoValue for WalRange {
    type Proto = pb::WalRange;

    fn to_proto(&self) -> Self::Proto {
        pb::WalRange {
            start: self.start,
            end: self.end,
        }
    }

    fn from_proto(proto: Self::Proto) -> Result<Self, &'static str> {
        Ok(Self {
            start: proto.start,
            end: proto.end,
        })
    }
}

impl ProtoValue for DataFileMetadata {
    type Proto = pb::DataFileMetadata;

    fn to_proto(&self) -> Self::Proto {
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

        pb::DataFileMetadata {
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
        }
    }

    fn from_proto(proto: Self::Proto) -> Result<Self, &'static str> {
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

impl ProtoValue for DeletionVectorMetadata {
    type Proto = pb::DeletionVectorMetadata;

    fn to_proto(&self) -> Self::Proto {
        pb::DeletionVectorMetadata {
            puffin_path: self.puffin_path.clone(),
            target_file: self.target_file.clone(),
            cardinality: self.cardinality,
            file_size: self.file_size,
            offset: self.offset,
            length: self.length,
        }
    }

    fn from_proto(proto: Self::Proto) -> Result<Self, &'static str> {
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

impl ProtoValue for DeletionVectorReplacement {
    type Proto = pb::DeletionVectorReplacement;

    fn to_proto(&self) -> Self::Proto {
        pb::DeletionVectorReplacement {
            previous: self.previous.as_ref().map(ProtoValue::to_proto),
            current: Some(self.current.to_proto()),
        }
    }

    fn from_proto(proto: Self::Proto) -> Result<Self, &'static str> {
        Ok(Self {
            previous: proto.previous.map(ProtoValue::from_proto).transpose()?,
            current: DeletionVectorMetadata::from_proto(
                proto.current.ok_or("missing deletion vector")?,
            )?,
        })
    }
}

impl ProtoValue for MaterializationResult {
    type Proto = pb::MaterializationResult;

    fn to_proto(&self) -> Self::Proto {
        pb::MaterializationResult {
            range: Some(self.range.to_proto()),
            schema_id: self.schema_id,
            index_delta: self.index_delta.map(|id| id.as_bytes().to_vec()),
            data_files: self.data_files.iter().map(ProtoValue::to_proto).collect(),
            deletion_vectors: self
                .deletion_vectors
                .iter()
                .map(ProtoValue::to_proto)
                .collect(),
        }
    }

    fn from_proto(proto: Self::Proto) -> Result<Self, &'static str> {
        Ok(Self {
            range: WalRange::from_proto(proto.range.ok_or("missing WAL range")?)?,
            schema_id: proto.schema_id,
            index_delta: proto.index_delta.as_deref().map(decode_uuid).transpose()?,
            data_files: proto
                .data_files
                .into_iter()
                .map(ProtoValue::from_proto)
                .collect::<Result<_, _>>()?,
            deletion_vectors: proto
                .deletion_vectors
                .into_iter()
                .map(ProtoValue::from_proto)
                .collect::<Result<_, _>>()?,
        })
    }
}

impl ProtoValue for RebaseResult {
    type Proto = pb::RebaseResult;

    fn to_proto(&self) -> Self::Proto {
        pb::RebaseResult {
            rebase_id: self.rebase_id.as_bytes().to_vec(),
            index_delta: self.index_delta.as_bytes().to_vec(),
            deletion_vectors: self
                .deletion_vectors
                .iter()
                .map(ProtoValue::to_proto)
                .collect(),
        }
    }

    fn from_proto(proto: Self::Proto) -> Result<Self, &'static str> {
        Ok(Self {
            rebase_id: decode_uuid(&proto.rebase_id)?,
            index_delta: decode_uuid(&proto.index_delta)?,
            deletion_vectors: proto
                .deletion_vectors
                .into_iter()
                .map(ProtoValue::from_proto)
                .collect::<Result<_, _>>()?,
        })
    }
}

fn to_data_file_format(value: DataFileFormat) -> pb::DataFileFormat {
    match value {
        DataFileFormat::Avro => pb::DataFileFormat::Avro,
        DataFileFormat::Orc => pb::DataFileFormat::Orc,
        DataFileFormat::Parquet => pb::DataFileFormat::Parquet,
        DataFileFormat::Puffin => pb::DataFileFormat::Puffin,
    }
}

fn from_data_file_format(value: i32) -> Result<DataFileFormat, &'static str> {
    match pb::DataFileFormat::try_from(value) {
        Ok(pb::DataFileFormat::Avro) => Ok(DataFileFormat::Avro),
        Ok(pb::DataFileFormat::Orc) => Ok(DataFileFormat::Orc),
        Ok(pb::DataFileFormat::Parquet) => Ok(DataFileFormat::Parquet),
        Ok(pb::DataFileFormat::Puffin) => Ok(DataFileFormat::Puffin),
        Ok(pb::DataFileFormat::Unspecified) | Err(_) => Err("invalid data file format"),
    }
}
