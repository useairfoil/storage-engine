//! Materialization of assigned WAL ranges without publication or WAL acknowledgment.

pub mod append;
mod iceberg;
mod index;
mod read;
pub mod rebase;
mod sort;
pub mod upsert;
mod write;

pub use index::TableIndex;
#[cfg(feature = "test-util")]
pub use index::testing;

pub const INDEX_FORMAT_VERSION: u32 = 1;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("iceberg error: {0}")]
    Iceberg(#[from] ::iceberg::Error),

    #[error("datafusion error: {0}")]
    DataFusion(#[from] datafusion::error::DataFusionError),

    #[error("arrow error: {0}")]
    Arrow(#[from] datafusion::arrow::error::ArrowError),

    #[error("parquet error: {0}")]
    Parquet(#[from] parquet::errors::ParquetError),

    #[error("wal error: {0}")]
    Wal(#[from] se_wal::Error),

    #[error("task heartbeat failed: {0}")]
    Heartbeat(se_metadata_client::Error),

    #[error("table schema missing: {0}")]
    SchemaMissing(i32),

    #[error("invalid or unavailable WAL range")]
    InvalidWalRange,

    #[error("WAL batch {0} does not match the assigned schema")]
    BatchSchemaMismatch(u64),

    #[error("partitioned append materialization is not implemented")]
    PartitionedTableUnsupported,

    #[error("slatedb error: {0}")]
    SlateDb(#[from] slatedb::Error),

    #[error("invalid index encoding: {0}")]
    InvalidEncoding(&'static str),

    #[error("protobuf decoding error: {0}")]
    ProtobufDecode(#[from] prost::DecodeError),

    #[error("unsupported index format version {found}; expected {supported}")]
    UnsupportedFormatVersion { found: u32, supported: u32 },

    #[error("table index database is not empty and is missing a format version")]
    MissingFormatVersion,

    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("upsert materialization requires a recovered table index")]
    UpsertIndexRequired,

    #[error("table index writer epoch is no longer current")]
    IndexFenced,

    #[error("table index does not match the accepted materialization history")]
    InvalidIndexState,

    #[error("identifier fields or their types changed")]
    IdentifierSchemaChanged,

    #[error("upserts require Iceberg v3 and an initially empty table")]
    UnsupportedUpsertTable,

    #[error("materialization cancelled")]
    Cancelled,
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

impl From<se_metadata_client::Error> for Error {
    fn from(error: se_metadata_client::Error) -> Self {
        match error {
            se_metadata_client::Error::Cancelled => Self::Cancelled,
            error => Self::Heartbeat(error),
        }
    }
}

impl From<se_metadata::wire::Error> for Error {
    fn from(error: se_metadata::wire::Error) -> Self {
        match error {
            se_metadata::wire::Error::InvalidEncoding(message) => Self::InvalidEncoding(message),
            se_metadata::wire::Error::ProtobufDecode(error) => Self::ProtobufDecode(error),
        }
    }
}

impl Error {
    /// Returns whether this materialization error originated from object or local storage I/O.
    pub fn is_storage(&self) -> bool {
        matches!(self, Self::Wal(se_wal::Error::Storage(_)) | Self::Io(_))
    }
}
