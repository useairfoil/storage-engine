use bytes::{BufMut, Bytes, BytesMut};
use common::serde::terminated_bytes;
use uuid::Uuid;

// Persisted key discriminants: append-only; never renumber or reuse removed values.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub(super) enum RecordType {
    // Key: RecordType::FormatVersion; value: FormatVersionValue.
    FormatVersion = 0x00,
    // Key: RecordType::Epoch; value: EpochValue.
    Epoch = 0x01,
    // Key: RecordType::State; value: IndexStateValue.
    State = 0x02,
    // Key: RecordType::Row + key_bytes; value: RowLocation.
    Row = 0x03,
    // Key: RecordType::Vector + target_file: TerminatedBytes; value: VectorState.
    Vector = 0x04,
    // Key: RecordType::PreparedDelta + attempt_id: UUID; value: PreparedDelta.
    PreparedDelta = 0x05,
    // Key: RecordType::PreparedRebaseDelta + attempt_id: UUID; value: PreparedRebaseDelta.
    PreparedRebaseDelta = 0x06,
    // Key: RecordType::PreparedDeltaChunk + attempt_id: UUID + seq: u32; value: PreparedDeltaChunk.
    PreparedDeltaChunk = 0x07,
}

/// Encodes the singleton format version key.
pub(super) fn format_version_key() -> Bytes {
    RecordType::FormatVersion.prefix().freeze()
}

/// Encodes the singleton writer epoch key.
pub(super) fn epoch_key() -> Bytes {
    RecordType::Epoch.prefix().freeze()
}

/// Encodes the singleton index state key.
pub(super) fn state_key() -> Bytes {
    RecordType::State.prefix().freeze()
}

/// Encodes a primary-key row location key.
pub(super) fn row_key(key: &[u8]) -> Bytes {
    let mut bytes = BytesMut::with_capacity(1 + key.len());
    bytes.put_u8(RecordType::Row as u8);
    bytes.extend_from_slice(key);
    bytes.freeze()
}

/// Encodes a deletion vector state key for a target data file path.
pub(super) fn vector_key(target_file: &str) -> Bytes {
    let mut bytes = RecordType::Vector.prefix();
    terminated_bytes::serialize(target_file.as_bytes(), &mut bytes);
    bytes.freeze()
}

/// Encodes a prepared materialization delta key for an attempt UUID.
pub(super) fn prepared_delta_key(attempt_id: Uuid) -> Bytes {
    let mut bytes = BytesMut::with_capacity(1 + 16);
    bytes.put_u8(RecordType::PreparedDelta as u8);
    bytes.extend_from_slice(attempt_id.as_bytes());
    bytes.freeze()
}

/// Encodes a prepared rebase delta key for an attempt UUID.
pub(super) fn prepared_rebase_delta_key(attempt_id: Uuid) -> Bytes {
    let mut bytes = BytesMut::with_capacity(1 + 16);
    bytes.put_u8(RecordType::PreparedRebaseDelta as u8);
    bytes.extend_from_slice(attempt_id.as_bytes());
    bytes.freeze()
}

/// Encodes a staged delta chunk key for an attempt UUID and chunk sequence.
pub(super) fn prepared_delta_chunk_key(attempt_id: Uuid, seq: u32) -> Bytes {
    let mut bytes = BytesMut::with_capacity(1 + 16 + 4);
    bytes.put_u8(RecordType::PreparedDeltaChunk as u8);
    bytes.extend_from_slice(attempt_id.as_bytes());
    bytes.put_u32(seq);
    bytes.freeze()
}

impl RecordType {
    fn prefix(self) -> BytesMut {
        BytesMut::from([self as u8].as_slice())
    }
}
