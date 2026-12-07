use std::ops::Range;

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
    // Key: RecordType::Row + key_bytes; value: StoredRowLocation.
    Row = 0x03,
    // Key: RecordType::Vector + target_file: TerminatedBytes; value: VectorState.
    Vector = 0x04,
    // Key: RecordType::PreparedDelta + attempt_id: UUID; value: PreparedDelta.
    PreparedDelta = 0x05,
    // Key: RecordType::PreparedRebaseDelta + attempt_id: UUID; value: PreparedRebaseDelta.
    PreparedRebaseDelta = 0x06,
    // Key: RecordType::PreparedDeltaChunk + attempt_id: UUID + seq: u32; value: PreparedDeltaChunk.
    PreparedDeltaChunk = 0x07,
    // Key: RecordType::NextFileId; value: NextFileIdValue.
    NextFileId = 0x08,
    // Key: RecordType::FileId + path: TerminatedBytes; value: FileIdValue.
    FileId = 0x09,
    // Key: RecordType::FileEntry + file_id: u64 (BE); value: FileEntry.
    FileEntry = 0x0a,
    // Key: RecordType::FileRelease + file_id: u64 (BE); value: empty.
    FileRelease = 0x0b,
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

/// Returns the half-open key range covering all prepared materialization delta headers.
pub(super) fn prepared_delta_range() -> Range<Bytes> {
    prefix_range(RecordType::PreparedDelta)
}

/// Decodes the attempt UUID from a prepared materialization delta key.
pub(super) fn parse_prepared_delta_key(key: &[u8]) -> Option<Uuid> {
    parse_uuid_key(key, RecordType::PreparedDelta)
}

/// Encodes a prepared rebase delta key for an attempt UUID.
pub(super) fn prepared_rebase_delta_key(attempt_id: Uuid) -> Bytes {
    let mut bytes = BytesMut::with_capacity(1 + 16);
    bytes.put_u8(RecordType::PreparedRebaseDelta as u8);
    bytes.extend_from_slice(attempt_id.as_bytes());
    bytes.freeze()
}

/// Returns the half-open key range covering all prepared rebase delta headers.
pub(super) fn prepared_rebase_delta_range() -> Range<Bytes> {
    prefix_range(RecordType::PreparedRebaseDelta)
}

/// Decodes the attempt UUID from a prepared rebase delta key.
pub(super) fn parse_prepared_rebase_delta_key(key: &[u8]) -> Option<Uuid> {
    parse_uuid_key(key, RecordType::PreparedRebaseDelta)
}

/// Encodes a staged delta chunk key for an attempt UUID and chunk sequence.
pub(super) fn prepared_delta_chunk_key(attempt_id: Uuid, seq: u32) -> Bytes {
    let mut bytes = BytesMut::with_capacity(1 + 16 + 4);
    bytes.put_u8(RecordType::PreparedDeltaChunk as u8);
    bytes.extend_from_slice(attempt_id.as_bytes());
    bytes.put_u32(seq);
    bytes.freeze()
}

/// Encodes the singleton next-file-ID counter key.
pub(super) fn next_file_id_key() -> Bytes {
    RecordType::NextFileId.prefix().freeze()
}

/// Encodes a forward file-dictionary key mapping a data file path to its file ID.
pub(super) fn file_id_key(path: &str) -> Bytes {
    let mut bytes = RecordType::FileId.prefix();
    terminated_bytes::serialize(path.as_bytes(), &mut bytes);
    bytes.freeze()
}

/// Encodes a reverse file-dictionary key mapping a file ID to its path and live-row count.
pub(super) fn file_entry_key(file_id: u64) -> Bytes {
    let mut bytes = BytesMut::with_capacity(1 + 8);
    bytes.put_u8(RecordType::FileEntry as u8);
    bytes.put_u64(file_id);
    bytes.freeze()
}

/// Encodes a file-dictionary GC candidate marker key for a file ID.
pub(super) fn file_release_key(file_id: u64) -> Bytes {
    let mut bytes = BytesMut::with_capacity(1 + 8);
    bytes.put_u8(RecordType::FileRelease as u8);
    bytes.put_u64(file_id);
    bytes.freeze()
}

/// Returns the half-open key range covering all file-dictionary GC candidate markers.
pub(super) fn file_release_range() -> Range<Bytes> {
    prefix_range(RecordType::FileRelease)
}

/// Decodes the file ID from a file-dictionary GC candidate marker key.
pub(super) fn parse_file_release_key(key: &[u8]) -> Option<u64> {
    if key.len() != 1 + 8 || key[0] != RecordType::FileRelease as u8 {
        return None;
    }

    let id_bytes: [u8; 8] = key[1..9].try_into().ok()?;
    Some(u64::from_be_bytes(id_bytes))
}

impl RecordType {
    fn prefix(self) -> BytesMut {
        BytesMut::from([self as u8].as_slice())
    }
}

fn prefix_range(record_type: RecordType) -> Range<Bytes> {
    let start = record_type as u8;
    let end = start + 1;
    Bytes::copy_from_slice(&[start])..Bytes::copy_from_slice(&[end])
}

fn parse_uuid_key(key: &[u8], record_type: RecordType) -> Option<Uuid> {
    if key.len() != 1 + 16 || key[0] != record_type as u8 {
        return None;
    }

    let uuid_bytes: [u8; 16] = key[1..17].try_into().ok()?;
    Some(Uuid::from_bytes(uuid_bytes))
}
