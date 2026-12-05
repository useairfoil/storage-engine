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

#[cfg(test)]
mod tests {
    use std::ops::Bound;

    use super::*;

    #[test]
    fn key_encodings_match_wire_layout() {
        let attempt_id = Uuid::from_u128(0x0123_4567_89ab_cdef);

        insta::assert_snapshot!(hex::encode(format_version_key()), @"00");
        insta::assert_snapshot!(hex::encode(epoch_key()), @"01");
        insta::assert_snapshot!(hex::encode(state_key()), @"02");
        insta::assert_snapshot!(hex::encode(row_key(&[0x00, 0x01, 0xff])), @"030001ff");
        insta::assert_snapshot!(
            hex::encode(vector_key("data/\0\x01a")),
            @"04646174612f010101026100"
        );
        insta::assert_snapshot!(
            hex::encode(prepared_delta_key(attempt_id)),
            @"0500000000000000000123456789abcdef"
        );
        insta::assert_snapshot!(
            hex::encode(prepared_rebase_delta_key(attempt_id)),
            @"0600000000000000000123456789abcdef"
        );
        insta::assert_snapshot!(
            hex::encode(prepared_delta_chunk_key(attempt_id, 42)),
            @"0700000000000000000123456789abcdef0000002a"
        );
    }

    #[test]
    fn record_prefixes_isolate_families_and_preserve_ordering() {
        let attempt_a = Uuid::from_u128(1);
        let attempt_b = Uuid::from_u128(2);

        let families = [
            (RecordType::FormatVersion, vec![format_version_key()]),
            (RecordType::Epoch, vec![epoch_key()]),
            (RecordType::State, vec![state_key()]),
            (
                RecordType::Row,
                vec![
                    row_key(b""),
                    row_key(&[0x00]),
                    row_key(&[0x00, 0x01]),
                    row_key(&[0xff]),
                ],
            ),
            (
                RecordType::Vector,
                vec![
                    vector_key("data/a"),
                    vector_key("data/a\0b.parquet"),
                    vector_key("data/a.parquet"),
                    vector_key("data/b.parquet"),
                ],
            ),
            (
                RecordType::PreparedDelta,
                vec![prepared_delta_key(attempt_a), prepared_delta_key(attempt_b)],
            ),
            (
                RecordType::PreparedRebaseDelta,
                vec![
                    prepared_rebase_delta_key(attempt_a),
                    prepared_rebase_delta_key(attempt_b),
                ],
            ),
            (
                RecordType::PreparedDeltaChunk,
                vec![
                    prepared_delta_chunk_key(attempt_a, 0),
                    prepared_delta_chunk_key(attempt_a, 1),
                    prepared_delta_chunk_key(attempt_b, 0),
                ],
            ),
        ];

        for (kind, keys) in &families {
            let range = prefix_range(*kind);
            for pair in keys.windows(2) {
                assert!(pair[0] < pair[1]);
            }

            for (other_kind, other_keys) in &families {
                for key in other_keys {
                    assert_eq!(range.contains(key), kind == other_kind);
                }
            }
        }
    }

    fn prefix_range(kind: RecordType) -> common::BytesRange {
        common::BytesRange::from_prefix_and_subrange(
            &kind.prefix().freeze(),
            &common::BytesRange::new(Bound::Unbounded, Bound::Unbounded),
        )
    }
}
