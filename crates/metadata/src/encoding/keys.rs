use std::ops::{Bound, RangeBounds};

use bytes::{BufMut, Bytes, BytesMut};
use chrono::{DateTime, Utc};
use common::serde::{
    sortable::{decode_i64_sortable, encode_i64_sortable},
    terminated_bytes,
};
use uuid::Uuid;

use crate::{
    CatalogId, Error, Result, TaskToken,
    state::{Target, TaskKind},
};

const GLOBAL_SCOPE: u8 = 0x00;
const TABLE_SCOPE: u8 = 0x01;

// Persisted key discriminants: append-only; never renumber or reuse removed values.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub(crate) enum GlobalRecordType {
    // Key: FormatVersionKey; value: FormatVersionValue.
    FormatVersion = 0x00,
    // Key: CatalogKey; value: CatalogValue.
    Catalog = 0x01,
    // Key: ReadyWorkKey; value: Target.
    ReadyWork = 0x02,
    // Key: WorkerAssignmentKey; value: TaskAssignment.
    WorkerAssignment = 0x03,
}

// Persisted key discriminants: append-only; never renumber or reuse removed values.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub(crate) enum TableRecordType {
    // Key: TableKey::record(WalState); value: WalStateValue.
    WalState = 0x01,
    // Key: TableKey::wal_batch(sequence: u64); value: BatchMetadata.
    WalBatch = 0x02,
    // Key: TableKey::record(TableState); value: TableState.
    TableState = 0x03,
    // Key: TableKey::data_file(path: &str); value: VersionedDataFile.
    DataFile = 0x04,
    // Key: TableKey::deletion_vector(target: &str, revision: u64); value: VersionedDeletionVector.
    DeletionVector = 0x05,
    // Key: TableKey::current_deletion_vector(target: &str); value: VersionedDeletionVector.
    CurrentDeletionVector = 0x06,
    // Key: TableKey::record(PreparedCommit); value: PreparedCommit.
    PreparedCommit = 0x07,
    // 0x08 removed (was IndexDelta).
    // Key: TableKey::materialization_receipt(attempt_id: Uuid); value: MaterializationReceipt.
    MaterializationReceipt = 0x09,
    // Key: TableKey::wal_deletion(sequence: u64); value: WalDeletion.
    WalDeletion = 0x0a,
    // Key: TableKey::wal_cleanup_receipt(attempt_id: Uuid); value: WalCleanupReceipt.
    WalCleanupReceipt = 0x0b,
    // Key: TableKey::receipt_prune_cursor(kind); value: ReceiptPruneCursorValue.
    ReceiptPruneCursor = 0x0c,
    // Key: TableKey::task_failure(kind); value: PersistedTaskFailure.
    TaskFailure = 0x0d,
    // Key: TableKey::record(PendingRebase); value: PendingRebase.
    PendingRebase = 0x0e,
    // 0x0f removed (was IndexRebaseDelta).
    // Key: TableKey::data_file_revision(revision: u64, path: &str); value: DataFileRevisionValue.
    DataFileRevision = 0x10,
    // Key: TableKey::deletion_vector_revision(revision: u64, target: &str, added_revision: u64);
    // value: DeletionVectorRevisionValue.
    DeletionVectorRevision = 0x11,
}

pub(crate) struct Scan {
    pub prefix: Bytes,
    pub suffix: (Bound<Bytes>, Bound<Bytes>),
}

pub(crate) struct FormatVersionKey;

pub(crate) struct CatalogKey<'a> {
    pub id: &'a CatalogId,
}

#[derive(Clone, Copy)]
pub(crate) struct TableKey<'a> {
    pub catalog_id: &'a CatalogId,
    pub table_uuid: Uuid,
}

pub(crate) struct ReadyWorkKey<'a> {
    pub target: &'a Target,
    pub at: DateTime<Utc>,
}

pub(crate) struct WorkerAssignmentKey {
    pub worker_id: Uuid,
}

impl FormatVersionKey {
    pub fn encode() -> Bytes {
        GlobalRecordType::FormatVersion.prefix().freeze()
    }
}

impl CatalogKey<'_> {
    pub fn encode(&self) -> Bytes {
        let mut bytes = GlobalRecordType::Catalog.prefix();
        bytes.extend_from_slice(self.id.as_uuid().as_bytes());
        bytes.freeze()
    }
}

impl<'a> TableKey<'a> {
    pub fn for_token(token: &'a TaskToken) -> Self {
        Self {
            catalog_id: &token.catalog_id,
            table_uuid: token.table_uuid,
        }
    }

    pub fn record(&self, kind: TableRecordType) -> Bytes {
        self.buffer(kind).freeze()
    }

    pub fn scan(&self, kind: TableRecordType) -> Scan {
        Scan {
            prefix: self.record(kind),
            suffix: (Bound::Unbounded, Bound::Unbounded),
        }
    }

    pub fn wal_batch(&self, sequence: u64) -> Bytes {
        self.numbered(TableRecordType::WalBatch, sequence)
    }

    pub fn wal_deletion(&self, sequence: u64) -> Bytes {
        self.numbered(TableRecordType::WalDeletion, sequence)
    }

    pub fn wal_batches(&self, range: impl RangeBounds<u64>) -> Scan {
        self.numbered_scan(TableRecordType::WalBatch, range)
    }

    pub fn wal_sequence(&self, key: &[u8]) -> Result<u64> {
        let prefix = self.record(TableRecordType::WalBatch);
        let suffix = key
            .strip_prefix(prefix.as_ref())
            .ok_or(Error::InvalidEncoding("invalid WAL key prefix"))?;
        Ok(u64::from_be_bytes(suffix.try_into().map_err(|_| {
            Error::InvalidEncoding("invalid WAL sequence")
        })?))
    }

    pub fn data_file(&self, path: &str) -> Bytes {
        self.file(TableRecordType::DataFile, path).freeze()
    }

    pub fn current_deletion_vector(&self, target: &str) -> Bytes {
        self.file(TableRecordType::CurrentDeletionVector, target)
            .freeze()
    }

    pub fn deletion_vector(&self, target: &str, revision: u64) -> Bytes {
        let mut bytes = self.file(TableRecordType::DeletionVector, target);
        bytes.put_u64(revision);
        bytes.freeze()
    }

    pub fn deletion_vectors_for_target(&self, target: &str) -> Scan {
        Scan {
            prefix: self.file(TableRecordType::DeletionVector, target).freeze(),
            suffix: (Bound::Unbounded, Bound::Unbounded),
        }
    }

    pub fn data_file_revision(&self, revision: u64, path: &str) -> Bytes {
        let mut bytes = self.buffer(TableRecordType::DataFileRevision);
        bytes.put_u64(revision);
        terminated_bytes::serialize(path.as_bytes(), &mut bytes);
        bytes.freeze()
    }

    pub fn data_file_revisions(&self, range: impl RangeBounds<u64>) -> Option<Scan> {
        self.revision_scan(TableRecordType::DataFileRevision, range)
    }

    pub fn deletion_vector_revision(
        &self,
        revision: u64,
        target: &str,
        added_revision: u64,
    ) -> Bytes {
        let mut bytes = self.buffer(TableRecordType::DeletionVectorRevision);
        bytes.put_u64(revision);
        terminated_bytes::serialize(target.as_bytes(), &mut bytes);
        bytes.put_u64(added_revision);
        bytes.freeze()
    }

    pub fn deletion_vector_revisions(&self, range: impl RangeBounds<u64>) -> Option<Scan> {
        self.revision_scan(TableRecordType::DeletionVectorRevision, range)
    }

    pub fn materialization_receipt(&self, attempt_id: Uuid) -> Bytes {
        let mut bytes = self.buffer(TableRecordType::MaterializationReceipt);
        bytes.extend_from_slice(attempt_id.as_bytes());
        bytes.freeze()
    }

    pub fn wal_cleanup_receipt(&self, attempt_id: Uuid) -> Bytes {
        let mut bytes = self.buffer(TableRecordType::WalCleanupReceipt);
        bytes.extend_from_slice(attempt_id.as_bytes());
        bytes.freeze()
    }

    pub fn receipt_prune_cursor(&self, kind: TableRecordType) -> Bytes {
        let mut bytes = self.buffer(TableRecordType::ReceiptPruneCursor);
        bytes.put_u8(kind as u8);
        bytes.freeze()
    }

    pub fn task_failure(&self, kind: TaskKind) -> Bytes {
        let mut bytes = self.buffer(TableRecordType::TaskFailure);
        bytes.put_u8(kind.tag());
        bytes.freeze()
    }

    pub fn records(&self) -> Scan {
        Scan {
            prefix: self.prefix().freeze(),
            suffix: (Bound::Unbounded, Bound::Unbounded),
        }
    }

    fn prefix(&self) -> BytesMut {
        let mut bytes = BytesMut::from([TABLE_SCOPE].as_slice());
        bytes.extend_from_slice(self.catalog_id.as_uuid().as_bytes());
        bytes.extend_from_slice(self.table_uuid.as_bytes());
        bytes
    }

    fn buffer(&self, kind: TableRecordType) -> BytesMut {
        let mut bytes = self.prefix();
        bytes.put_u8(kind as u8);
        bytes
    }

    fn file(&self, kind: TableRecordType, path: &str) -> BytesMut {
        let mut bytes = self.buffer(kind);
        terminated_bytes::serialize(path.as_bytes(), &mut bytes);
        bytes
    }

    fn numbered(&self, kind: TableRecordType, number: u64) -> Bytes {
        let mut bytes = self.buffer(kind);
        bytes.put_u64(number);
        bytes.freeze()
    }

    fn numbered_scan(&self, kind: TableRecordType, range: impl RangeBounds<u64>) -> Scan {
        let encode = |number: &u64| Bytes::copy_from_slice(&number.to_be_bytes());
        Scan {
            prefix: self.record(kind),
            suffix: (
                range.start_bound().map(encode),
                range.end_bound().map(encode),
            ),
        }
    }

    fn revision_scan(&self, kind: TableRecordType, range: impl RangeBounds<u64>) -> Option<Scan> {
        let start = match range.start_bound() {
            Bound::Unbounded => 0,
            Bound::Included(&number) => number,
            Bound::Excluded(&number) => number.checked_add(1)?,
        };
        let end = match range.end_bound() {
            Bound::Unbounded => u64::MAX,
            Bound::Included(&number) => number,
            Bound::Excluded(&number) => number.checked_sub(1)?,
        };
        if start > end {
            return None;
        }

        let start_bound = if start == 0 {
            Bound::Unbounded
        } else {
            Bound::Included(Bytes::copy_from_slice(&start.to_be_bytes()))
        };
        let end_bound = match end.checked_add(1) {
            Some(next) => Bound::Excluded(Bytes::copy_from_slice(&next.to_be_bytes())),
            None => Bound::Unbounded,
        };

        Some(Scan {
            prefix: self.record(kind),
            suffix: (start_bound, end_bound),
        })
    }
}

impl ReadyWorkKey<'_> {
    const TARGET_LEN: usize = 16 + 16 + 1;
    const SUFFIX_LEN: usize = 8 + 4 + Self::TARGET_LEN;

    pub fn encode(&self) -> Bytes {
        let mut bytes = GlobalRecordType::ReadyWork.prefix();
        bytes.put_u64(encode_i64_sortable(self.at.timestamp()));
        bytes.put_u32(self.at.timestamp_subsec_nanos());
        bytes.extend_from_slice(self.target.catalog_id.as_uuid().as_bytes());
        bytes.extend_from_slice(self.target.table_uuid.as_bytes());
        bytes.put_u8(self.target.kind.tag());
        bytes.freeze()
    }

    pub fn scan() -> Scan {
        Scan {
            prefix: GlobalRecordType::ReadyWork.prefix().freeze(),
            suffix: (Bound::Unbounded, Bound::Unbounded),
        }
    }

    pub fn scan_through(at: DateTime<Utc>) -> Scan {
        Scan {
            prefix: GlobalRecordType::ReadyWork.prefix().freeze(),
            suffix: (Bound::Unbounded, Bound::Included(Self::upper_suffix(at))),
        }
    }

    pub fn scan_after(at: DateTime<Utc>) -> Scan {
        Scan {
            prefix: GlobalRecordType::ReadyWork.prefix().freeze(),
            suffix: (Bound::Excluded(Self::upper_suffix(at)), Bound::Unbounded),
        }
    }

    pub fn decode_timestamp(key: &[u8]) -> Result<DateTime<Utc>> {
        let prefix = GlobalRecordType::ReadyWork.prefix();
        let suffix = key
            .strip_prefix(prefix.as_ref())
            .ok_or(Error::InvalidEncoding("invalid ready work key prefix"))?;
        if suffix.len() != Self::SUFFIX_LEN {
            return Err(Error::InvalidEncoding("invalid ready work key length"));
        }

        let seconds = decode_i64_sortable(u64::from_be_bytes(
            suffix[..8]
                .try_into()
                .map_err(|_| Error::InvalidEncoding("invalid ready work timestamp"))?,
        ));
        let nanos = u32::from_be_bytes(
            suffix[8..12]
                .try_into()
                .map_err(|_| Error::InvalidEncoding("invalid ready work timestamp"))?,
        );

        DateTime::from_timestamp(seconds, nanos)
            .ok_or(Error::InvalidEncoding("invalid ready work timestamp"))
    }

    fn upper_suffix(at: DateTime<Utc>) -> Bytes {
        let mut bytes = BytesMut::with_capacity(Self::SUFFIX_LEN);
        bytes.put_u64(encode_i64_sortable(at.timestamp()));
        bytes.put_u32(at.timestamp_subsec_nanos());
        bytes.put_bytes(0xff, Self::TARGET_LEN);
        bytes.freeze()
    }
}

impl WorkerAssignmentKey {
    pub fn for_token(token: &TaskToken) -> Self {
        Self {
            worker_id: token.worker_id,
        }
    }

    pub fn encode(&self) -> Bytes {
        let mut bytes = GlobalRecordType::WorkerAssignment.prefix();
        bytes.extend_from_slice(self.worker_id.as_bytes());
        bytes.freeze()
    }
}

impl GlobalRecordType {
    fn prefix(self) -> BytesMut {
        BytesMut::from([GLOBAL_SCOPE, self as u8].as_slice())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scans_bound_sequences_and_isolate_tables() -> Result<()> {
        let catalog = CatalogId::from(Uuid::from_u128(1));
        let other_catalog = CatalogId::from(Uuid::from_u128(2));
        let key = CatalogKey { id: &catalog }.encode();

        insta::assert_snapshot!(hex::encode(FormatVersionKey::encode()), @"0000");
        insta::assert_snapshot!(hex::encode(&key), @"000100000000000000000000000000000001");

        let table = TableKey {
            catalog_id: &catalog,
            table_uuid: Uuid::from_u128(17),
        };
        let other = TableKey {
            catalog_id: &other_catalog,
            ..table
        };
        let scan = table.wal_batches(255..=257);
        let range = absolute_range(scan);

        for sequence in [255, 256, 257] {
            assert!(range.contains(&table.wal_batch(sequence)));
        }

        for sequence in [254, 258] {
            assert!(!range.contains(&table.wal_batch(sequence)));
        }

        for sequence in [254, 255, 256, 257, 258] {
            assert!(!range.contains(&other.wal_batch(sequence)));
        }

        for sequence in [0, 255, 256, u64::MAX] {
            assert_eq!(table.wal_sequence(&table.wal_batch(sequence))?, sequence);
        }

        let excluded = table.wal_batches((Bound::Excluded(255), Bound::Excluded(257)));
        let range = absolute_range(excluded);

        assert!(!range.contains(&table.wal_batch(255)));
        assert!(range.contains(&table.wal_batch(256)));
        assert!(!range.contains(&table.wal_batch(257)));

        Ok(())
    }

    #[test]
    fn table_prefix_groups_record_families_and_isolates_scopes() -> Result<()> {
        let catalog = CatalogId::from(Uuid::from_u128(1));
        let neighbor_catalog = CatalogId::from(Uuid::from_u128(2));
        let table = TableKey {
            catalog_id: &catalog,
            table_uuid: Uuid::from_bytes([0x11; 16]),
        };
        let neighbor = TableKey {
            table_uuid: Uuid::from_bytes([0x12; 16]),
            ..table
        };
        let other_catalog = TableKey {
            catalog_id: &neighbor_catalog,
            ..table
        };
        let scan = table.records();

        insta::assert_snapshot!(hex::encode(&scan.prefix), @"010000000000000000000000000000000111111111111111111111111111111111");
        insta::assert_snapshot!(hex::encode(table.wal_batch(257)), @"010000000000000000000000000000000111111111111111111111111111111111020000000000000101");

        let range = absolute_range(scan);
        let keys = [
            table.record(TableRecordType::WalState),
            table.wal_batch(257),
            table.record(TableRecordType::TableState),
            table.data_file("data/\0é"),
            table.deletion_vector("data/\0é", 256),
            table.current_deletion_vector("data/\0é"),
            table.record(TableRecordType::PreparedCommit),
            table.materialization_receipt(Uuid::from_u128(23)),
            table.task_failure(TaskKind::Materialize),
            table.data_file_revision(257, "data/\0é"),
            table.deletion_vector_revision(257, "data/\0é", 256),
        ];

        for key in &keys {
            assert!(range.contains(key));
            assert!(!absolute_range(neighbor.records()).contains(key));
            assert!(!absolute_range(other_catalog.records()).contains(key));
        }

        let target = Target {
            catalog_id: catalog.clone(),
            table_uuid: table.table_uuid,
            kind: TaskKind::Materialize,
        };
        let ready_key = ReadyWorkKey {
            target: &target,
            at: DateTime::UNIX_EPOCH,
        }
        .encode();
        let worker_key = WorkerAssignmentKey {
            worker_id: table.table_uuid,
        }
        .encode();

        assert!(!range.contains(&FormatVersionKey::encode()));
        assert!(!range.contains(&CatalogKey { id: &catalog }.encode()));
        assert!(!range.contains(&ready_key));
        assert!(!range.contains(&worker_key));

        let ready_range = absolute_range(ReadyWorkKey::scan());

        assert!(ready_range.contains(&ready_key));
        assert!(!ready_range.contains(&FormatVersionKey::encode()));
        assert!(!ready_range.contains(&worker_key));

        for key in &keys {
            assert!(!ready_range.contains(key));
        }

        Ok(())
    }

    #[test]
    fn ready_work_orders_time_before_target_and_kind() -> Result<()> {
        let catalog_id = CatalogId::from(Uuid::from_u128(1));
        let mut target = Target {
            catalog_id,
            table_uuid: Uuid::from_u128(7),
            kind: TaskKind::Materialize,
        };

        let times = [(-1, 999_999_999), (0, 0), (0, 1), (1, 0)];
        let keys: Vec<_> = times
            .into_iter()
            .map(|(s, n)| {
                ReadyWorkKey {
                    target: &target,
                    at: DateTime::from_timestamp(s, n).unwrap(),
                }
                .encode()
            })
            .collect();

        for pair in keys.windows(2) {
            assert!(pair[0] < pair[1]);
        }

        let at = DateTime::from_timestamp(0, 0).unwrap();
        let mut kinds = Vec::new();

        for kind in [
            TaskKind::Materialize,
            TaskKind::Reconcile,
            TaskKind::DeleteTable,
        ] {
            target.kind = kind;
            kinds.push(
                ReadyWorkKey {
                    target: &target,
                    at,
                }
                .encode(),
            );
        }

        for pair in kinds.windows(2) {
            assert!(pair[0] < pair[1]);
        }

        let max_target = Target {
            catalog_id: CatalogId::from(Uuid::from_bytes([0xff; 16])),
            table_uuid: Uuid::from_bytes([0xff; 16]),
            kind: TaskKind::GarbageCollectWal,
        };
        let min_target = Target {
            catalog_id: CatalogId::from(Uuid::from_bytes([0x00; 16])),
            table_uuid: Uuid::from_bytes([0x00; 16]),
            kind: TaskKind::Materialize,
        };
        let cutoff = DateTime::from_timestamp(100, 500_000_000).unwrap();
        let before = DateTime::from_timestamp(100, 499_999_999).unwrap();
        let after = DateTime::from_timestamp(100, 500_000_001).unwrap();

        let through_range = absolute_range(ReadyWorkKey::scan_through(cutoff));
        let after_range = absolute_range(ReadyWorkKey::scan_after(cutoff));

        let before_key = ReadyWorkKey {
            target: &max_target,
            at: before,
        }
        .encode();
        let exact_max_key = ReadyWorkKey {
            target: &max_target,
            at: cutoff,
        }
        .encode();
        let next_min_key = ReadyWorkKey {
            target: &min_target,
            at: after,
        }
        .encode();

        assert!(through_range.contains(&before_key));
        assert!(through_range.contains(&exact_max_key));
        assert!(!through_range.contains(&next_min_key));

        assert!(!after_range.contains(&before_key));
        assert!(!after_range.contains(&exact_max_key));
        assert!(after_range.contains(&next_min_key));

        for ts in [
            DateTime::from_timestamp(-1_000, 999_999_999).unwrap(),
            DateTime::UNIX_EPOCH,
            cutoff,
        ] {
            let encoded = ReadyWorkKey {
                target: &max_target,
                at: ts,
            }
            .encode();
            assert_eq!(ReadyWorkKey::decode_timestamp(&encoded)?, ts);
        }

        Ok(())
    }

    #[test]
    fn revision_scans_bound_composite_file_and_vector_keys() {
        let catalog = CatalogId::from(Uuid::from_u128(1));
        let table = TableKey {
            catalog_id: &catalog,
            table_uuid: Uuid::from_u128(17),
        };

        assert!(
            table
                .data_file_revisions((Bound::Excluded(5), Bound::Included(5)))
                .is_none()
        );
        assert!(
            table
                .data_file_revisions((Bound::Excluded(u64::MAX), Bound::Unbounded))
                .is_none()
        );

        let file_range = absolute_range(
            table
                .data_file_revisions((Bound::Excluded(255), Bound::Included(257)))
                .expect("non-empty range"),
        );
        let dv_range = absolute_range(
            table
                .deletion_vector_revisions(..=257)
                .expect("non-empty range"),
        );

        for path in ["", "a/\0é", "\u{10ffff}"] {
            assert!(!file_range.contains(&table.data_file_revision(255, path)));
            assert!(file_range.contains(&table.data_file_revision(256, path)));
            assert!(file_range.contains(&table.data_file_revision(257, path)));
            assert!(!file_range.contains(&table.data_file_revision(258, path)));

            assert!(dv_range.contains(&table.deletion_vector_revision(0, path, 0)));
            assert!(dv_range.contains(&table.deletion_vector_revision(257, path, u64::MAX)));
            assert!(!dv_range.contains(&table.deletion_vector_revision(258, path, 0)));
        }
    }

    fn absolute_range(scan: Scan) -> common::BytesRange {
        common::BytesRange::from_prefix_and_subrange(
            &scan.prefix,
            &common::BytesRange::new(scan.suffix.0, scan.suffix.1),
        )
    }
}
