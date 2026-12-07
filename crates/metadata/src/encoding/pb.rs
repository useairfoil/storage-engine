//! Protobuf (`prost`) persistence schemas for metadata values.

use prost::{Enumeration, Message, Oneof};

use crate::wire::pb::{DataFileMetadata, DeletionVectorMetadata, MaterializationResult, WalRange};

#[derive(Message)]
pub struct CatalogValue {
    #[prost(bytes = "vec", tag = "1")]
    pub secret_id: Vec<u8>,
}

#[derive(Message)]
pub struct WalStateValue {
    #[prost(uint64, tag = "1")]
    pub next_sequence: u64,
    #[prost(uint64, tag = "2")]
    pub materializer_epoch: u64,
    #[prost(uint64, tag = "3")]
    pub pending_batches: u64,
    #[prost(uint64, tag = "4")]
    pub pending_bytes: u64,
    #[prost(uint64, tag = "5")]
    pub pending_deletion_batches: u64,
    #[prost(uint64, tag = "6")]
    pub pending_deletion_bytes: u64,
    #[prost(bytes = "vec", optional, tag = "7")]
    pub last_worker_id: Option<Vec<u8>>,
}

#[derive(Message)]
pub struct Timestamp {
    #[prost(sint64, tag = "1")]
    pub seconds: i64,
    #[prost(uint32, tag = "2")]
    pub nanos: u32,
}

#[derive(Message)]
pub struct TableIdent {
    #[prost(string, repeated, tag = "1")]
    pub namespace: Vec<String>,
    #[prost(string, tag = "2")]
    pub name: String,
}

#[derive(Message)]
pub struct BatchMetadata {
    #[prost(sint32, tag = "1")]
    pub schema_id: i32,
    #[prost(message, optional, tag = "2")]
    pub timestamp: Option<Timestamp>,
    #[prost(uint64, tag = "3")]
    pub wal_size_bytes: u64,
    #[prost(string, tag = "4")]
    pub location: String,
}

#[derive(Message)]
pub struct TableState {
    #[prost(message, optional, tag = "1")]
    pub table_ident: Option<TableIdent>,
    #[prost(uint64, tag = "2")]
    pub checkpoint_interval_sec: u64,
    #[prost(uint64, tag = "3")]
    pub materialized_next: u64,
    #[prost(uint64, tag = "4")]
    pub desired_revision: u64,
    #[prost(uint64, tag = "5")]
    pub reconciled_revision: u64,
    #[prost(sint64, optional, tag = "6")]
    pub reconciled_snapshot_id: Option<i64>,
    #[prost(uint64, tag = "7")]
    pub index_rebase_seq: u64,
    #[prost(message, optional, tag = "8")]
    pub last_index_delta: Option<AcceptedIndexDelta>,
    #[prost(oneof = "LifecycleStateVariant", tags = "9, 10, 11")]
    pub lifecycle: Option<LifecycleStateVariant>,
}

#[derive(Message)]
pub struct AcceptedIndexDelta {
    #[prost(oneof = "AcceptedIndexDeltaVariant", tags = "1, 2")]
    pub variant: Option<AcceptedIndexDeltaVariant>,
}

#[derive(Oneof)]
pub enum AcceptedIndexDeltaVariant {
    #[prost(message, tag = "1")]
    Materialize(IndexDelta),
    #[prost(message, tag = "2")]
    Rebase(IndexRebaseDelta),
}

#[derive(Oneof)]
pub enum LifecycleStateVariant {
    #[prost(message, tag = "9")]
    Active(ActiveLifecycleState),
    #[prost(message, tag = "10")]
    Halted(HaltedLifecycleState),
    #[prost(message, tag = "11")]
    Deleting(DeletingLifecycleState),
}

#[derive(Message)]
pub struct ActiveLifecycleState {
    #[prost(oneof = "IngestionStateVariant", tags = "1, 2")]
    pub ingestion: Option<IngestionStateVariant>,
    #[prost(message, optional, tag = "3")]
    pub wal_cleanup: Option<ScheduledTask>,
}

#[derive(Oneof)]
pub enum IngestionStateVariant {
    #[prost(message, tag = "1")]
    Normal(NormalIngestionState),
    #[prost(message, tag = "2")]
    Rebasing(RebasingIngestionState),
}

#[derive(Message)]
pub struct NormalIngestionState {
    #[prost(message, optional, tag = "1")]
    pub materialization: Option<ScheduledTask>,
    #[prost(message, optional, tag = "2")]
    pub reconciliation: Option<ReconciliationState>,
}

#[derive(Message)]
pub struct RebasingIngestionState {
    #[prost(bytes = "vec", tag = "1")]
    pub rebase_id: Vec<u8>,
    #[prost(message, optional, tag = "2")]
    pub task: Option<ScheduledTask>,
}

#[derive(Message)]
pub struct ReconciliationState {
    #[prost(oneof = "ReconciliationStateVariant", tags = "1, 2, 3, 4")]
    pub variant: Option<ReconciliationStateVariant>,
}

#[derive(Oneof)]
pub enum ReconciliationStateVariant {
    #[prost(message, tag = "1")]
    Idle(()),
    #[prost(message, tag = "2")]
    Waiting(Timestamp),
    #[prost(message, tag = "3")]
    Planned(PlannedReconciliationState),
    #[prost(message, tag = "4")]
    Prepared(PreparedReconciliationState),
}

#[derive(Message)]
pub struct PlannedReconciliationState {
    #[prost(message, optional, tag = "1")]
    pub plan: Option<ReconciliationPlan>,
    #[prost(message, optional, tag = "2")]
    pub task: Option<ScheduledTask>,
}

#[derive(Message)]
pub struct PreparedReconciliationState {
    #[prost(message, optional, tag = "1")]
    pub plan: Option<ReconciliationPlan>,
    #[prost(message, optional, tag = "2")]
    pub task: Option<ScheduledTask>,
}

#[derive(Message)]
pub struct HaltedLifecycleState {
    #[prost(oneof = "SuspendedWorkVariant", tags = "1, 2, 3")]
    pub suspended: Option<SuspendedWorkVariant>,
    #[prost(message, optional, tag = "4")]
    pub wal_cleanup: Option<ScheduledTask>,
}

#[derive(Oneof)]
pub enum SuspendedWorkVariant {
    #[prost(message, tag = "1")]
    None(()),
    #[prost(message, tag = "2")]
    Reconciliation(SuspendedReconciliation),
    #[prost(bytes, tag = "3")]
    Rebase(Vec<u8>),
}

#[derive(Message)]
pub struct SuspendedReconciliation {
    #[prost(message, optional, tag = "1")]
    pub plan: Option<ReconciliationPlan>,
    #[prost(bool, tag = "2")]
    pub prepared: bool,
}

#[derive(Message)]
pub struct DeletingLifecycleState {
    #[prost(message, optional, tag = "1")]
    pub task: Option<ScheduledTask>,
}

#[derive(Message)]
pub struct WalDeletion {
    #[prost(uint64, tag = "1")]
    pub sequence: u64,
    #[prost(message, optional, tag = "2")]
    pub metadata: Option<BatchMetadata>,
    #[prost(message, optional, tag = "3")]
    pub queued_at: Option<Timestamp>,
}

#[derive(Message)]
pub struct ScheduledTask {
    #[prost(oneof = "ScheduledTaskVariant", tags = "1, 2")]
    pub variant: Option<ScheduledTaskVariant>,
}

#[derive(Oneof)]
pub enum ScheduledTaskVariant {
    #[prost(message, tag = "1")]
    Waiting(Timestamp),
    #[prost(message, tag = "2")]
    Running(Box<TaskAssignment>),
}

#[derive(Message)]
pub struct Target {
    #[prost(bytes = "vec", tag = "1")]
    pub catalog_id: Vec<u8>,
    #[prost(bytes = "vec", tag = "2")]
    pub table_uuid: Vec<u8>,
    #[prost(enumeration = "TaskKind", tag = "3")]
    pub kind: i32,
}

#[derive(Message)]
pub struct TaskToken {
    #[prost(bytes = "vec", tag = "1")]
    pub worker_id: Vec<u8>,
    #[prost(bytes = "vec", tag = "2")]
    pub catalog_id: Vec<u8>,
    #[prost(bytes = "vec", tag = "3")]
    pub table_uuid: Vec<u8>,
    #[prost(message, optional, tag = "4")]
    pub table_ident: Option<TableIdent>,
    #[prost(bytes = "vec", tag = "5")]
    pub attempt_id: Vec<u8>,
}

#[derive(Message)]
pub struct TaskAssignment {
    #[prost(message, optional, tag = "1")]
    pub token: Option<TaskToken>,
    #[prost(message, optional, tag = "2")]
    pub eligible_at: Option<Timestamp>,
    #[prost(message, optional, tag = "3")]
    pub expires_at: Option<Timestamp>,
    #[prost(message, optional, tag = "4")]
    pub task: Option<Task>,
}

#[derive(Message)]
pub struct ReconciliationPlan {
    #[prost(bytes = "vec", tag = "1")]
    pub id: Vec<u8>,
    #[prost(uint64, tag = "2")]
    pub base_revision: u64,
    #[prost(uint64, tag = "3")]
    pub target_revision: u64,
    #[prost(sint64, optional, tag = "4")]
    pub base_snapshot_id: Option<i64>,
}

#[derive(Message)]
pub struct VersionedDataFile {
    #[prost(message, optional, tag = "1")]
    pub metadata: Option<DataFileMetadata>,
    #[prost(sint32, tag = "2")]
    pub schema_id: i32,
    #[prost(uint64, tag = "3")]
    pub added_revision: u64,
    #[prost(uint64, optional, tag = "4")]
    pub removed_revision: Option<u64>,
}

#[derive(Message)]
pub struct VersionedDeletionVector {
    #[prost(message, optional, tag = "1")]
    pub metadata: Option<DeletionVectorMetadata>,
    #[prost(uint64, tag = "2")]
    pub added_revision: u64,
    #[prost(uint64, optional, tag = "3")]
    pub removed_revision: Option<u64>,
}

#[derive(Message)]
pub struct IndexDelta {
    #[prost(bytes = "vec", tag = "1")]
    pub id: Vec<u8>,
    #[prost(message, optional, tag = "2")]
    pub range: Option<WalRange>,
}

#[derive(Message)]
pub struct MaterializationReceipt {
    #[prost(message, optional, tag = "1")]
    pub token: Option<TaskToken>,
    #[prost(message, optional, tag = "2")]
    pub result: Option<MaterializationResult>,
    #[prost(message, optional, tag = "3")]
    pub completed_at: Option<Timestamp>,
}

#[derive(Message)]
pub struct WalCleanupReceipt {
    #[prost(message, optional, tag = "1")]
    pub token: Option<TaskToken>,
    #[prost(message, optional, tag = "2")]
    pub completed_at: Option<Timestamp>,
}

#[derive(Message)]
pub struct PersistedTaskFailure {
    #[prost(enumeration = "TaskFailureCode", tag = "1")]
    pub code: i32,
    #[prost(message, optional, tag = "2")]
    pub failed_at: Option<Timestamp>,
    #[prost(uint32, tag = "3")]
    pub consecutive_failures: u32,
}

#[derive(Message)]
pub struct ReceiptPruneCursor {
    #[prost(bytes = "vec", tag = "1")]
    pub key_suffix: Vec<u8>,
}

#[derive(Message)]
pub struct PreparedCommit {
    #[prost(bytes = "vec", tag = "1")]
    pub updates_json: Vec<u8>,
    #[prost(bytes = "vec", tag = "2")]
    pub requirements_json: Vec<u8>,
}

#[derive(Message)]
pub struct Task {
    #[prost(oneof = "TaskVariant", tags = "1, 2, 3, 4, 5")]
    pub variant: Option<TaskVariant>,
}

#[derive(Oneof)]
pub enum TaskVariant {
    #[prost(message, tag = "1")]
    Materialize(MaterializeTask),
    #[prost(message, tag = "2")]
    Reconcile(ReconcileTask),
    #[prost(message, tag = "3")]
    DeleteTable(()),
    #[prost(message, tag = "4")]
    GarbageCollectWal(GarbageCollectWalTask),
    #[prost(message, tag = "5")]
    RebaseIndex(RebaseIndexTask),
}

#[derive(Message)]
pub struct RebaseIndexTask {
    #[prost(uint64, tag = "1")]
    pub epoch: u64,
    #[prost(bytes = "vec", tag = "2")]
    pub rebase_id: Vec<u8>,
}

#[derive(Message)]
pub struct ExternalDataFile {
    #[prost(message, optional, tag = "1")]
    pub metadata: Option<DataFileMetadata>,
    #[prost(sint32, tag = "2")]
    pub schema_id: i32,
}

#[derive(Message)]
pub struct PendingRebase {
    #[prost(bytes = "vec", tag = "1")]
    pub id: Vec<u8>,
    #[prost(uint64, tag = "2")]
    pub base_revision: u64,
    #[prost(sint64, optional, tag = "3")]
    pub base_snapshot_id: Option<i64>,
    #[prost(sint64, tag = "4")]
    pub target_snapshot_id: i64,
    #[prost(sint32, tag = "5")]
    pub target_schema_id: i32,
    #[prost(string, repeated, tag = "6")]
    pub removed_data_files: Vec<String>,
    #[prost(message, repeated, tag = "7")]
    pub added_data_files: Vec<ExternalDataFile>,
    #[prost(message, repeated, tag = "8")]
    pub removed_delete_files: Vec<DeletionVectorMetadata>,
    #[prost(message, repeated, tag = "9")]
    pub added_delete_files: Vec<DeletionVectorMetadata>,
}

#[derive(Message)]
pub struct IndexRebaseDelta {
    #[prost(bytes = "vec", tag = "1")]
    pub id: Vec<u8>,
    #[prost(uint64, tag = "2")]
    pub seq: u64,
    #[prost(uint64, tag = "3")]
    pub applied_through: u64,
}

#[derive(Message)]
pub struct MaterializeTask {
    #[prost(uint64, tag = "1")]
    pub epoch: u64,
    #[prost(message, optional, tag = "2")]
    pub range: Option<WalRange>,
    #[prost(sint32, tag = "3")]
    pub schema_id: i32,
}

#[derive(Message)]
pub struct ReconcileTask {
    #[prost(message, optional, tag = "1")]
    pub plan: Option<ReconciliationPlan>,
    #[prost(bool, tag = "2")]
    pub has_deletion_vectors: bool,
}

#[derive(Message)]
pub struct DataFileRevision {
    #[prost(string, tag = "1")]
    pub path: String,
}

#[derive(Message)]
pub struct DeletionVectorRevision {
    #[prost(string, tag = "1")]
    pub target_file: String,
    #[prost(uint64, tag = "2")]
    pub added_revision: u64,
}

#[derive(Message)]
pub struct GarbageCollectWalTask {
    #[prost(message, repeated, tag = "1")]
    pub batches: Vec<WalDeletion>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Enumeration)]
#[repr(i32)]
pub enum TaskKind {
    Unspecified = 0,
    Materialize = 1,
    Reconcile = 2,
    DeleteTable = 3,
    GarbageCollectWal = 4,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Enumeration)]
#[repr(i32)]
pub enum TaskFailureCode {
    Unspecified = 0,
    ReconciliationConflict = 1,
    TableNotFound = 2,
    CatalogNotFound = 3,
    TableUuidMismatch = 4,
    SchemaNotFound = 5,
    UnsupportedReconciliation = 6,
    CatalogError = 7,
    StorageError = 8,
    MaterializationError = 9,
    LeaseExpired = 10,
    InternalError = 11,
}
