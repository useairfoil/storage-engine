//! Metadata values use protobuf (`prost`) persistence schemas.
//! Only Iceberg's external commit payloads are stored as JSON inside protobuf byte fields.

use bytes::Bytes;
use chrono::{DateTime, Utc};
use iceberg::{NamespaceIdent, TableIdent};
use serde::Serialize;
use ulid::Ulid;
use uuid::Uuid;

use super::pb;
pub(crate) use crate::wire::{FormatVersionValue, ProtoValue};
use crate::{
    AcceptedIndexDelta, BatchMetadata, CatalogId, DataFileMetadata, DeletionVectorMetadata,
    ExternalDataFile, IndexDelta, IndexRebaseDelta, IngestionState, LifecycleState,
    MaterializationResult, PendingRebase, PreparedCommit, ReconciliationPlan, ReconciliationState,
    Result, ScheduledTask, SuspendedWork, TableState, Task, TaskAssignment, TaskFailureCode,
    TaskToken, VersionedDataFile, VersionedDeletionVector, WalDeletion, WalRange,
    state::{PersistedTaskFailure, Target, TaskKind},
    tasks::{MaterializationReceipt, WalCleanupReceipt},
    wire::{decode_proto, decode_ulid, decode_uuid, encode_proto},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct CatalogValue {
    pub secret_id: Ulid,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize)]
pub(crate) struct WalStateValue {
    pub next_sequence: u64,
    pub materializer_epoch: u64,
    pub pending_batches: u64,
    pub pending_bytes: u64,
    pub pending_deletion_batches: u64,
    pub pending_deletion_bytes: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_worker_id: Option<Uuid>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct DataFileRevisionValue {
    pub path: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct DeletionVectorRevisionValue {
    pub target_file: String,
    pub added_revision: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ReceiptPruneCursorValue {
    pub key_suffix: Bytes,
}

/// Encodes a metadata value in its protobuf persistence format.
pub(crate) fn encode<T: ProtoValue>(value: &T) -> Bytes {
    encode_proto(value)
}

/// Decodes a metadata value from its protobuf persistence format.
pub(crate) fn decode<T: ProtoValue>(bytes: &[u8]) -> Result<T> {
    Ok(decode_proto(bytes)?)
}

impl ProtoValue for PreparedCommit {
    type Proto = pb::PreparedCommit;

    fn to_proto(&self) -> Self::Proto {
        pb::PreparedCommit {
            // PANIC: Iceberg TableUpdate and TableRequirement values always serialize to valid JSON.
            updates_json: serde_json::to_vec(&self.updates).expect("serialize prepared updates"),
            // PANIC: Iceberg TableUpdate and TableRequirement values always serialize to valid JSON.
            requirements_json: serde_json::to_vec(&self.requirements)
                .expect("serialize prepared requirements"),
        }
    }

    fn from_proto(proto: Self::Proto) -> Result<Self, &'static str> {
        Ok(Self {
            updates: serde_json::from_slice(&proto.updates_json)
                .map_err(|_| "invalid prepared commit")?,
            requirements: serde_json::from_slice(&proto.requirements_json)
                .map_err(|_| "invalid prepared commit")?,
        })
    }
}

impl ProtoValue for CatalogValue {
    type Proto = pb::CatalogValue;

    fn to_proto(&self) -> Self::Proto {
        pb::CatalogValue {
            secret_id: self.secret_id.to_bytes().to_vec(),
        }
    }

    fn from_proto(proto: Self::Proto) -> Result<Self, &'static str> {
        Ok(Self {
            secret_id: decode_ulid(&proto.secret_id)?,
        })
    }
}

impl ProtoValue for WalStateValue {
    type Proto = pb::WalStateValue;

    fn to_proto(&self) -> Self::Proto {
        pb::WalStateValue {
            next_sequence: self.next_sequence,
            materializer_epoch: self.materializer_epoch,
            pending_batches: self.pending_batches,
            pending_bytes: self.pending_bytes,
            pending_deletion_batches: self.pending_deletion_batches,
            pending_deletion_bytes: self.pending_deletion_bytes,
            last_worker_id: self.last_worker_id.map(|id| id.as_bytes().to_vec()),
        }
    }

    fn from_proto(proto: Self::Proto) -> Result<Self, &'static str> {
        Ok(Self {
            next_sequence: proto.next_sequence,
            materializer_epoch: proto.materializer_epoch,
            pending_batches: proto.pending_batches,
            pending_bytes: proto.pending_bytes,
            pending_deletion_batches: proto.pending_deletion_batches,
            pending_deletion_bytes: proto.pending_deletion_bytes,
            last_worker_id: proto
                .last_worker_id
                .as_deref()
                .map(decode_uuid)
                .transpose()?,
        })
    }
}

impl ProtoValue for DataFileRevisionValue {
    type Proto = pb::DataFileRevision;

    fn to_proto(&self) -> Self::Proto {
        pb::DataFileRevision {
            path: self.path.clone(),
        }
    }

    fn from_proto(proto: Self::Proto) -> Result<Self, &'static str> {
        Ok(Self { path: proto.path })
    }
}

impl ProtoValue for DeletionVectorRevisionValue {
    type Proto = pb::DeletionVectorRevision;

    fn to_proto(&self) -> Self::Proto {
        pb::DeletionVectorRevision {
            target_file: self.target_file.clone(),
            added_revision: self.added_revision,
        }
    }

    fn from_proto(proto: Self::Proto) -> Result<Self, &'static str> {
        Ok(Self {
            target_file: proto.target_file,
            added_revision: proto.added_revision,
        })
    }
}

impl ProtoValue for ReceiptPruneCursorValue {
    type Proto = pb::ReceiptPruneCursor;

    fn to_proto(&self) -> Self::Proto {
        pb::ReceiptPruneCursor {
            key_suffix: self.key_suffix.to_vec(),
        }
    }

    fn from_proto(proto: Self::Proto) -> Result<Self, &'static str> {
        Ok(Self {
            key_suffix: Bytes::from(proto.key_suffix),
        })
    }
}

impl ProtoValue for BatchMetadata {
    type Proto = pb::BatchMetadata;

    fn to_proto(&self) -> Self::Proto {
        pb::BatchMetadata {
            schema_id: self.schema_id,
            timestamp: Some(to_timestamp(self.timestamp)),
            wal_size_bytes: self.wal_size_bytes,
            location: self.location.clone(),
        }
    }

    fn from_proto(proto: Self::Proto) -> Result<Self, &'static str> {
        Ok(Self {
            schema_id: proto.schema_id,
            timestamp: require_timestamp(proto.timestamp)?,
            wal_size_bytes: proto.wal_size_bytes,
            location: proto.location,
        })
    }
}

impl ProtoValue for TableState {
    type Proto = pb::TableState;

    fn to_proto(&self) -> Self::Proto {
        pb::TableState {
            table_ident: Some(to_table_ident(&self.table_ident)),
            checkpoint_interval_sec: self.checkpoint_interval_sec,
            materialized_next: self.materialized_next,
            desired_revision: self.desired_revision,
            reconciled_revision: self.reconciled_revision,
            reconciled_snapshot_id: self.reconciled_snapshot_id,
            index_rebase_seq: self.index_rebase_seq,
            last_index_delta: self.last_index_delta.as_ref().map(ProtoValue::to_proto),
            lifecycle: Some(to_lifecycle_state(&self.lifecycle)),
        }
    }

    fn from_proto(proto: Self::Proto) -> Result<Self, &'static str> {
        Ok(Self {
            table_ident: require_table_ident(proto.table_ident)?,
            checkpoint_interval_sec: proto.checkpoint_interval_sec,
            materialized_next: proto.materialized_next,
            desired_revision: proto.desired_revision,
            reconciled_revision: proto.reconciled_revision,
            reconciled_snapshot_id: proto.reconciled_snapshot_id,
            index_rebase_seq: proto.index_rebase_seq,
            last_index_delta: proto
                .last_index_delta
                .map(ProtoValue::from_proto)
                .transpose()?,
            lifecycle: from_lifecycle_state(
                proto.lifecycle.ok_or("missing table lifecycle state")?,
            )?,
        })
    }
}

impl ProtoValue for WalDeletion {
    type Proto = pb::WalDeletion;

    fn to_proto(&self) -> Self::Proto {
        pb::WalDeletion {
            sequence: self.sequence,
            metadata: Some(self.metadata.to_proto()),
            queued_at: Some(to_timestamp(self.queued_at)),
        }
    }

    fn from_proto(proto: Self::Proto) -> Result<Self, &'static str> {
        Ok(Self {
            sequence: proto.sequence,
            metadata: BatchMetadata::from_proto(proto.metadata.ok_or("missing batch metadata")?)?,
            queued_at: require_timestamp(proto.queued_at)?,
        })
    }
}

impl ProtoValue for ScheduledTask {
    type Proto = pb::ScheduledTask;

    fn to_proto(&self) -> Self::Proto {
        let variant = match self {
            Self::Waiting { eligible_at } => {
                pb::ScheduledTaskVariant::Waiting(to_timestamp(*eligible_at))
            }
            Self::Running { assignment } => {
                pb::ScheduledTaskVariant::Running(Box::new(assignment.to_proto()))
            }
        };

        pb::ScheduledTask {
            variant: Some(variant),
        }
    }

    fn from_proto(proto: Self::Proto) -> Result<Self, &'static str> {
        match proto.variant.ok_or("missing scheduled task variant")? {
            pb::ScheduledTaskVariant::Waiting(eligible_at) => Ok(Self::Waiting {
                eligible_at: from_timestamp(eligible_at)?,
            }),
            pb::ScheduledTaskVariant::Running(assignment) => Ok(Self::Running {
                assignment: Box::new(TaskAssignment::from_proto(*assignment)?),
            }),
        }
    }
}

impl ProtoValue for ReconciliationState {
    type Proto = pb::ReconciliationState;

    fn to_proto(&self) -> Self::Proto {
        let variant = match self {
            Self::Idle => pb::ReconciliationStateVariant::Idle(()),
            Self::Waiting { eligible_at } => {
                pb::ReconciliationStateVariant::Waiting(to_timestamp(*eligible_at))
            }
            Self::Planned { plan, task } => {
                pb::ReconciliationStateVariant::Planned(pb::PlannedReconciliationState {
                    plan: Some(plan.to_proto()),
                    task: Some(task.to_proto()),
                })
            }
            Self::Prepared { plan, task } => {
                pb::ReconciliationStateVariant::Prepared(pb::PreparedReconciliationState {
                    plan: Some(plan.to_proto()),
                    task: Some(task.to_proto()),
                })
            }
        };

        pb::ReconciliationState {
            variant: Some(variant),
        }
    }

    fn from_proto(proto: Self::Proto) -> Result<Self, &'static str> {
        match proto.variant.ok_or("missing reconciliation state")? {
            pb::ReconciliationStateVariant::Idle(()) => Ok(Self::Idle),
            pb::ReconciliationStateVariant::Waiting(eligible_at) => Ok(Self::Waiting {
                eligible_at: from_timestamp(eligible_at)?,
            }),
            pb::ReconciliationStateVariant::Planned(planned) => Ok(Self::Planned {
                plan: ReconciliationPlan::from_proto(
                    planned.plan.ok_or("missing reconciliation plan")?,
                )?,
                task: ScheduledTask::from_proto(
                    planned.task.ok_or("missing reconciliation task")?,
                )?,
            }),
            pb::ReconciliationStateVariant::Prepared(prepared) => Ok(Self::Prepared {
                plan: ReconciliationPlan::from_proto(
                    prepared.plan.ok_or("missing reconciliation plan")?,
                )?,
                task: ScheduledTask::from_proto(
                    prepared.task.ok_or("missing reconciliation task")?,
                )?,
            }),
        }
    }
}

impl ProtoValue for Target {
    type Proto = pb::Target;

    fn to_proto(&self) -> Self::Proto {
        pb::Target {
            catalog_id: self.catalog_id.as_uuid().as_bytes().to_vec(),
            table_uuid: self.table_uuid.as_bytes().to_vec(),
            kind: to_task_kind(self.kind) as i32,
        }
    }

    fn from_proto(proto: Self::Proto) -> Result<Self, &'static str> {
        Ok(Self {
            catalog_id: CatalogId::from(decode_uuid(&proto.catalog_id)?),
            table_uuid: decode_uuid(&proto.table_uuid)?,
            kind: from_task_kind(proto.kind)?,
        })
    }
}

impl ProtoValue for TaskToken {
    type Proto = pb::TaskToken;

    fn to_proto(&self) -> Self::Proto {
        pb::TaskToken {
            worker_id: self.worker_id.as_bytes().to_vec(),
            catalog_id: self.catalog_id.as_uuid().as_bytes().to_vec(),
            table_uuid: self.table_uuid.as_bytes().to_vec(),
            table_ident: Some(to_table_ident(&self.table_ident)),
            attempt_id: self.attempt_id.as_bytes().to_vec(),
        }
    }

    fn from_proto(proto: Self::Proto) -> Result<Self, &'static str> {
        Ok(Self {
            worker_id: decode_uuid(&proto.worker_id)?,
            catalog_id: CatalogId::from(decode_uuid(&proto.catalog_id)?),
            table_uuid: decode_uuid(&proto.table_uuid)?,
            table_ident: require_table_ident(proto.table_ident)?,
            attempt_id: decode_uuid(&proto.attempt_id)?,
        })
    }
}

impl ProtoValue for TaskAssignment {
    type Proto = pb::TaskAssignment;

    fn to_proto(&self) -> Self::Proto {
        pb::TaskAssignment {
            token: Some(self.token.to_proto()),
            eligible_at: self.eligible_at.map(to_timestamp),
            expires_at: Some(to_timestamp(self.expires_at)),
            task: Some(self.task.to_proto()),
        }
    }

    fn from_proto(proto: Self::Proto) -> Result<Self, &'static str> {
        Ok(Self {
            token: TaskToken::from_proto(proto.token.ok_or("missing task token")?)?,
            eligible_at: proto.eligible_at.map(from_timestamp).transpose()?,
            expires_at: require_timestamp(proto.expires_at)?,
            task: Task::from_proto(proto.task.ok_or("missing task")?)?,
        })
    }
}

impl ProtoValue for ReconciliationPlan {
    type Proto = pb::ReconciliationPlan;

    fn to_proto(&self) -> Self::Proto {
        pb::ReconciliationPlan {
            id: self.id.as_bytes().to_vec(),
            base_revision: self.base_revision,
            target_revision: self.target_revision,
            base_snapshot_id: self.base_snapshot_id,
        }
    }

    fn from_proto(proto: Self::Proto) -> Result<Self, &'static str> {
        Ok(Self {
            id: decode_uuid(&proto.id)?,
            base_revision: proto.base_revision,
            target_revision: proto.target_revision,
            base_snapshot_id: proto.base_snapshot_id,
        })
    }
}

impl ProtoValue for VersionedDataFile {
    type Proto = pb::VersionedDataFile;

    fn to_proto(&self) -> Self::Proto {
        pb::VersionedDataFile {
            metadata: Some(self.metadata.to_proto()),
            schema_id: self.schema_id,
            added_revision: self.added_revision,
            removed_revision: self.removed_revision,
        }
    }

    fn from_proto(proto: Self::Proto) -> Result<Self, &'static str> {
        Ok(Self {
            metadata: DataFileMetadata::from_proto(
                proto.metadata.ok_or("missing data file metadata")?,
            )?,
            schema_id: proto.schema_id,
            added_revision: proto.added_revision,
            removed_revision: proto.removed_revision,
        })
    }
}

impl ProtoValue for VersionedDeletionVector {
    type Proto = pb::VersionedDeletionVector;

    fn to_proto(&self) -> Self::Proto {
        pb::VersionedDeletionVector {
            metadata: Some(self.metadata.to_proto()),
            added_revision: self.added_revision,
            removed_revision: self.removed_revision,
        }
    }

    fn from_proto(proto: Self::Proto) -> Result<Self, &'static str> {
        Ok(Self {
            metadata: DeletionVectorMetadata::from_proto(
                proto.metadata.ok_or("missing deletion vector metadata")?,
            )?,
            added_revision: proto.added_revision,
            removed_revision: proto.removed_revision,
        })
    }
}

impl ProtoValue for IndexDelta {
    type Proto = pb::IndexDelta;

    fn to_proto(&self) -> Self::Proto {
        pb::IndexDelta {
            id: self.id.as_bytes().to_vec(),
            range: Some(self.range.to_proto()),
        }
    }

    fn from_proto(proto: Self::Proto) -> Result<Self, &'static str> {
        Ok(Self {
            id: decode_uuid(&proto.id)?,
            range: WalRange::from_proto(proto.range.ok_or("missing WAL range")?)?,
        })
    }
}

impl ProtoValue for MaterializationReceipt {
    type Proto = pb::MaterializationReceipt;

    fn to_proto(&self) -> Self::Proto {
        pb::MaterializationReceipt {
            token: Some(self.token.to_proto()),
            result: Some(self.result.to_proto()),
            completed_at: Some(to_timestamp(self.completed_at)),
        }
    }

    fn from_proto(proto: Self::Proto) -> Result<Self, &'static str> {
        Ok(Self {
            token: TaskToken::from_proto(proto.token.ok_or("missing task token")?)?,
            result: MaterializationResult::from_proto(
                proto.result.ok_or("missing materialization result")?,
            )?,
            completed_at: require_timestamp(proto.completed_at)?,
        })
    }
}

impl ProtoValue for WalCleanupReceipt {
    type Proto = pb::WalCleanupReceipt;

    fn to_proto(&self) -> Self::Proto {
        pb::WalCleanupReceipt {
            token: Some(self.token.to_proto()),
            completed_at: Some(to_timestamp(self.completed_at)),
        }
    }

    fn from_proto(proto: Self::Proto) -> Result<Self, &'static str> {
        Ok(Self {
            token: TaskToken::from_proto(proto.token.ok_or("missing task token")?)?,
            completed_at: require_timestamp(proto.completed_at)?,
        })
    }
}

impl ProtoValue for PersistedTaskFailure {
    type Proto = pb::PersistedTaskFailure;

    fn to_proto(&self) -> Self::Proto {
        pb::PersistedTaskFailure {
            code: to_task_failure_code(self.code) as i32,
            failed_at: Some(to_timestamp(self.failed_at)),
            consecutive_failures: self.consecutive_failures,
        }
    }

    fn from_proto(proto: Self::Proto) -> Result<Self, &'static str> {
        Ok(Self {
            code: from_task_failure_code(proto.code)?,
            failed_at: require_timestamp(proto.failed_at)?,
            consecutive_failures: proto.consecutive_failures,
        })
    }
}

impl ProtoValue for Task {
    type Proto = pb::Task;

    fn to_proto(&self) -> Self::Proto {
        let variant = match self {
            Self::Materialize {
                epoch,
                range,
                schema_id,
            } => pb::TaskVariant::Materialize(pb::MaterializeTask {
                epoch: *epoch,
                range: Some(range.to_proto()),
                schema_id: *schema_id,
            }),
            Self::Reconcile {
                plan,
                has_deletion_vectors,
            } => pb::TaskVariant::Reconcile(pb::ReconcileTask {
                plan: Some(plan.to_proto()),
                has_deletion_vectors: *has_deletion_vectors,
            }),
            Self::DeleteTable => pb::TaskVariant::DeleteTable(()),
            Self::GarbageCollectWal { batches } => {
                pb::TaskVariant::GarbageCollectWal(pb::GarbageCollectWalTask {
                    batches: batches.iter().map(ProtoValue::to_proto).collect(),
                })
            }
            Self::RebaseIndex { epoch, rebase_id } => {
                pb::TaskVariant::RebaseIndex(pb::RebaseIndexTask {
                    epoch: *epoch,
                    rebase_id: rebase_id.as_bytes().to_vec(),
                })
            }
        };

        pb::Task {
            variant: Some(variant),
        }
    }

    fn from_proto(proto: Self::Proto) -> Result<Self, &'static str> {
        match proto.variant {
            Some(pb::TaskVariant::Materialize(task)) => Ok(Self::Materialize {
                epoch: task.epoch,
                range: WalRange::from_proto(task.range.ok_or("missing WAL range")?)?,
                schema_id: task.schema_id,
            }),
            Some(pb::TaskVariant::Reconcile(task)) => Ok(Self::Reconcile {
                plan: ReconciliationPlan::from_proto(
                    task.plan.ok_or("missing reconciliation plan")?,
                )?,
                has_deletion_vectors: task.has_deletion_vectors,
            }),
            Some(pb::TaskVariant::DeleteTable(())) => Ok(Self::DeleteTable),
            Some(pb::TaskVariant::GarbageCollectWal(task)) => Ok(Self::GarbageCollectWal {
                batches: task
                    .batches
                    .into_iter()
                    .map(ProtoValue::from_proto)
                    .collect::<Result<_, _>>()?,
            }),
            Some(pb::TaskVariant::RebaseIndex(task)) => Ok(Self::RebaseIndex {
                epoch: task.epoch,
                rebase_id: decode_uuid(&task.rebase_id)?,
            }),
            None => Err("missing task variant"),
        }
    }
}

impl ProtoValue for ExternalDataFile {
    type Proto = pb::ExternalDataFile;

    fn to_proto(&self) -> Self::Proto {
        pb::ExternalDataFile {
            metadata: Some(self.metadata.to_proto()),
            schema_id: self.schema_id,
        }
    }

    fn from_proto(proto: Self::Proto) -> Result<Self, &'static str> {
        Ok(Self {
            metadata: DataFileMetadata::from_proto(
                proto.metadata.ok_or("missing data file metadata")?,
            )?,
            schema_id: proto.schema_id,
        })
    }
}

impl ProtoValue for PendingRebase {
    type Proto = pb::PendingRebase;

    fn to_proto(&self) -> Self::Proto {
        pb::PendingRebase {
            id: self.id.as_bytes().to_vec(),
            base_revision: self.base_revision,
            base_snapshot_id: self.base_snapshot_id,
            target_snapshot_id: self.target_snapshot_id,
            target_schema_id: self.target_schema_id,
            removed_data_files: self.removed_data_files.clone(),
            added_data_files: self
                .added_data_files
                .iter()
                .map(ProtoValue::to_proto)
                .collect(),
            removed_delete_files: self
                .removed_delete_files
                .iter()
                .map(ProtoValue::to_proto)
                .collect(),
            added_delete_files: self
                .added_delete_files
                .iter()
                .map(ProtoValue::to_proto)
                .collect(),
        }
    }

    fn from_proto(proto: Self::Proto) -> Result<Self, &'static str> {
        Ok(Self {
            id: decode_uuid(&proto.id)?,
            base_revision: proto.base_revision,
            base_snapshot_id: proto.base_snapshot_id,
            target_snapshot_id: proto.target_snapshot_id,
            target_schema_id: proto.target_schema_id,
            removed_data_files: proto.removed_data_files,
            added_data_files: proto
                .added_data_files
                .into_iter()
                .map(ProtoValue::from_proto)
                .collect::<Result<_, _>>()?,
            removed_delete_files: proto
                .removed_delete_files
                .into_iter()
                .map(ProtoValue::from_proto)
                .collect::<Result<_, _>>()?,
            added_delete_files: proto
                .added_delete_files
                .into_iter()
                .map(ProtoValue::from_proto)
                .collect::<Result<_, _>>()?,
        })
    }
}

impl ProtoValue for IndexRebaseDelta {
    type Proto = pb::IndexRebaseDelta;

    fn to_proto(&self) -> Self::Proto {
        pb::IndexRebaseDelta {
            id: self.id.as_bytes().to_vec(),
            seq: self.seq,
            applied_through: self.applied_through,
        }
    }

    fn from_proto(proto: Self::Proto) -> Result<Self, &'static str> {
        Ok(Self {
            id: decode_uuid(&proto.id)?,
            seq: proto.seq,
            applied_through: proto.applied_through,
        })
    }
}

impl ProtoValue for AcceptedIndexDelta {
    type Proto = pb::AcceptedIndexDelta;

    fn to_proto(&self) -> Self::Proto {
        let variant = match self {
            Self::Materialize(delta) => {
                pb::AcceptedIndexDeltaVariant::Materialize(delta.to_proto())
            }
            Self::Rebase(delta) => pb::AcceptedIndexDeltaVariant::Rebase(delta.to_proto()),
        };

        pb::AcceptedIndexDelta {
            variant: Some(variant),
        }
    }

    fn from_proto(proto: Self::Proto) -> Result<Self, &'static str> {
        match proto
            .variant
            .ok_or("missing accepted index delta variant")?
        {
            pb::AcceptedIndexDeltaVariant::Materialize(delta) => {
                Ok(Self::Materialize(IndexDelta::from_proto(delta)?))
            }
            pb::AcceptedIndexDeltaVariant::Rebase(delta) => {
                Ok(Self::Rebase(IndexRebaseDelta::from_proto(delta)?))
            }
        }
    }
}

fn to_lifecycle_state(state: &LifecycleState) -> pb::LifecycleStateVariant {
    match state {
        LifecycleState::Active {
            ingestion,
            wal_cleanup,
        } => pb::LifecycleStateVariant::Active(pb::ActiveLifecycleState {
            ingestion: Some(to_ingestion_state(ingestion)),
            wal_cleanup: wal_cleanup.as_ref().map(ProtoValue::to_proto),
        }),
        LifecycleState::Halted {
            suspended,
            wal_cleanup,
        } => pb::LifecycleStateVariant::Halted(pb::HaltedLifecycleState {
            suspended: Some(to_suspended_work(suspended)),
            wal_cleanup: wal_cleanup.as_ref().map(ProtoValue::to_proto),
        }),
        LifecycleState::Deleting { task } => {
            pb::LifecycleStateVariant::Deleting(pb::DeletingLifecycleState {
                task: Some(task.to_proto()),
            })
        }
    }
}

fn from_lifecycle_state(
    variant: pb::LifecycleStateVariant,
) -> Result<LifecycleState, &'static str> {
    Ok(match variant {
        pb::LifecycleStateVariant::Active(active) => LifecycleState::Active {
            ingestion: from_ingestion_state(active.ingestion.ok_or("missing ingestion state")?)?,
            wal_cleanup: active.wal_cleanup.map(ProtoValue::from_proto).transpose()?,
        },
        pb::LifecycleStateVariant::Halted(halted) => LifecycleState::Halted {
            suspended: from_suspended_work(halted.suspended.ok_or("missing suspended work")?)?,
            wal_cleanup: halted.wal_cleanup.map(ProtoValue::from_proto).transpose()?,
        },
        pb::LifecycleStateVariant::Deleting(deleting) => LifecycleState::Deleting {
            task: ScheduledTask::from_proto(deleting.task.ok_or("missing deletion task")?)?,
        },
    })
}

fn to_ingestion_state(state: &IngestionState) -> pb::IngestionStateVariant {
    match state {
        IngestionState::Normal {
            materialization,
            reconciliation,
        } => pb::IngestionStateVariant::Normal(pb::NormalIngestionState {
            materialization: materialization.as_ref().map(ProtoValue::to_proto),
            reconciliation: Some(reconciliation.to_proto()),
        }),
        IngestionState::Rebasing { rebase_id, task } => {
            pb::IngestionStateVariant::Rebasing(pb::RebasingIngestionState {
                rebase_id: rebase_id.as_bytes().to_vec(),
                task: Some(task.to_proto()),
            })
        }
    }
}

fn from_ingestion_state(
    variant: pb::IngestionStateVariant,
) -> Result<IngestionState, &'static str> {
    Ok(match variant {
        pb::IngestionStateVariant::Normal(normal) => IngestionState::Normal {
            materialization: normal
                .materialization
                .map(ProtoValue::from_proto)
                .transpose()?,
            reconciliation: ReconciliationState::from_proto(
                normal
                    .reconciliation
                    .ok_or("missing reconciliation state")?,
            )?,
        },
        pb::IngestionStateVariant::Rebasing(rebasing) => IngestionState::Rebasing {
            rebase_id: decode_uuid(&rebasing.rebase_id)?,
            task: ScheduledTask::from_proto(rebasing.task.ok_or("missing rebase task")?)?,
        },
    })
}

fn to_suspended_work(work: &SuspendedWork) -> pb::SuspendedWorkVariant {
    match work {
        SuspendedWork::None => pb::SuspendedWorkVariant::None(()),
        SuspendedWork::Reconciliation { plan, prepared } => {
            pb::SuspendedWorkVariant::Reconciliation(pb::SuspendedReconciliation {
                plan: Some(plan.to_proto()),
                prepared: *prepared,
            })
        }
        SuspendedWork::Rebase { rebase_id } => {
            pb::SuspendedWorkVariant::Rebase(rebase_id.as_bytes().to_vec())
        }
    }
}

fn from_suspended_work(variant: pb::SuspendedWorkVariant) -> Result<SuspendedWork, &'static str> {
    Ok(match variant {
        pb::SuspendedWorkVariant::None(()) => SuspendedWork::None,
        pb::SuspendedWorkVariant::Reconciliation(reconciliation) => SuspendedWork::Reconciliation {
            plan: ReconciliationPlan::from_proto(
                reconciliation.plan.ok_or("missing reconciliation plan")?,
            )?,
            prepared: reconciliation.prepared,
        },
        pb::SuspendedWorkVariant::Rebase(rebase_id) => SuspendedWork::Rebase {
            rebase_id: decode_uuid(&rebase_id)?,
        },
    })
}

fn to_timestamp(value: DateTime<Utc>) -> pb::Timestamp {
    pb::Timestamp {
        seconds: value.timestamp(),
        nanos: value.timestamp_subsec_nanos(),
    }
}

fn from_timestamp(proto: pb::Timestamp) -> Result<DateTime<Utc>, &'static str> {
    DateTime::from_timestamp(proto.seconds, proto.nanos).ok_or("invalid timestamp")
}

fn require_timestamp(proto: Option<pb::Timestamp>) -> Result<DateTime<Utc>, &'static str> {
    from_timestamp(proto.ok_or("missing timestamp")?)
}

fn to_table_ident(value: &TableIdent) -> pb::TableIdent {
    pb::TableIdent {
        namespace: value.namespace.as_ref().to_vec(),
        name: value.name.clone(),
    }
}

fn require_table_ident(proto: Option<pb::TableIdent>) -> Result<TableIdent, &'static str> {
    let proto = proto.ok_or("missing table ident")?;
    let namespace = NamespaceIdent::from_vec(proto.namespace).map_err(|_| "invalid namespace")?;
    Ok(TableIdent::new(namespace, proto.name))
}

fn to_task_kind(value: TaskKind) -> pb::TaskKind {
    match value {
        TaskKind::Materialize => pb::TaskKind::Materialize,
        TaskKind::Reconcile => pb::TaskKind::Reconcile,
        TaskKind::DeleteTable => pb::TaskKind::DeleteTable,
        TaskKind::GarbageCollectWal => pb::TaskKind::GarbageCollectWal,
    }
}

fn from_task_kind(value: i32) -> Result<TaskKind, &'static str> {
    match pb::TaskKind::try_from(value) {
        Ok(pb::TaskKind::Materialize) => Ok(TaskKind::Materialize),
        Ok(pb::TaskKind::Reconcile) => Ok(TaskKind::Reconcile),
        Ok(pb::TaskKind::DeleteTable) => Ok(TaskKind::DeleteTable),
        Ok(pb::TaskKind::GarbageCollectWal) => Ok(TaskKind::GarbageCollectWal),
        Ok(pb::TaskKind::Unspecified) | Err(_) => Err("invalid task kind"),
    }
}

fn to_task_failure_code(value: TaskFailureCode) -> pb::TaskFailureCode {
    match value {
        TaskFailureCode::ReconciliationConflict => pb::TaskFailureCode::ReconciliationConflict,
        TaskFailureCode::TableNotFound => pb::TaskFailureCode::TableNotFound,
        TaskFailureCode::CatalogNotFound => pb::TaskFailureCode::CatalogNotFound,
        TaskFailureCode::TableUuidMismatch => pb::TaskFailureCode::TableUuidMismatch,
        TaskFailureCode::SchemaNotFound => pb::TaskFailureCode::SchemaNotFound,
        TaskFailureCode::UnsupportedReconciliation => {
            pb::TaskFailureCode::UnsupportedReconciliation
        }
        TaskFailureCode::CatalogError => pb::TaskFailureCode::CatalogError,
        TaskFailureCode::StorageError => pb::TaskFailureCode::StorageError,
        TaskFailureCode::MaterializationError => pb::TaskFailureCode::MaterializationError,
        TaskFailureCode::LeaseExpired => pb::TaskFailureCode::LeaseExpired,
        TaskFailureCode::InternalError => pb::TaskFailureCode::InternalError,
    }
}

fn from_task_failure_code(value: i32) -> Result<TaskFailureCode, &'static str> {
    match pb::TaskFailureCode::try_from(value) {
        Ok(pb::TaskFailureCode::ReconciliationConflict) => {
            Ok(TaskFailureCode::ReconciliationConflict)
        }
        Ok(pb::TaskFailureCode::TableNotFound) => Ok(TaskFailureCode::TableNotFound),
        Ok(pb::TaskFailureCode::CatalogNotFound) => Ok(TaskFailureCode::CatalogNotFound),
        Ok(pb::TaskFailureCode::TableUuidMismatch) => Ok(TaskFailureCode::TableUuidMismatch),
        Ok(pb::TaskFailureCode::SchemaNotFound) => Ok(TaskFailureCode::SchemaNotFound),
        Ok(pb::TaskFailureCode::UnsupportedReconciliation) => {
            Ok(TaskFailureCode::UnsupportedReconciliation)
        }
        Ok(pb::TaskFailureCode::CatalogError) => Ok(TaskFailureCode::CatalogError),
        Ok(pb::TaskFailureCode::StorageError) => Ok(TaskFailureCode::StorageError),
        Ok(pb::TaskFailureCode::MaterializationError) => Ok(TaskFailureCode::MaterializationError),
        Ok(pb::TaskFailureCode::LeaseExpired) => Ok(TaskFailureCode::LeaseExpired),
        Ok(pb::TaskFailureCode::InternalError) => Ok(TaskFailureCode::InternalError),
        Ok(pb::TaskFailureCode::Unspecified) | Err(_) => Err("invalid task failure code"),
    }
}

#[cfg(test)]
mod tests {
    use prost::Message;

    use super::*;
    use crate::{Error, wire::pb as wire_pb};

    #[test]
    fn table_state_roundtrips_explicit_states() -> Result<()> {
        let ident = TableIdent::new(
            NamespaceIdent::from_vec(vec!["ns".into()]).unwrap(),
            "table".into(),
        );
        let initial = TableState::new(ident);
        let decoded: TableState = decode(&encode(&initial))?;
        assert_eq!(decoded, initial);

        let rebasing = TableState {
            checkpoint_interval_sec: 0,
            index_rebase_seq: 3,
            last_index_delta: Some(AcceptedIndexDelta::Rebase(IndexRebaseDelta {
                id: Uuid::from_u128(77),
                seq: 3,
                applied_through: 15,
            })),
            lifecycle: LifecycleState::Active {
                ingestion: IngestionState::Rebasing {
                    rebase_id: Uuid::from_u128(99),
                    task: ScheduledTask::Waiting {
                        eligible_at: DateTime::UNIX_EPOCH,
                    },
                },
                wal_cleanup: None,
            },
            ..decoded
        };
        let roundtripped: TableState = decode(&encode(&rebasing))?;
        assert_eq!(roundtripped, rebasing);
        assert_eq!(roundtripped.pending_rebase(), Some(Uuid::from_u128(99)));

        let materialized = TableState {
            last_index_delta: Some(AcceptedIndexDelta::Materialize(IndexDelta {
                id: Uuid::from_u128(66),
                range: WalRange { start: 0, end: 5 },
            })),
            ..roundtripped
        };
        assert_eq!(decode::<TableState>(&encode(&materialized))?, materialized);

        let task = Task::RebaseIndex {
            epoch: 7,
            rebase_id: Uuid::from_u128(88),
        };
        assert_eq!(decode::<Task>(&encode(&task))?, task);

        Ok(())
    }

    #[test]
    fn malformed_values_are_rejected() {
        assert!(matches!(
            decode::<FormatVersionValue>(&[]),
            Err(Error::InvalidEncoding("missing format version"))
        ));

        assert!(matches!(
            decode::<CatalogValue>(&[]),
            Err(Error::InvalidEncoding("invalid ulid"))
        ));

        assert!(matches!(
            decode::<IndexDelta>(
                &pb::IndexDelta {
                    id: vec![1, 2, 3],
                    range: Some(wire_pb::WalRange { start: 0, end: 1 }),
                }
                .encode_to_vec()
            ),
            Err(Error::InvalidEncoding("invalid uuid"))
        ));

        assert!(matches!(
            decode::<Task>(&[]),
            Err(Error::InvalidEncoding("missing task variant"))
        ));

        assert!(matches!(
            decode::<Target>(
                &pb::Target {
                    catalog_id: Uuid::from_u128(1).as_bytes().to_vec(),
                    table_uuid: Uuid::from_u128(2).as_bytes().to_vec(),
                    kind: 99,
                }
                .encode_to_vec()
            ),
            Err(Error::InvalidEncoding("invalid task kind"))
        ));

        assert!(matches!(
            decode::<PersistedTaskFailure>(
                &pb::PersistedTaskFailure {
                    code: 99,
                    failed_at: Some(to_timestamp(DateTime::UNIX_EPOCH)),
                    consecutive_failures: 1,
                }
                .encode_to_vec()
            ),
            Err(Error::InvalidEncoding("invalid task failure code"))
        ));

        assert!(matches!(
            decode::<DataFileMetadata>(
                &wire_pb::DataFileMetadata {
                    format: 0,
                    ..Default::default()
                }
                .encode_to_vec()
            ),
            Err(Error::InvalidEncoding("invalid data file format"))
        ));

        assert!(matches!(
            decode::<BatchMetadata>(
                &pb::BatchMetadata {
                    timestamp: Some(pb::Timestamp {
                        seconds: 0,
                        nanos: u32::MAX,
                    }),
                    ..Default::default()
                }
                .encode_to_vec()
            ),
            Err(Error::InvalidEncoding("invalid timestamp"))
        ));

        assert!(matches!(
            decode::<TableState>(
                &pb::TableState {
                    table_ident: Some(pb::TableIdent {
                        namespace: vec![],
                        name: "table".into(),
                    }),
                    ..Default::default()
                }
                .encode_to_vec()
            ),
            Err(Error::InvalidEncoding("invalid namespace"))
        ));

        assert!(matches!(
            decode::<PreparedCommit>(
                &pb::PreparedCommit {
                    updates_json: b"!".to_vec(),
                    requirements_json: b"[]".to_vec(),
                }
                .encode_to_vec()
            ),
            Err(Error::InvalidEncoding("invalid prepared commit"))
        ));

        assert!(matches!(
            decode::<TableState>(
                &pb::TableState {
                    table_ident: Some(pb::TableIdent {
                        namespace: vec!["ns".into()],
                        name: "table".into(),
                    }),
                    lifecycle: None,
                    ..Default::default()
                }
                .encode_to_vec()
            ),
            Err(Error::InvalidEncoding("missing table lifecycle state"))
        ));

        assert!(matches!(
            decode::<TableState>(&[0xff, 0xff]),
            Err(Error::ProtobufDecode(_))
        ));
    }
}
