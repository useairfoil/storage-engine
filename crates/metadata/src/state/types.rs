use chrono::{DateTime, TimeDelta, Utc};
use iceberg::TableIdent;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{
    AcceptedIndexDelta, CatalogId, Error, IndexDelta, IndexRebaseDelta, ReconciliationPlan, Result,
    TaskAssignment, TaskFailureCode,
};

pub const CHECKPOINT_INTERVAL_PROPERTY: &str = "airfoil.checkpoint.interval-sec";

pub(crate) const DEFAULT_CHECKPOINT_INTERVAL_SEC: u64 = 60;

pub(super) const RECONCILIATION_DELAY: TimeDelta = TimeDelta::seconds(5);
pub(super) const WAL_CLEANUP_DELAY: TimeDelta = TimeDelta::seconds(60);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableState {
    pub table_ident: TableIdent,
    pub checkpoint_interval_sec: u64,
    pub materialized_next: u64,
    pub desired_revision: u64,
    pub reconciled_revision: u64,
    pub reconciled_snapshot_id: Option<i64>,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub index_rebase_seq: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_index_delta: Option<AcceptedIndexDelta>,
    pub lifecycle: LifecycleState,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum LifecycleState {
    Active {
        ingestion: IngestionState,
        wal_cleanup: Option<ScheduledTask>,
    },
    Halted {
        suspended: SuspendedWork,
        wal_cleanup: Option<ScheduledTask>,
    },
    Deleting {
        task: ScheduledTask,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum IngestionState {
    Normal {
        materialization: Option<ScheduledTask>,
        reconciliation: ReconciliationState,
    },
    Rebasing {
        rebase_id: Uuid,
        task: ScheduledTask,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum ReconciliationState {
    Idle,
    Waiting {
        eligible_at: DateTime<Utc>,
    },
    Planned {
        plan: ReconciliationPlan,
        task: ScheduledTask,
    },
    Prepared {
        plan: ReconciliationPlan,
        task: ScheduledTask,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum SuspendedWork {
    None,
    Reconciliation {
        plan: ReconciliationPlan,
        prepared: bool,
    },
    Rebase {
        rebase_id: Uuid,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum ScheduledTask {
    Waiting { eligible_at: DateTime<Utc> },
    Running { assignment: Box<TaskAssignment> },
}

#[derive(Clone, Serialize)]
pub(crate) struct Target {
    pub(crate) catalog_id: CatalogId,
    pub(crate) table_uuid: Uuid,
    pub(crate) kind: TaskKind,
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize)]
pub(crate) enum TaskKind {
    Materialize,
    Reconcile,
    DeleteTable,
    GarbageCollectWal,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct PersistedTaskFailure {
    pub(crate) code: TaskFailureCode,
    pub(crate) failed_at: DateTime<Utc>,
    pub(crate) consecutive_failures: u32,
}

pub(crate) struct ClaimInspection {
    pub(crate) lane: ClaimedLane,
    pub(crate) eligible_at: DateTime<Utc>,
    pub(crate) expired_at: Option<DateTime<Utc>>,
}

pub(crate) enum ClaimedLane {
    Materialize,
    RebaseIndex { rebase_id: Uuid },
    Reconcile { plan: ReconciliationPlan },
    GarbageCollectWal,
    DeleteTable,
}

pub(crate) struct MaterializationCompletion {
    pub(crate) materialized_next: u64,
    pub(crate) desired_revision: u64,
    pub(crate) index_delta: Option<IndexDelta>,
    pub(crate) next_sequence: u64,
    pub(crate) capped: bool,
}

pub(crate) struct RebaseCompletion {
    pub(crate) rebase_id: Uuid,
    pub(crate) target_snapshot_id: i64,
    pub(crate) desired_revision: u64,
    pub(crate) rebase_delta: IndexRebaseDelta,
    pub(crate) next_sequence: u64,
}

pub(crate) enum PrepareCommitOutcome {
    NewlyPrepared,
    AlreadyPrepared,
}

impl TableState {
    /// Creates initial active state for a newly resolved table.
    pub(crate) fn new(table_ident: TableIdent) -> Self {
        Self {
            table_ident,
            checkpoint_interval_sec: DEFAULT_CHECKPOINT_INTERVAL_SEC,
            materialized_next: 0,
            desired_revision: 0,
            reconciled_revision: 0,
            reconciled_snapshot_id: None,
            index_rebase_seq: 0,
            last_index_delta: None,
            lifecycle: LifecycleState::Active {
                ingestion: IngestionState::Normal {
                    materialization: None,
                    reconciliation: ReconciliationState::Idle,
                },
                wal_cleanup: None,
            },
        }
    }

    /// Returns whether the table is currently halted.
    pub fn is_halted(&self) -> bool {
        matches!(self.lifecycle, LifecycleState::Halted { .. })
    }

    /// Returns whether the table is marked for deletion.
    pub fn is_deleting(&self) -> bool {
        matches!(self.lifecycle, LifecycleState::Deleting { .. })
    }

    /// Returns the active or suspended rebase identifier, if any.
    pub fn pending_rebase(&self) -> Option<Uuid> {
        match &self.lifecycle {
            LifecycleState::Active {
                ingestion: IngestionState::Rebasing { rebase_id, .. },
                ..
            }
            | LifecycleState::Halted {
                suspended: SuspendedWork::Rebase { rebase_id },
                ..
            } => Some(*rebase_id),
            _ => None,
        }
    }

    /// Returns the pinned active or suspended reconciliation plan, if any.
    pub fn reconciliation_plan(&self) -> Option<&ReconciliationPlan> {
        match &self.lifecycle {
            LifecycleState::Active {
                ingestion:
                    IngestionState::Normal {
                        reconciliation:
                            ReconciliationState::Planned { plan, .. }
                            | ReconciliationState::Prepared { plan, .. },
                        ..
                    },
                ..
            }
            | LifecycleState::Halted {
                suspended: SuspendedWork::Reconciliation { plan, .. },
                ..
            } => Some(plan),
            _ => None,
        }
    }

    /// Returns the scheduled WAL cleanup task when present.
    pub fn wal_cleanup(&self) -> Option<&ScheduledTask> {
        match &self.lifecycle {
            LifecycleState::Active { wal_cleanup, .. }
            | LifecycleState::Halted { wal_cleanup, .. } => wal_cleanup.as_ref(),
            LifecycleState::Deleting { .. } => None,
        }
    }

    /// Computes the next checkpoint eligibility timestamp from the configured interval.
    pub(crate) fn checkpoint_eligible_at(&self, now: DateTime<Utc>) -> Result<DateTime<Utc>> {
        i64::try_from(self.checkpoint_interval_sec)
            .ok()
            .and_then(TimeDelta::try_seconds)
            .and_then(|interval| now.checked_add_signed(interval))
            .ok_or_else(|| {
                Error::InvalidCheckpointInterval(self.checkpoint_interval_sec.to_string())
            })
    }
}

impl ReconciliationState {
    /// Returns the ReadyWorkKey timestamp when reconciliation is scheduled or running.
    pub fn ready_at(&self) -> Option<DateTime<Utc>> {
        match self {
            Self::Idle => None,
            Self::Waiting { eligible_at } => Some(*eligible_at),
            Self::Planned { task, .. } | Self::Prepared { task, .. } => Some(task.ready_at()),
        }
    }

    /// Returns the active worker assignment when reconciliation is running.
    pub fn assignment(&self) -> Option<&TaskAssignment> {
        match self {
            Self::Idle | Self::Waiting { .. } => None,
            Self::Planned { task, .. } | Self::Prepared { task, .. } => task.assignment(),
        }
    }

    /// Returns the pinned reconciliation plan when planned or prepared.
    pub fn plan(&self) -> Option<&ReconciliationPlan> {
        match self {
            Self::Idle | Self::Waiting { .. } => None,
            Self::Planned { plan, .. } | Self::Prepared { plan, .. } => Some(plan),
        }
    }
}

impl ScheduledTask {
    /// Returns the timestamp at which this task is eligible in the ready-work index.
    pub fn ready_at(&self) -> DateTime<Utc> {
        match self {
            Self::Waiting { eligible_at } => *eligible_at,
            Self::Running { assignment } => assignment.expires_at,
        }
    }

    /// Returns the active worker assignment when running.
    pub fn assignment(&self) -> Option<&TaskAssignment> {
        match self {
            Self::Waiting { .. } => None,
            Self::Running { assignment } => Some(assignment.as_ref()),
        }
    }
}

impl TaskKind {
    pub(crate) const ALL: [Self; 4] = [
        Self::Materialize,
        Self::Reconcile,
        Self::DeleteTable,
        Self::GarbageCollectWal,
    ];

    /// Returns the persisted key tag for this task kind (append-only; never renumber or reuse).
    pub(crate) fn tag(self) -> u8 {
        match self {
            Self::Materialize => 0,
            Self::Reconcile => 1,
            Self::DeleteTable => 2,
            Self::GarbageCollectWal => 3,
        }
    }
}

fn is_zero(value: &u64) -> bool {
    *value == 0
}
