use chrono::{DateTime, TimeDelta, Utc};
use iceberg::TableIdent;
use serde::{Deserialize, Serialize};
use slatedb::DbTransaction;
use uuid::Uuid;

use crate::{
    AcceptedIndexDelta, CatalogId, Error, IndexDelta, IndexRebaseDelta, PendingRebase,
    PreparedCommit, ReconciliationPlan, Result, Task, TaskAssignment, TaskFailureCode, TaskToken,
    encoding::{ReadyWorkKey, TableKey, TableRecordType, WorkerAssignmentKey, decode, encode},
    files,
};

pub const CHECKPOINT_INTERVAL_PROPERTY: &str = "airfoil.checkpoint.interval-sec";

pub(crate) const DEFAULT_CHECKPOINT_INTERVAL_SEC: u64 = 60;

const RECONCILIATION_DELAY: TimeDelta = TimeDelta::seconds(5);
const WAL_CLEANUP_DELAY: TimeDelta = TimeDelta::seconds(60);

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

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct Target {
    pub(crate) catalog_id: CatalogId,
    pub(crate) table_uuid: Uuid,
    #[serde(default)]
    pub(crate) kind: TaskKind,
}

#[derive(Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum TaskKind {
    #[default]
    Materialize,
    Reconcile,
    DeleteTable,
    GarbageCollectWal,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct PersistedTaskFailure {
    pub(crate) code: TaskFailureCode,
    pub(crate) failed_at: DateTime<Utc>,
    pub(crate) consecutive_failures: u32,
}

pub(crate) struct TableStateMachine<'a> {
    table: TableKey<'a>,
    state: TableState,
    snapshot: IndexSnapshot,
    dirty: bool,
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

#[derive(Clone, Copy, PartialEq, Eq)]
struct LaneIndex {
    ready_at: Option<DateTime<Utc>>,
    worker: Option<(Uuid, Uuid)>,
}

#[derive(Clone, Copy)]
struct IndexSnapshot {
    lanes: [LaneIndex; 4],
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

    /// Returns the ReadyWorkKey timestamp for the given task lane, if scheduled or running.
    pub(crate) fn lane_ready_at(&self, kind: TaskKind) -> Option<DateTime<Utc>> {
        match (kind, &self.lifecycle) {
            (
                TaskKind::Materialize,
                LifecycleState::Active {
                    ingestion:
                        IngestionState::Normal {
                            materialization, ..
                        },
                    ..
                },
            ) => materialization.as_ref().map(ScheduledTask::ready_at),
            (
                TaskKind::Materialize,
                LifecycleState::Active {
                    ingestion: IngestionState::Rebasing { task, .. },
                    ..
                },
            ) => Some(task.ready_at()),
            (
                TaskKind::Reconcile,
                LifecycleState::Active {
                    ingestion: IngestionState::Normal { reconciliation, .. },
                    ..
                },
            ) => reconciliation.ready_at(),
            (
                TaskKind::GarbageCollectWal,
                LifecycleState::Active { wal_cleanup, .. }
                | LifecycleState::Halted { wal_cleanup, .. },
            ) => wal_cleanup.as_ref().map(ScheduledTask::ready_at),
            (TaskKind::DeleteTable, LifecycleState::Deleting { task }) => Some(task.ready_at()),
            _ => None,
        }
    }

    /// Returns the currently running assignment on the given task lane, if any.
    pub(crate) fn lane_assignment(&self, kind: TaskKind) -> Option<&TaskAssignment> {
        match (kind, &self.lifecycle) {
            (
                TaskKind::Materialize,
                LifecycleState::Active {
                    ingestion:
                        IngestionState::Normal {
                            materialization, ..
                        },
                    ..
                },
            ) => materialization.as_ref().and_then(ScheduledTask::assignment),
            (
                TaskKind::Materialize,
                LifecycleState::Active {
                    ingestion: IngestionState::Rebasing { task, .. },
                    ..
                },
            ) => task.assignment(),
            (
                TaskKind::Reconcile,
                LifecycleState::Active {
                    ingestion: IngestionState::Normal { reconciliation, .. },
                    ..
                },
            ) => reconciliation.assignment(),
            (
                TaskKind::GarbageCollectWal,
                LifecycleState::Active { wal_cleanup, .. }
                | LifecycleState::Halted { wal_cleanup, .. },
            ) => wal_cleanup.as_ref().and_then(ScheduledTask::assignment),
            (TaskKind::DeleteTable, LifecycleState::Deleting { task }) => task.assignment(),
            _ => None,
        }
    }

    fn lane_task_mut(&mut self, kind: TaskKind) -> Option<&mut ScheduledTask> {
        match (kind, &mut self.lifecycle) {
            (
                TaskKind::Materialize,
                LifecycleState::Active {
                    ingestion:
                        IngestionState::Normal {
                            materialization, ..
                        },
                    ..
                },
            ) => materialization.as_mut(),
            (
                TaskKind::Materialize,
                LifecycleState::Active {
                    ingestion: IngestionState::Rebasing { task, .. },
                    ..
                },
            ) => Some(task),
            (
                TaskKind::Reconcile,
                LifecycleState::Active {
                    ingestion:
                        IngestionState::Normal {
                            reconciliation:
                                ReconciliationState::Planned { task, .. }
                                | ReconciliationState::Prepared { task, .. },
                            ..
                        },
                    ..
                },
            ) => Some(task),
            (
                TaskKind::GarbageCollectWal,
                LifecycleState::Active { wal_cleanup, .. }
                | LifecycleState::Halted { wal_cleanup, .. },
            ) => wal_cleanup.as_mut(),
            (TaskKind::DeleteTable, LifecycleState::Deleting { task }) => Some(task),
            _ => None,
        }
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

/// Increments consecutive failures for a task lane and persists the updated failure record.
pub(crate) async fn record_task_failure(
    tx: &DbTransaction,
    table: &TableKey<'_>,
    kind: TaskKind,
    code: TaskFailureCode,
    failed_at: DateTime<Utc>,
) -> Result<u32> {
    let failure_key = table.task_failure(kind);
    let previous: Option<PersistedTaskFailure> = tx
        .get(&failure_key)
        .await?
        .map(|bytes| decode(&bytes))
        .transpose()?;
    let consecutive_failures =
        previous.map_or(1, |failure| failure.consecutive_failures.saturating_add(1));

    tx.put(
        failure_key,
        encode(&PersistedTaskFailure {
            code,
            failed_at,
            consecutive_failures,
        })?,
    )?;

    Ok(consecutive_failures)
}

impl TaskKind {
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

impl<'a> TableStateMachine<'a> {
    /// Loads an existing table state machine from a transaction, returning `None` if unresolved.
    pub(crate) async fn load_optional(
        tx: &DbTransaction,
        table: TableKey<'a>,
    ) -> Result<Option<Self>> {
        let Some(bytes) = tx.get(table.record(TableRecordType::TableState)).await? else {
            return Ok(None);
        };
        let state: TableState = decode(&bytes)?;
        let snapshot = IndexSnapshot::capture(&state);

        Ok(Some(Self {
            table,
            state,
            snapshot,
            dirty: false,
        }))
    }

    /// Loads an existing table state machine or returns `TableNotResolved`.
    pub(crate) async fn load(tx: &DbTransaction, table: TableKey<'a>) -> Result<Self> {
        Self::load_optional(tx, table)
            .await?
            .ok_or(Error::TableNotResolved(table.table_uuid))
    }

    /// Loads an existing table state machine or initializes a new active one for resolution.
    pub(crate) async fn load_or_init(
        tx: &DbTransaction,
        table: TableKey<'a>,
        table_ident: &TableIdent,
    ) -> Result<Self> {
        if let Some(machine) = Self::load_optional(tx, table).await? {
            return Ok(machine);
        }

        let state = TableState::new(table_ident.clone());
        Ok(Self {
            table,
            state,
            snapshot: IndexSnapshot::empty(),
            dirty: true,
        })
    }

    /// Wraps an already decoded `TableState` into a state machine for transitions.
    pub(crate) fn from_state(table: TableKey<'a>, state: TableState) -> Self {
        let snapshot = IndexSnapshot::capture(&state);
        Self {
            table,
            state,
            snapshot,
            dirty: false,
        }
    }

    /// Returns a shared reference to the current persisted table state.
    pub(crate) fn state(&self) -> &TableState {
        &self.state
    }

    /// Applies table resolution or metadata update, rebinding renamed identifiers and updating interval.
    pub(crate) fn rebind_and_configure(
        &mut self,
        new_ident: &TableIdent,
        checkpoint_interval_sec: u64,
        now: DateTime<Utc>,
    ) -> Result<()> {
        if self.state.is_deleting() {
            return Err(Error::TableDeleting(self.table.table_uuid));
        }

        if self.state.table_ident != *new_ident {
            if let LifecycleState::Active { ingestion, .. } = &mut self.state.lifecycle {
                match ingestion {
                    IngestionState::Normal {
                        materialization,
                        reconciliation,
                    } => {
                        if let Some(task) = materialization
                            && task
                                .assignment()
                                .is_some_and(|a| a.token.table_ident != *new_ident)
                        {
                            *task = ScheduledTask::Waiting { eligible_at: now };
                        }
                        if let ReconciliationState::Planned { task, .. }
                        | ReconciliationState::Prepared { task, .. } = reconciliation
                            && task
                                .assignment()
                                .is_some_and(|a| a.token.table_ident != *new_ident)
                        {
                            *task = ScheduledTask::Waiting { eligible_at: now };
                        }
                    }
                    IngestionState::Rebasing { task, .. } => {
                        if task
                            .assignment()
                            .is_some_and(|a| a.token.table_ident != *new_ident)
                        {
                            *task = ScheduledTask::Waiting { eligible_at: now };
                        }
                    }
                }
            }
            self.state.table_ident = new_ident.clone();
        }

        self.state.checkpoint_interval_sec = checkpoint_interval_sec;
        self.state.checkpoint_eligible_at(now)?;
        self.dirty = true;

        Ok(())
    }

    /// Resumes a halted table, clearing ingestion task failures and re-enqueuing pending work.
    pub(crate) fn resume(
        &mut self,
        tx: &DbTransaction,
        next_sequence: u64,
        now: DateTime<Utc>,
    ) -> Result<bool> {
        let (suspended, wal_cleanup) = match &mut self.state.lifecycle {
            LifecycleState::Deleting { .. } => {
                return Err(Error::TableDeleting(self.table.table_uuid));
            }
            LifecycleState::Active { .. } => return Ok(false),
            LifecycleState::Halted {
                suspended,
                wal_cleanup,
            } => (
                std::mem::replace(suspended, SuspendedWork::None),
                wal_cleanup.take(),
            ),
        };

        for kind in [TaskKind::Materialize, TaskKind::Reconcile] {
            tx.delete(self.table.task_failure(kind))?;
        }

        let ingestion = match suspended {
            SuspendedWork::Rebase { rebase_id } => IngestionState::Rebasing {
                rebase_id,
                task: ScheduledTask::Waiting { eligible_at: now },
            },
            SuspendedWork::Reconciliation { plan, prepared } => {
                let materialization = (self.state.materialized_next < next_sequence)
                    .then_some(ScheduledTask::Waiting { eligible_at: now });
                let task = ScheduledTask::Waiting { eligible_at: now };
                let reconciliation = if prepared {
                    ReconciliationState::Prepared { plan, task }
                } else {
                    ReconciliationState::Planned { plan, task }
                };

                IngestionState::Normal {
                    materialization,
                    reconciliation,
                }
            }
            SuspendedWork::None => {
                let materialization = (self.state.materialized_next < next_sequence)
                    .then_some(ScheduledTask::Waiting { eligible_at: now });
                let reconciliation = if self.state.desired_revision > self.state.reconciled_revision
                {
                    ReconciliationState::Waiting { eligible_at: now }
                } else {
                    ReconciliationState::Idle
                };

                IngestionState::Normal {
                    materialization,
                    reconciliation,
                }
            }
        };

        self.state.lifecycle = LifecycleState::Active {
            ingestion,
            wal_cleanup,
        };
        self.dirty = true;

        Ok(true)
    }

    /// Transitions the table to `Deleting`, fencing active workers and scheduling deletion after leases expire.
    pub(crate) fn begin_delete(&mut self, tx: &DbTransaction, now: DateTime<Utc>) -> Result<bool> {
        if self.state.is_deleting() {
            return Ok(false);
        }

        let mut eligible_at = now;
        for kind in [
            TaskKind::Materialize,
            TaskKind::Reconcile,
            TaskKind::GarbageCollectWal,
        ] {
            tx.delete(self.table.task_failure(kind))?;
            if let Some(assignment) = self.state.lane_assignment(kind) {
                // Allow existing workers to observe fencing before removing their files.
                eligible_at = eligible_at.max(assignment.expires_at);
            }
        }

        if self.state.pending_rebase().is_some() {
            tx.delete(self.table.record(TableRecordType::PendingRebase))?;
        }
        if matches!(
            self.state.lifecycle,
            LifecycleState::Active {
                ingestion: IngestionState::Normal {
                    reconciliation: ReconciliationState::Prepared { .. },
                    ..
                },
                ..
            } | LifecycleState::Halted {
                suspended: SuspendedWork::Reconciliation { prepared: true, .. },
                ..
            }
        ) {
            tx.delete(self.table.record(TableRecordType::PreparedCommit))?;
        }

        self.state.lifecycle = LifecycleState::Deleting {
            task: ScheduledTask::Waiting { eligible_at },
        };
        self.dirty = true;

        Ok(true)
    }

    /// Validates WAL append preconditions and schedules materialization if idle.
    pub(crate) fn on_wal_append(
        &mut self,
        table_ident: &TableIdent,
        now: DateTime<Utc>,
    ) -> Result<()> {
        match &self.state.lifecycle {
            LifecycleState::Deleting { .. } => {
                return Err(Error::TableDeleting(self.table.table_uuid));
            }
            LifecycleState::Halted { .. } => {
                return Err(Error::TableHalted(self.table.table_uuid));
            }
            LifecycleState::Active { .. } => {}
        }

        if self.state.table_ident != *table_ident {
            return Err(Error::TableIdentMismatch {
                expected: self.state.table_ident.clone(),
                actual: table_ident.clone(),
            });
        }

        let needs_schedule = matches!(
            self.state.lifecycle,
            LifecycleState::Active {
                ingestion: IngestionState::Normal {
                    materialization: None,
                    ..
                },
                ..
            }
        );
        if needs_schedule {
            let eligible_at = self.state.checkpoint_eligible_at(now)?;
            if let LifecycleState::Active {
                ingestion:
                    IngestionState::Normal {
                        materialization, ..
                    },
                ..
            } = &mut self.state.lifecycle
            {
                *materialization = Some(ScheduledTask::Waiting { eligible_at });
                self.dirty = true;
            }
        }

        Ok(())
    }

    /// Inspects a ready lane for claiming, returning the lane intent and any expired assignment.
    pub(crate) fn inspect_claim(
        &self,
        kind: TaskKind,
        now: DateTime<Utc>,
        plan_id: impl FnOnce() -> Uuid,
    ) -> Result<Option<ClaimInspection>> {
        let eligible_at = self
            .state
            .lane_ready_at(kind)
            .ok_or(Error::InvalidTaskState)?;
        if eligible_at > now {
            return Ok(None);
        }

        let expired_at = self
            .state
            .lane_assignment(kind)
            .map(|assignment| assignment.expires_at);

        let lane = match (kind, &self.state.lifecycle) {
            (TaskKind::DeleteTable, LifecycleState::Deleting { .. }) => ClaimedLane::DeleteTable,
            (
                TaskKind::GarbageCollectWal,
                LifecycleState::Active {
                    wal_cleanup: Some(_),
                    ..
                }
                | LifecycleState::Halted {
                    wal_cleanup: Some(_),
                    ..
                },
            ) => ClaimedLane::GarbageCollectWal,
            (
                TaskKind::Reconcile,
                LifecycleState::Active {
                    ingestion: IngestionState::Normal { reconciliation, .. },
                    ..
                },
            ) => {
                let plan = match reconciliation {
                    ReconciliationState::Waiting { .. } => ReconciliationPlan {
                        id: plan_id(),
                        base_revision: self.state.reconciled_revision,
                        target_revision: self.state.desired_revision,
                        base_snapshot_id: self.state.reconciled_snapshot_id,
                    },
                    ReconciliationState::Planned { plan, .. }
                    | ReconciliationState::Prepared { plan, .. } => plan.clone(),
                    ReconciliationState::Idle => return Err(Error::InvalidTaskState),
                };
                ClaimedLane::Reconcile { plan }
            }
            (
                TaskKind::Materialize,
                LifecycleState::Active {
                    ingestion: IngestionState::Rebasing { rebase_id, .. },
                    ..
                },
            ) => ClaimedLane::RebaseIndex {
                rebase_id: *rebase_id,
            },
            (
                TaskKind::Materialize,
                LifecycleState::Active {
                    ingestion:
                        IngestionState::Normal {
                            materialization: Some(_),
                            ..
                        },
                    ..
                },
            ) => ClaimedLane::Materialize,
            _ => return Err(Error::InvalidTaskState),
        };

        Ok(Some(ClaimInspection {
            lane,
            eligible_at,
            expired_at,
        }))
    }

    /// Transitions a claimed lane into `Running` with the supplied assignment.
    pub(crate) fn assign(&mut self, kind: TaskKind, assignment: TaskAssignment) -> Result<()> {
        let running = ScheduledTask::Running {
            assignment: Box::new(assignment),
        };
        match (kind, &mut self.state.lifecycle) {
            (TaskKind::DeleteTable, LifecycleState::Deleting { task }) => {
                *task = running;
            }
            (
                TaskKind::GarbageCollectWal,
                LifecycleState::Active { wal_cleanup, .. }
                | LifecycleState::Halted { wal_cleanup, .. },
            ) => {
                *wal_cleanup = Some(running);
            }
            (
                TaskKind::Materialize,
                LifecycleState::Active {
                    ingestion:
                        IngestionState::Normal {
                            materialization, ..
                        },
                    ..
                },
            ) => {
                *materialization = Some(running);
            }
            (
                TaskKind::Materialize,
                LifecycleState::Active {
                    ingestion: IngestionState::Rebasing { task, .. },
                    ..
                },
            ) => {
                *task = running;
            }
            (
                TaskKind::Reconcile,
                LifecycleState::Active {
                    ingestion: IngestionState::Normal { reconciliation, .. },
                    ..
                },
            ) => {
                let ScheduledTask::Running { assignment } = &running else {
                    unreachable!();
                };
                let Task::Reconcile { plan, .. } = &assignment.task else {
                    return Err(Error::InvalidTaskState);
                };
                match reconciliation {
                    ReconciliationState::Waiting { .. } => {
                        *reconciliation = ReconciliationState::Planned {
                            plan: plan.clone(),
                            task: running,
                        };
                    }
                    ReconciliationState::Planned { task, .. }
                    | ReconciliationState::Prepared { task, .. } => {
                        *task = running;
                    }
                    ReconciliationState::Idle => return Err(Error::InvalidTaskState),
                }
            }
            _ => return Err(Error::InvalidTaskState),
        }

        self.dirty = true;
        Ok(())
    }

    /// Extends the active lease expiration for a running task lane.
    pub(crate) fn heartbeat(
        &mut self,
        kind: TaskKind,
        expires_at: DateTime<Utc>,
    ) -> Result<TaskAssignment> {
        let Some(ScheduledTask::Running { assignment }) = self.state.lane_task_mut(kind) else {
            return Err(Error::TaskFenced);
        };
        assignment.expires_at = expires_at;
        let updated = assignment.as_ref().clone();
        self.dirty = true;

        Ok(updated)
    }

    /// Records a task failure and either halts the table or schedules a retry with backoff.
    pub(crate) async fn fail(
        &mut self,
        tx: &DbTransaction,
        kind: TaskKind,
        code: TaskFailureCode,
        now: DateTime<Utc>,
        backoff: impl FnOnce(u32) -> TimeDelta,
    ) -> Result<()> {
        let consecutive_failures = record_task_failure(tx, &self.table, kind, code, now).await?;

        if code.is_non_transient() && matches!(kind, TaskKind::Materialize | TaskKind::Reconcile) {
            let LifecycleState::Active {
                ingestion,
                wal_cleanup,
            } = std::mem::replace(
                &mut self.state.lifecycle,
                LifecycleState::Halted {
                    suspended: SuspendedWork::None,
                    wal_cleanup: None,
                },
            )
            else {
                return Err(Error::TaskFenced);
            };

            let suspended = match ingestion {
                IngestionState::Rebasing { rebase_id, .. } => SuspendedWork::Rebase { rebase_id },
                IngestionState::Normal { reconciliation, .. } => match reconciliation {
                    ReconciliationState::Planned { plan, .. } => SuspendedWork::Reconciliation {
                        plan,
                        prepared: false,
                    },
                    ReconciliationState::Prepared { plan, .. } => SuspendedWork::Reconciliation {
                        plan,
                        prepared: true,
                    },
                    ReconciliationState::Idle | ReconciliationState::Waiting { .. } => {
                        SuspendedWork::None
                    }
                },
            };

            self.state.lifecycle = LifecycleState::Halted {
                suspended,
                wal_cleanup,
            };
        } else {
            let task = self.state.lane_task_mut(kind).ok_or(Error::TaskFenced)?;
            *task = ScheduledTask::Waiting {
                eligible_at: now + backoff(consecutive_failures),
            };
        }

        self.dirty = true;
        Ok(())
    }

    /// Advances materialization progress and schedules follow-up materialization, reconciliation, and WAL GC.
    pub(crate) fn complete_materialization(
        &mut self,
        tx: &DbTransaction,
        completion: MaterializationCompletion,
        now: DateTime<Utc>,
    ) -> Result<()> {
        let next_checkpoint = self.state.checkpoint_eligible_at(now)?;
        let LifecycleState::Active {
            ingestion:
                IngestionState::Normal {
                    materialization,
                    reconciliation,
                },
            wal_cleanup,
        } = &mut self.state.lifecycle
        else {
            return Err(Error::InvalidTaskState);
        };

        self.state.desired_revision = completion.desired_revision;
        self.state.materialized_next = completion.materialized_next;
        if let Some(delta) = completion.index_delta {
            self.state.last_index_delta = Some(AcceptedIndexDelta::Materialize(delta));
        }

        let eligible_at = if completion.capped {
            now
        } else {
            next_checkpoint
        };
        *materialization = (completion.materialized_next < completion.next_sequence)
            .then_some(ScheduledTask::Waiting { eligible_at });

        if matches!(reconciliation, ReconciliationState::Idle)
            && self.state.desired_revision > self.state.reconciled_revision
        {
            *reconciliation = ReconciliationState::Waiting {
                eligible_at: now + RECONCILIATION_DELAY,
            };
        }

        if wal_cleanup.is_none() {
            *wal_cleanup = Some(ScheduledTask::Waiting {
                eligible_at: now + WAL_CLEANUP_DELAY,
            });
        }

        tx.delete(self.table.task_failure(TaskKind::Materialize))?;
        self.dirty = true;
        Ok(())
    }

    /// Completes a WAL cleanup batch and re-schedules immediately if deletions remain.
    pub(crate) fn complete_wal_cleanup(
        &mut self,
        tx: &DbTransaction,
        has_remaining: bool,
        now: DateTime<Utc>,
    ) -> Result<()> {
        let wal_cleanup = match &mut self.state.lifecycle {
            LifecycleState::Active { wal_cleanup, .. }
            | LifecycleState::Halted { wal_cleanup, .. } => wal_cleanup,
            LifecycleState::Deleting { .. } => return Err(Error::InvalidTaskState),
        };
        if wal_cleanup.is_none() {
            return Err(Error::InvalidTaskState);
        }

        *wal_cleanup = has_remaining.then_some(ScheduledTask::Waiting { eligible_at: now });
        tx.delete(self.table.task_failure(TaskKind::GarbageCollectWal))?;
        self.dirty = true;
        Ok(())
    }

    /// Transitions a planned reconciliation into `Prepared` and persists the prepared Iceberg commit.
    pub(crate) fn mark_commit_prepared(
        &mut self,
        tx: &DbTransaction,
        expected_plan: &ReconciliationPlan,
        commit: &PreparedCommit,
    ) -> Result<PrepareCommitOutcome> {
        let LifecycleState::Active {
            ingestion: IngestionState::Normal { reconciliation, .. },
            ..
        } = &mut self.state.lifecycle
        else {
            return Err(Error::TaskFenced);
        };

        match reconciliation {
            ReconciliationState::Prepared { plan, .. } if plan == expected_plan => {
                Ok(PrepareCommitOutcome::AlreadyPrepared)
            }
            ReconciliationState::Planned { plan, .. } if plan == expected_plan => {
                let ReconciliationState::Planned { plan, task } =
                    std::mem::replace(reconciliation, ReconciliationState::Idle)
                else {
                    unreachable!();
                };
                *reconciliation = ReconciliationState::Prepared { plan, task };
                tx.put(
                    self.table.record(TableRecordType::PreparedCommit),
                    encode(commit)?,
                )?;
                self.dirty = true;
                Ok(PrepareCommitOutcome::NewlyPrepared)
            }
            _ => Err(Error::TaskFenced),
        }
    }

    /// Confirms an observed catalog commit for the pinned plan, even if halted or after lease expiry.
    pub(crate) async fn confirm_reconciliation(
        &mut self,
        tx: &DbTransaction,
        expected_plan: &ReconciliationPlan,
        snapshot_id: i64,
        now: DateTime<Utc>,
    ) -> Result<()> {
        match &mut self.state.lifecycle {
            LifecycleState::Active {
                ingestion: IngestionState::Normal { reconciliation, .. },
                ..
            } => {
                let ReconciliationState::Prepared { plan, .. } = reconciliation else {
                    return Err(Error::TaskFenced);
                };
                if plan != expected_plan {
                    return Err(Error::TaskFenced);
                }

                self.state.reconciled_revision = expected_plan.target_revision;
                self.state.reconciled_snapshot_id = Some(snapshot_id);
                *reconciliation = if self.state.desired_revision > self.state.reconciled_revision {
                    ReconciliationState::Waiting {
                        eligible_at: now + RECONCILIATION_DELAY,
                    }
                } else {
                    ReconciliationState::Idle
                };
            }
            LifecycleState::Halted { suspended, .. } => {
                let SuspendedWork::Reconciliation {
                    plan,
                    prepared: true,
                } = suspended
                else {
                    return Err(Error::TaskFenced);
                };
                if plan != expected_plan {
                    return Err(Error::TaskFenced);
                }

                self.state.reconciled_revision = expected_plan.target_revision;
                self.state.reconciled_snapshot_id = Some(snapshot_id);
                *suspended = SuspendedWork::None;
            }
            _ => return Err(Error::TaskFenced),
        }

        files::prune_reconciled_history(tx, &self.table, expected_plan.target_revision).await?;
        tx.delete(self.table.record(TableRecordType::PreparedCommit))?;
        tx.delete(self.table.task_failure(TaskKind::Reconcile))?;
        self.dirty = true;
        Ok(())
    }

    /// Transitions an active reconciliation into an immediate append rebase or an upsert index rebase.
    pub(crate) fn begin_rebase(
        &mut self,
        tx: &DbTransaction,
        expected_plan: &ReconciliationPlan,
        target_snapshot_id: i64,
        pending: Option<&PendingRebase>,
        now: DateTime<Utc>,
    ) -> Result<()> {
        let LifecycleState::Active { ingestion, .. } = &mut self.state.lifecycle else {
            return Err(Error::TaskFenced);
        };
        let IngestionState::Normal { reconciliation, .. } = ingestion else {
            return Err(Error::TaskFenced);
        };

        let was_prepared = match reconciliation {
            ReconciliationState::Planned { plan, .. } if plan == expected_plan => false,
            ReconciliationState::Prepared { plan, .. } if plan == expected_plan => true,
            _ => return Err(Error::TaskFenced),
        };

        if was_prepared {
            tx.delete(self.table.record(TableRecordType::PreparedCommit))?;
        }
        tx.delete(self.table.task_failure(TaskKind::Reconcile))?;

        if let Some(pending) = pending {
            tx.put(
                self.table.record(TableRecordType::PendingRebase),
                encode(pending)?,
            )?;
            *ingestion = IngestionState::Rebasing {
                rebase_id: pending.id,
                task: ScheduledTask::Waiting { eligible_at: now },
            };
        } else {
            self.state.reconciled_snapshot_id = Some(target_snapshot_id);
            *reconciliation = if self.state.desired_revision > self.state.reconciled_revision {
                ReconciliationState::Waiting { eligible_at: now }
            } else {
                ReconciliationState::Idle
            };
        }

        self.dirty = true;
        Ok(())
    }

    /// Completes an index rebase and returns ingestion to normal mode with pending work scheduled.
    pub(crate) fn complete_rebase(
        &mut self,
        tx: &DbTransaction,
        completion: RebaseCompletion,
        now: DateTime<Utc>,
    ) -> Result<()> {
        let next_checkpoint = self.state.checkpoint_eligible_at(now)?;
        let LifecycleState::Active { ingestion, .. } = &mut self.state.lifecycle else {
            return Err(Error::InvalidTaskResult);
        };
        let IngestionState::Rebasing {
            rebase_id: active_id,
            ..
        } = ingestion
        else {
            return Err(Error::InvalidTaskResult);
        };
        if *active_id != completion.rebase_id {
            return Err(Error::InvalidTaskResult);
        }

        self.state.desired_revision = completion.desired_revision;
        self.state.index_rebase_seq = completion.rebase_delta.seq;
        self.state.last_index_delta = Some(AcceptedIndexDelta::Rebase(completion.rebase_delta));
        self.state.reconciled_snapshot_id = Some(completion.target_snapshot_id);

        let materialization = (self.state.materialized_next < completion.next_sequence).then_some(
            ScheduledTask::Waiting {
                eligible_at: next_checkpoint,
            },
        );
        let reconciliation = if self.state.desired_revision > self.state.reconciled_revision {
            ReconciliationState::Waiting { eligible_at: now }
        } else {
            ReconciliationState::Idle
        };

        *ingestion = IngestionState::Normal {
            materialization,
            reconciliation,
        };

        tx.delete(self.table.record(TableRecordType::PendingRebase))?;
        tx.delete(self.table.task_failure(TaskKind::Materialize))?;
        self.dirty = true;
        Ok(())
    }

    /// Persists the updated state and synchronizes all `ReadyWorkKey` and `WorkerAssignmentKey` indexes.
    pub(crate) async fn save(&self, tx: &DbTransaction) -> Result<[Option<DateTime<Utc>>; 4]> {
        if !self.dirty {
            return Ok([None; 4]);
        }

        let mut scheduled = [None; 4];
        let after = IndexSnapshot::capture(&self.state);
        for kind in [
            TaskKind::Materialize,
            TaskKind::Reconcile,
            TaskKind::DeleteTable,
            TaskKind::GarbageCollectWal,
        ] {
            let before_lane = self.snapshot.lane(kind);
            let after_lane = after.lane(kind);

            if before_lane.ready_at != after_lane.ready_at {
                let target = self.target(kind);
                if let Some(old_at) = before_lane.ready_at {
                    tx.delete(
                        ReadyWorkKey {
                            target: &target,
                            at: old_at,
                        }
                        .encode(),
                    )?;
                }
                if let Some(new_at) = after_lane.ready_at {
                    tx.put(
                        ReadyWorkKey {
                            target: &target,
                            at: new_at,
                        }
                        .encode(),
                        encode(&target)?,
                    )?;
                    scheduled[kind.tag() as usize] = Some(new_at);
                }
            }

            if let Some((old_worker_id, old_attempt_id)) = before_lane.worker
                && after_lane.worker != before_lane.worker
                && after_lane.worker.map(|(worker, _)| worker) != Some(old_worker_id)
            {
                let old_key = WorkerAssignmentKey {
                    worker_id: old_worker_id,
                }
                .encode();
                if tx
                    .get(&old_key)
                    .await?
                    .map(|bytes| decode::<TaskAssignment>(&bytes))
                    .transpose()?
                    .is_some_and(|worker| worker.token.attempt_id == old_attempt_id)
                {
                    tx.delete(old_key)?;
                }
            }

            if let Some(assignment) = self.state.lane_assignment(kind)
                && (after_lane.worker != before_lane.worker
                    || after_lane.ready_at != before_lane.ready_at)
            {
                tx.put(
                    WorkerAssignmentKey::for_token(&assignment.token).encode(),
                    encode(assignment)?,
                )?;
            }
        }

        tx.put(
            self.table.record(TableRecordType::TableState),
            encode(&self.state)?,
        )?;
        Ok(scheduled)
    }

    /// Removes a deleting table's index entries and wipes all records under its table prefix.
    pub(crate) async fn destroy(self, tx: &DbTransaction, token: &TaskToken) -> Result<()> {
        let LifecycleState::Deleting {
            task: ScheduledTask::Running { assignment },
        } = &self.state.lifecycle
        else {
            return Err(Error::InvalidTaskState);
        };

        let target = self.target(TaskKind::DeleteTable);
        tx.delete(
            ReadyWorkKey {
                target: &target,
                at: assignment.expires_at,
            }
            .encode(),
        )?;
        tx.delete(WorkerAssignmentKey::for_token(token).encode())?;

        let scan = self.table.records();
        let mut scan = tx.scan_prefix(scan.prefix, scan.suffix).await?;
        while let Some(entry) = scan.next().await? {
            tx.delete(entry.key)?;
        }

        Ok(())
    }

    fn target(&self, kind: TaskKind) -> Target {
        Target {
            catalog_id: self.table.catalog_id.clone(),
            table_uuid: self.table.table_uuid,
            kind,
        }
    }
}

impl IndexSnapshot {
    fn empty() -> Self {
        Self {
            lanes: [LaneIndex {
                ready_at: None,
                worker: None,
            }; 4],
        }
    }

    fn capture(state: &TableState) -> Self {
        let mut lanes = [LaneIndex {
            ready_at: None,
            worker: None,
        }; 4];

        for kind in [
            TaskKind::Materialize,
            TaskKind::Reconcile,
            TaskKind::DeleteTable,
            TaskKind::GarbageCollectWal,
        ] {
            lanes[kind.tag() as usize] = LaneIndex {
                ready_at: state.lane_ready_at(kind),
                worker: state
                    .lane_assignment(kind)
                    .map(|a| (a.token.worker_id, a.token.attempt_id)),
            };
        }

        Self { lanes }
    }

    fn lane(&self, kind: TaskKind) -> LaneIndex {
        self.lanes[kind.tag() as usize]
    }
}

fn is_zero(value: &u64) -> bool {
    *value == 0
}
