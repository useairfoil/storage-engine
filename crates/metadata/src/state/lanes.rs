use chrono::{DateTime, Utc};
use uuid::Uuid;

use super::types::{
    ClaimedLane, IngestionState, LifecycleState, ReconciliationState, ScheduledTask, TableState,
    TaskKind,
};
use crate::{Error, ReconciliationPlan, Result, Task, TaskAssignment};

#[derive(Clone, Copy)]
pub(super) enum LaneView<'a> {
    Materialize(Option<&'a ScheduledTask>),
    Rebase {
        rebase_id: Uuid,
        task: &'a ScheduledTask,
    },
    Reconcile(&'a ReconciliationState),
    GarbageCollectWal(Option<&'a ScheduledTask>),
    DeleteTable(&'a ScheduledTask),
}

pub(super) enum LaneMut<'a> {
    Materialize(&'a mut Option<ScheduledTask>),
    Rebase { task: &'a mut ScheduledTask },
    Reconcile(&'a mut ReconciliationState),
    GarbageCollectWal(&'a mut Option<ScheduledTask>),
    DeleteTable(&'a mut ScheduledTask),
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct LaneIndex {
    pub(super) ready_at: Option<DateTime<Utc>>,
    pub(super) worker: Option<(Uuid, Uuid)>,
}

#[derive(Clone, Copy)]
pub(super) struct IndexSnapshot {
    lanes: [LaneIndex; 4],
}

impl TableState {
    /// Projects the given task kind onto its active lifecycle lane, if available.
    pub(super) fn lane(&self, kind: TaskKind) -> Option<LaneView<'_>> {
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
            ) => Some(LaneView::Materialize(materialization.as_ref())),
            (
                TaskKind::Materialize,
                LifecycleState::Active {
                    ingestion: IngestionState::Rebasing { rebase_id, task },
                    ..
                },
            ) => Some(LaneView::Rebase {
                rebase_id: *rebase_id,
                task,
            }),
            (
                TaskKind::Reconcile,
                LifecycleState::Active {
                    ingestion: IngestionState::Normal { reconciliation, .. },
                    ..
                },
            ) => Some(LaneView::Reconcile(reconciliation)),
            (
                TaskKind::GarbageCollectWal,
                LifecycleState::Active { wal_cleanup, .. }
                | LifecycleState::Halted { wal_cleanup, .. },
            ) => Some(LaneView::GarbageCollectWal(wal_cleanup.as_ref())),
            (TaskKind::DeleteTable, LifecycleState::Deleting { task }) => {
                Some(LaneView::DeleteTable(task))
            }
            _ => None,
        }
    }

    /// Projects the given task kind onto its mutable lifecycle lane, if available.
    pub(super) fn lane_mut(&mut self, kind: TaskKind) -> Option<LaneMut<'_>> {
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
            ) => Some(LaneMut::Materialize(materialization)),
            (
                TaskKind::Materialize,
                LifecycleState::Active {
                    ingestion: IngestionState::Rebasing { task, .. },
                    ..
                },
            ) => Some(LaneMut::Rebase { task }),
            (
                TaskKind::Reconcile,
                LifecycleState::Active {
                    ingestion: IngestionState::Normal { reconciliation, .. },
                    ..
                },
            ) => Some(LaneMut::Reconcile(reconciliation)),
            (
                TaskKind::GarbageCollectWal,
                LifecycleState::Active { wal_cleanup, .. }
                | LifecycleState::Halted { wal_cleanup, .. },
            ) => Some(LaneMut::GarbageCollectWal(wal_cleanup)),
            (TaskKind::DeleteTable, LifecycleState::Deleting { task }) => {
                Some(LaneMut::DeleteTable(task))
            }
            _ => None,
        }
    }

    /// Returns the currently running assignment on the given task lane, if any.
    pub(crate) fn lane_assignment(&self, kind: TaskKind) -> Option<&TaskAssignment> {
        self.lane(kind).and_then(LaneView::assignment)
    }
}

impl<'a> LaneView<'a> {
    /// Returns the ReadyWorkKey timestamp when this lane is scheduled or running.
    pub(super) fn ready_at(self) -> Option<DateTime<Utc>> {
        match self {
            Self::Materialize(task) | Self::GarbageCollectWal(task) => {
                task.map(ScheduledTask::ready_at)
            }
            Self::Rebase { task, .. } | Self::DeleteTable(task) => Some(task.ready_at()),
            Self::Reconcile(reconciliation) => reconciliation.ready_at(),
        }
    }

    /// Returns the active worker assignment when this lane is running.
    pub(super) fn assignment(self) -> Option<&'a TaskAssignment> {
        match self {
            Self::Materialize(task) | Self::GarbageCollectWal(task) => {
                task.and_then(ScheduledTask::assignment)
            }
            Self::Rebase { task, .. } | Self::DeleteTable(task) => task.assignment(),
            Self::Reconcile(reconciliation) => reconciliation.assignment(),
        }
    }

    /// Resolves the claimable intent for this lane, allocating a reconciliation plan ID if waiting.
    pub(super) fn claimed_lane(
        self,
        state: &TableState,
        plan_id: impl FnOnce() -> Uuid,
    ) -> Result<ClaimedLane> {
        match self {
            Self::DeleteTable(_) => Ok(ClaimedLane::DeleteTable),
            Self::GarbageCollectWal(Some(_)) => Ok(ClaimedLane::GarbageCollectWal),
            Self::Materialize(Some(_)) => Ok(ClaimedLane::Materialize),
            Self::Rebase { rebase_id, .. } => Ok(ClaimedLane::RebaseIndex { rebase_id }),
            Self::Reconcile(reconciliation) => {
                let plan = match reconciliation {
                    ReconciliationState::Waiting { .. } => ReconciliationPlan {
                        id: plan_id(),
                        base_revision: state.reconciled_revision,
                        target_revision: state.desired_revision,
                        base_snapshot_id: state.reconciled_snapshot_id,
                    },
                    ReconciliationState::Planned { plan, .. }
                    | ReconciliationState::Prepared { plan, .. } => plan.clone(),
                    ReconciliationState::Idle => return Err(Error::InvalidTaskState),
                };

                Ok(ClaimedLane::Reconcile { plan })
            }
            Self::GarbageCollectWal(None) | Self::Materialize(None) => Err(Error::InvalidTaskState),
        }
    }
}

impl<'a> LaneMut<'a> {
    /// Returns a mutable handle to an existing scheduled task on this lane, if present.
    pub(super) fn scheduled_task_mut(self) -> Option<&'a mut ScheduledTask> {
        match self {
            Self::Materialize(slot) | Self::GarbageCollectWal(slot) => slot.as_mut(),
            Self::Rebase { task } | Self::DeleteTable(task) => Some(task),
            Self::Reconcile(
                ReconciliationState::Planned { task, .. }
                | ReconciliationState::Prepared { task, .. },
            ) => Some(task),
            Self::Reconcile(ReconciliationState::Idle | ReconciliationState::Waiting { .. }) => {
                None
            }
        }
    }

    /// Transitions this lane into `Running` with the supplied worker assignment.
    pub(super) fn assign(self, assignment: TaskAssignment) -> Result<()> {
        let running = ScheduledTask::Running {
            assignment: Box::new(assignment),
        };

        match self {
            Self::Materialize(slot) | Self::GarbageCollectWal(slot) => {
                *slot = Some(running);
            }
            Self::Rebase { task } | Self::DeleteTable(task) => {
                *task = running;
            }
            Self::Reconcile(reconciliation) => {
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
        }

        Ok(())
    }
}

impl IndexSnapshot {
    /// Creates an empty index snapshot with no scheduled or running lanes.
    pub(super) fn empty() -> Self {
        Self {
            lanes: [LaneIndex {
                ready_at: None,
                worker: None,
            }; 4],
        }
    }

    /// Captures the current ready timestamps and running worker tokens across all lanes.
    pub(super) fn capture(state: &TableState) -> Self {
        let mut lanes = [LaneIndex {
            ready_at: None,
            worker: None,
        }; 4];

        for kind in TaskKind::ALL {
            let lane = state.lane(kind);
            lanes[kind.tag() as usize] = LaneIndex {
                ready_at: lane.and_then(LaneView::ready_at),
                worker: lane
                    .and_then(LaneView::assignment)
                    .map(|a| (a.token.worker_id, a.token.attempt_id)),
            };
        }

        Self { lanes }
    }

    /// Returns the captured index entry for `kind`.
    pub(super) fn lane(&self, kind: TaskKind) -> LaneIndex {
        self.lanes[kind.tag() as usize]
    }
}
