mod lanes;
mod machine;
mod types;

pub(crate) use machine::{TableStateMachine, record_task_failure};
pub use types::{
    CHECKPOINT_INTERVAL_PROPERTY, IngestionState, LifecycleState, ReconciliationState,
    ScheduledTask, SuspendedWork, TableState,
};
pub(crate) use types::{
    ClaimInspection, ClaimedLane, DEFAULT_CHECKPOINT_INTERVAL_SEC, MaterializationCompletion,
    PersistedTaskFailure, PrepareCommitOutcome, RebaseCompletion, Target, TaskKind,
};
