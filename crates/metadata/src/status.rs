use chrono::{DateTime, Utc};
use iceberg::TableIdent;
use serde::Serialize;
use slatedb::DbSnapshot;
use uuid::Uuid;

use crate::{
    BatchMetadata, CatalogId, Error, IngestionState, LifecycleState, Metadata, ReconciliationState,
    Result, ScheduledTask, SuspendedWork, TableState, TaskFailureCode,
    encoding::{TableKey, TableRecordType, WalStateValue, decode},
    state::{PersistedTaskFailure, TaskKind},
};

const TRANSIENT_FAILURE_THRESHOLD: u32 = 5;

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct TableStatus {
    pub table_uuid: Uuid,
    pub table_ident: TableIdent,
    pub checkpoint_interval_sec: u64,
    pub observed_at: DateTime<Utc>,
    pub lifecycle: TableLifecycle,
    pub health: TableHealth,
    pub ingestion: TableIngestionStatus,
    pub maintenance: TableMaintenanceStatus,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TableLifecycle {
    Active,
    Halted,
    Deleting,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TableHealth {
    Healthy,
    Degraded,
    Failing,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct TableIngestionStatus {
    pub wal: TableWalStatus,
    pub iceberg: TableIcebergStatus,
    pub materialization: TableTaskStatus,
    pub reconciliation: TableTaskStatus,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct TableWalStatus {
    pub accepted_next_sequence: u64,
    pub materialized_next_sequence: u64,
    pub pending_batches: u64,
    pub pending_bytes: u64,
    pub oldest_pending_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct TableIcebergStatus {
    pub desired_revision: u64,
    pub reconciled_revision: u64,
    pub reconciled_snapshot_id: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct TableMaintenanceStatus {
    pub wal_gc: TableWalGcStatus,
    pub deletion: TableTaskStatus,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct TableWalGcStatus {
    #[serde(flatten)]
    pub task: TableTaskStatus,
    pub pending_batches: u64,
    pub pending_bytes: u64,
    pub oldest_pending_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct TableTaskStatus {
    pub state: TableTaskState,
    pub eligible_at: Option<DateTime<Utc>>,
    pub lease_expires_at: Option<DateTime<Utc>>,
    pub failure: Option<TableTaskFailure>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TableTaskState {
    Idle,
    Scheduled,
    Queued,
    Running,
    Retrying,
    Halted,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct TableTaskFailure {
    pub code: TaskFailureCode,
    pub message: &'static str,
    pub failed_at: DateTime<Utc>,
    pub consecutive_failures: u32,
}

impl Metadata {
    /// Reads a consistent summary of table ingestion and maintenance status without changing state.
    pub async fn table_status(
        &self,
        catalog_id: &CatalogId,
        table_uuid: Uuid,
    ) -> Result<TableStatus> {
        let snapshot = self.db.snapshot().await?;
        let now = self.clock.now();
        let table = TableKey {
            catalog_id,
            table_uuid,
        };
        let state: TableState = decode(
            &snapshot
                .get(table.record(TableRecordType::TableState))
                .await?
                .ok_or(Error::TableNotResolved(table_uuid))?,
        )?;
        let wal_state: WalStateValue = snapshot
            .get(table.record(TableRecordType::WalState))
            .await?
            .map(|bytes| decode(&bytes))
            .transpose()?
            .unwrap_or_default();

        let mut wal = TableWalStatus {
            accepted_next_sequence: wal_state.next_sequence,
            materialized_next_sequence: state.materialized_next,
            pending_batches: 0,
            pending_bytes: 0,
            oldest_pending_at: None,
        };
        let scan = table.wal_batches(state.materialized_next..);
        let mut batches = snapshot.scan_prefix(scan.prefix, scan.suffix).await?;

        while let Some(batch) = batches.next().await? {
            let batch: BatchMetadata = decode(&batch.value)?;
            wal.pending_batches += 1;
            wal.pending_bytes += batch.wal_size_bytes;
            wal.oldest_pending_at = Some(
                wal.oldest_pending_at
                    .map_or(batch.timestamp, |oldest| oldest.min(batch.timestamp)),
            );
        }

        let mut wal_gc_pending_batches = 0;
        let mut wal_gc_pending_bytes = 0;
        let mut wal_gc_oldest_pending_at: Option<DateTime<Utc>> = None;
        let scan = table.scan(TableRecordType::WalDeletion);
        let mut deletions = snapshot.scan_prefix(scan.prefix, scan.suffix).await?;

        while let Some(entry) = deletions.next().await? {
            let deletion: crate::WalDeletion = decode(&entry.value)?;
            wal_gc_pending_batches += 1;
            wal_gc_pending_bytes += deletion.metadata.wal_size_bytes;
            wal_gc_oldest_pending_at = Some(
                wal_gc_oldest_pending_at
                    .map_or(deletion.queued_at, |oldest| oldest.min(deletion.queued_at)),
            );
        }

        let materialization_failure =
            read_task_failure(&snapshot, &table, TaskKind::Materialize).await?;
        let reconciliation_failure =
            read_task_failure(&snapshot, &table, TaskKind::Reconcile).await?;
        let wal_gc_failure =
            read_task_failure(&snapshot, &table, TaskKind::GarbageCollectWal).await?;
        let deletion_failure = read_task_failure(&snapshot, &table, TaskKind::DeleteTable).await?;

        let (lifecycle, materialization, reconciliation, wal_gc_task, deletion) = match &state
            .lifecycle
        {
            LifecycleState::Active {
                ingestion,
                wal_cleanup,
            } => {
                let (materialization, reconciliation) = match ingestion {
                    IngestionState::Normal {
                        materialization,
                        reconciliation,
                    } => (
                        TableTaskStatus::from_task(
                            materialization.as_ref(),
                            materialization_failure,
                            false,
                            now,
                        ),
                        TableTaskStatus::from_reconciliation(
                            reconciliation,
                            reconciliation_failure,
                            now,
                        ),
                    ),
                    IngestionState::Rebasing { task, .. } => (
                        TableTaskStatus::from_task(Some(task), materialization_failure, false, now),
                        TableTaskStatus::from_task(None, reconciliation_failure, false, now),
                    ),
                };

                (
                    TableLifecycle::Active,
                    materialization,
                    reconciliation,
                    TableTaskStatus::from_task(wal_cleanup.as_ref(), wal_gc_failure, false, now),
                    TableTaskStatus::from_task(None, deletion_failure, false, now),
                )
            }
            LifecycleState::Halted {
                suspended,
                wal_cleanup,
            } => {
                let materialization_halted = matches!(suspended, SuspendedWork::Rebase { .. })
                    || state.materialized_next < wal_state.next_sequence
                    || materialization_failure.is_some();
                let reconciliation_halted =
                    matches!(suspended, SuspendedWork::Reconciliation { .. })
                        || state.desired_revision > state.reconciled_revision
                        || reconciliation_failure.is_some();

                (
                    TableLifecycle::Halted,
                    TableTaskStatus::from_task(
                        None,
                        materialization_failure,
                        materialization_halted,
                        now,
                    ),
                    TableTaskStatus::from_task(
                        None,
                        reconciliation_failure,
                        reconciliation_halted,
                        now,
                    ),
                    TableTaskStatus::from_task(wal_cleanup.as_ref(), wal_gc_failure, false, now),
                    TableTaskStatus::from_task(None, deletion_failure, false, now),
                )
            }
            LifecycleState::Deleting { task } => (
                TableLifecycle::Deleting,
                TableTaskStatus::from_task(None, materialization_failure, false, now),
                TableTaskStatus::from_task(None, reconciliation_failure, false, now),
                TableTaskStatus::from_task(None, wal_gc_failure, false, now),
                TableTaskStatus::from_task(Some(task), deletion_failure, false, now),
            ),
        };

        let health = match lifecycle {
            TableLifecycle::Deleting => task_health(&deletion),
            TableLifecycle::Halted => TableHealth::Failing,
            TableLifecycle::Active => [&materialization, &reconciliation, &wal_gc_task]
                .into_iter()
                .map(task_health)
                .max()
                .unwrap_or(TableHealth::Healthy),
        };

        Ok(TableStatus {
            table_uuid,
            table_ident: state.table_ident,
            checkpoint_interval_sec: state.checkpoint_interval_sec,
            observed_at: now,
            lifecycle,
            health,
            ingestion: TableIngestionStatus {
                wal,
                iceberg: TableIcebergStatus {
                    desired_revision: state.desired_revision,
                    reconciled_revision: state.reconciled_revision,
                    reconciled_snapshot_id: state.reconciled_snapshot_id,
                },
                materialization,
                reconciliation,
            },
            maintenance: TableMaintenanceStatus {
                wal_gc: TableWalGcStatus {
                    task: wal_gc_task,
                    pending_batches: wal_gc_pending_batches,
                    pending_bytes: wal_gc_pending_bytes,
                    oldest_pending_at: wal_gc_oldest_pending_at,
                },
                deletion,
            },
        })
    }
}

impl TableTaskStatus {
    fn from_reconciliation(
        reconciliation: &ReconciliationState,
        persisted_failure: Option<PersistedTaskFailure>,
        now: DateTime<Utc>,
    ) -> Self {
        match reconciliation {
            ReconciliationState::Idle => Self::from_task(None, persisted_failure, false, now),
            ReconciliationState::Waiting { eligible_at } => {
                Self::from_waiting(*eligible_at, persisted_failure, now)
            }
            ReconciliationState::Planned { task, .. }
            | ReconciliationState::Prepared { task, .. } => {
                Self::from_task(Some(task), persisted_failure, false, now)
            }
        }
    }

    fn from_task(
        scheduled: Option<&ScheduledTask>,
        persisted_failure: Option<PersistedTaskFailure>,
        halted: bool,
        now: DateTime<Utc>,
    ) -> Self {
        let Some(scheduled) = scheduled else {
            return Self {
                state: if halted {
                    TableTaskState::Halted
                } else {
                    TableTaskState::Idle
                },
                eligible_at: None,
                lease_expires_at: None,
                failure: persisted_failure.map(TableTaskFailure::from),
            };
        };

        match scheduled {
            ScheduledTask::Waiting { eligible_at } => {
                Self::from_waiting(*eligible_at, persisted_failure, now)
            }
            ScheduledTask::Running { assignment } => {
                if assignment.expires_at > now {
                    return Self {
                        state: TableTaskState::Running,
                        eligible_at: None,
                        lease_expires_at: Some(assignment.expires_at),
                        failure: persisted_failure.map(TableTaskFailure::from),
                    };
                }

                let consecutive_failures = persisted_failure
                    .map_or(1, |failure| failure.consecutive_failures.saturating_add(1));

                Self {
                    state: TableTaskState::Queued,
                    eligible_at: Some(assignment.expires_at),
                    lease_expires_at: None,
                    failure: Some(TableTaskFailure::from(PersistedTaskFailure {
                        code: TaskFailureCode::LeaseExpired,
                        failed_at: assignment.expires_at,
                        consecutive_failures,
                    })),
                }
            }
        }
    }

    fn from_waiting(
        eligible_at: DateTime<Utc>,
        persisted_failure: Option<PersistedTaskFailure>,
        now: DateTime<Utc>,
    ) -> Self {
        let failure = persisted_failure.map(TableTaskFailure::from);
        let state = if eligible_at > now {
            if failure.is_some() {
                TableTaskState::Retrying
            } else {
                TableTaskState::Scheduled
            }
        } else {
            TableTaskState::Queued
        };

        Self {
            state,
            eligible_at: Some(eligible_at),
            lease_expires_at: None,
            failure,
        }
    }
}

impl From<PersistedTaskFailure> for TableTaskFailure {
    fn from(failure: PersistedTaskFailure) -> Self {
        Self {
            code: failure.code,
            message: failure.code.message(),
            failed_at: failure.failed_at,
            consecutive_failures: failure.consecutive_failures,
        }
    }
}

async fn read_task_failure(
    snapshot: &DbSnapshot,
    table: &TableKey<'_>,
    kind: TaskKind,
) -> Result<Option<PersistedTaskFailure>> {
    snapshot
        .get(table.task_failure(kind))
        .await?
        .map(|bytes| decode(&bytes))
        .transpose()
}

fn task_health(status: &TableTaskStatus) -> TableHealth {
    let Some(failure) = &status.failure else {
        return TableHealth::Healthy;
    };

    if failure.code.is_non_transient()
        || failure.consecutive_failures >= TRANSIENT_FAILURE_THRESHOLD
    {
        TableHealth::Failing
    } else {
        TableHealth::Degraded
    }
}
