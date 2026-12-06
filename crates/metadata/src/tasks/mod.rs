mod delete_table;
mod materialize;
mod rebase;
mod reconcile;
mod wal_gc;

use std::ops::Bound;

use chrono::{DateTime, TimeDelta, Utc};
use iceberg::TableIdent;
use se_common::id::IdGenerator;
use serde::{Deserialize, Serialize};
use slatedb::DbTransaction;
use tracing::info;
use uuid::Uuid;

pub(crate) use self::{materialize::MaterializationReceipt, wal_gc::WalCleanupReceipt};
pub use self::{
    materialize::MaterializationResult,
    rebase::{PendingRebase, RebaseRequest, RebaseResult},
    reconcile::{
        PreparedCommit, RECONCILIATION_ID_PROPERTY, REVISION_PROPERTY, ReconciliationInput,
        ReconciliationOutcome, ReconciliationPlan,
    },
};
use crate::{
    AcceptedIndexDelta, CatalogId, Error, LifecycleState, Metadata, Result, TableState, TxOutcome,
    WalDeletion, WalRange,
    encoding::{
        ReadyWorkKey, ReceiptPruneCursorValue, TableKey, TableRecordType, WorkerAssignmentKey,
        decode, encode,
    },
    state::{
        ClaimInspection, ClaimedLane, TableStateMachine, Target, TaskKind, record_task_failure,
    },
    wal,
};

pub(crate) const LEASE_DURATION: TimeDelta = TimeDelta::seconds(30);

const RETRY_BASE_DELAY_SECS: u64 = 5;
const MAX_RETRY_DELAY_SECS: u64 = 300;
const WAL_CLEANUP_BATCH_SIZE: usize = 128;
const RECEIPT_RETENTION: TimeDelta = TimeDelta::hours(24);
const RECEIPT_PRUNE_BATCH_SIZE: usize = 128;
const READY_CLAIM_LOOKAHEAD: usize = 8;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskToken {
    /// A unique worker process/session, not a reusable host name.
    pub worker_id: Uuid,
    pub catalog_id: CatalogId,
    pub table_uuid: Uuid,
    pub table_ident: TableIdent,
    pub attempt_id: Uuid,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Task {
    DeleteTable,
    GarbageCollectWal {
        batches: Vec<WalDeletion>,
    },
    Materialize {
        epoch: u64,
        range: WalRange,
        schema_id: i32,
    },
    RebaseIndex {
        epoch: u64,
        rebase_id: Uuid,
    },
    Reconcile {
        plan: ReconciliationPlan,
        has_deletion_vectors: bool,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskAssignment {
    pub token: TaskToken,
    pub eligible_at: Option<DateTime<Utc>>,
    pub expires_at: DateTime<Utc>,
    pub task: Task,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ClaimedTask {
    DeleteTable,
    GarbageCollectWal {
        batches: Vec<WalDeletion>,
    },
    Materialize {
        epoch: u64,
        range: WalRange,
        schema_id: i32,
        last_index_delta: Option<AcceptedIndexDelta>,
    },
    RebaseIndex {
        epoch: u64,
        applied_through: u64,
        last_index_delta: Option<AcceptedIndexDelta>,
        rebase: PendingRebase,
    },
    Reconcile(ReconciliationInput),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TaskClaim {
    pub token: TaskToken,
    pub eligible_at: Option<DateTime<Utc>>,
    pub expires_at: DateTime<Utc>,
    pub task: ClaimedTask,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct TaskClaimAttempt {
    pub(crate) claim: TaskClaim,
    pub(crate) has_more_ready: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum PollClaimOutcome {
    Claimed(Box<TaskClaimAttempt>),
    Idle {
        next_grace_at: Option<DateTime<Utc>>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WorkNotification {
    pub ready_now: bool,
    pub next_future_at: Option<DateTime<Utc>>,
    pub preferred_worker: Option<Uuid>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ReadyWorkSchedule {
    pub(crate) has_ready_now: bool,
    pub(crate) first_ready_at: Option<DateTime<Utc>>,
    pub(crate) next_eligible_at: Option<DateTime<Utc>>,
    pub(crate) preferred_worker: Option<Uuid>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskCompletion {
    DeleteTable,
    GarbageCollectWal,
    Materialize(MaterializationResult),
    RebaseIndex(RebaseResult),
    Reconcile(ReconciliationOutcome),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskFailureCode {
    ReconciliationConflict,
    TableNotFound,
    CatalogNotFound,
    TableUuidMismatch,
    SchemaNotFound,
    UnsupportedReconciliation,
    CatalogError,
    StorageError,
    MaterializationError,
    LeaseExpired,
    InternalError,
}

enum SelectedTarget {
    Chosen {
        target: Target,
        has_more_ready: bool,
    },
    None {
        next_grace_at: Option<DateTime<Utc>>,
    },
}

impl Metadata {
    /// Claims eligible work with its task input, returning any existing live claim on repeated calls.
    pub async fn claim_task(&self, worker_id: Uuid) -> Result<Option<TaskClaim>> {
        match self
            .try_claim_task_with_grace(worker_id, TimeDelta::zero())
            .await?
        {
            PollClaimOutcome::Claimed(attempt) => Ok(Some(attempt.claim)),
            PollClaimOutcome::Idle { .. } => Ok(None),
        }
    }

    /// Claims eligible work while giving sticky materializer workers `sticky_grace` before stealing.
    pub(crate) async fn try_claim_task_with_grace(
        &self,
        worker_id: Uuid,
        sticky_grace: TimeDelta,
    ) -> Result<PollClaimOutcome> {
        info!(worker.id = %worker_id, "claiming metadata task");

        self.transact(|tx| async move {
            let now = self.clock.now();
            let worker_key = WorkerAssignmentKey { worker_id }.encode();
            if let Some(bytes) = tx.get(&worker_key).await? {
                let assignment: TaskAssignment = decode(&bytes)?;
                if assignment.expires_at > now {
                    let claim = hydrate_claim(&tx, assignment).await?;
                    let scan = ReadyWorkKey::scan_through(now);
                    let has_more_ready = tx
                        .scan_prefix(scan.prefix, scan.suffix)
                        .await?
                        .next()
                        .await?
                        .is_some();
                    // In-memory visibility must not authorize WAL deletion or index recovery before durability.
                    if matches!(
                        claim.task,
                        ClaimedTask::GarbageCollectWal { .. }
                            | ClaimedTask::Materialize {
                                last_index_delta: Some(_),
                                ..
                            }
                            | ClaimedTask::RebaseIndex {
                                last_index_delta: Some(_),
                                ..
                            }
                    ) {
                        self.db.flush().await?;
                    }
                    return Ok(TxOutcome::Abort(PollClaimOutcome::Claimed(Box::new(
                        TaskClaimAttempt {
                            claim,
                            has_more_ready,
                        },
                    ))));
                }
            }

            let (target, has_more_ready) =
                match select_ready_target(&tx, now, worker_id, sticky_grace).await? {
                    SelectedTarget::Chosen {
                        target,
                        has_more_ready,
                    } => (target, has_more_ready),
                    SelectedTarget::None { next_grace_at } => {
                        return Ok(TxOutcome::Abort(PollClaimOutcome::Idle { next_grace_at }));
                    }
                };
            let table = TableKey {
                catalog_id: &target.catalog_id,
                table_uuid: target.table_uuid,
            };
            let mut machine = TableStateMachine::load_optional(&tx, table)
                .await?
                .ok_or(Error::InvalidTaskState)?;
            let Some(inspection) =
                machine.inspect_claim(target.kind, now, || self.rng.rng().gen_uuid())?
            else {
                return Ok(TxOutcome::Abort(PollClaimOutcome::Idle {
                    next_grace_at: None,
                }));
            };
            let ClaimInspection {
                lane,
                eligible_at,
                expired_at,
            } = inspection;

            if let Some(failed_at) = expired_at {
                record_task_failure(
                    &tx,
                    &table,
                    target.kind,
                    TaskFailureCode::LeaseExpired,
                    failed_at,
                )
                .await?;
            }

            let (task, claimed_task) = match lane {
                ClaimedLane::DeleteTable => (Task::DeleteTable, ClaimedTask::DeleteTable),
                ClaimedLane::GarbageCollectWal => {
                    let batches =
                        wal::read_wal_deletions(&tx, &table, WAL_CLEANUP_BATCH_SIZE).await?;
                    if batches.is_empty() {
                        return Err(Error::InvalidTaskState);
                    }
                    (
                        Task::GarbageCollectWal {
                            batches: batches.clone(),
                        },
                        ClaimedTask::GarbageCollectWal { batches },
                    )
                }
                ClaimedLane::Reconcile { plan } => {
                    match reconcile::load_reconciliation_input(
                        &tx,
                        &table,
                        machine.state(),
                        &plan,
                        true,
                    )
                    .await
                    {
                        Ok(input) => {
                            let has_deletion_vectors = !input.added_vectors.is_empty()
                                || !input.removed_vectors.is_empty();
                            (
                                Task::Reconcile {
                                    plan,
                                    has_deletion_vectors,
                                },
                                ClaimedTask::Reconcile(input),
                            )
                        }
                        Err(Error::UnsupportedReconciliation) => {
                            let attempt_id = self.rng.rng().gen_uuid();
                            let token = TaskToken {
                                worker_id,
                                catalog_id: target.catalog_id.clone(),
                                table_uuid: target.table_uuid,
                                table_ident: machine.state().table_ident.clone(),
                                attempt_id,
                            };
                            machine.assign(
                                target.kind,
                                TaskAssignment {
                                    token,
                                    eligible_at: Some(eligible_at),
                                    expires_at: now + LEASE_DURATION,
                                    task: Task::Reconcile {
                                        plan,
                                        has_deletion_vectors: false,
                                    },
                                },
                            )?;
                            machine
                                .fail(
                                    &tx,
                                    TaskKind::Reconcile,
                                    TaskFailureCode::UnsupportedReconciliation,
                                    now,
                                    retry_delay,
                                )
                                .await?;
                            let scheduled = machine.save(&tx).await?;
                            return Ok(TxOutcome::CommitAndRetry { tx, scheduled, now });
                        }
                        Err(error) => return Err(error),
                    }
                }
                ClaimedLane::RebaseIndex { rebase_id } => {
                    let epoch =
                        wal::next_materializer_epoch(&tx, &table, expired_at.is_some()).await?;
                    let rebase = rebase::load_pending_rebase(&tx, &table, rebase_id).await?;
                    let applied_through = machine.state().materialized_next;
                    let last_index_delta = machine.state().last_index_delta.clone();
                    (
                        Task::RebaseIndex { epoch, rebase_id },
                        ClaimedTask::RebaseIndex {
                            epoch,
                            applied_through,
                            last_index_delta,
                            rebase,
                        },
                    )
                }
                ClaimedLane::Materialize => {
                    let epoch =
                        wal::next_materializer_epoch(&tx, &table, expired_at.is_some()).await?;
                    let start = machine.state().materialized_next;
                    let last_index_delta = machine.state().last_index_delta.clone();
                    let (range, schema_id) =
                        wal::next_materialization_range(&tx, &table, start).await?;
                    (
                        Task::Materialize {
                            epoch,
                            range,
                            schema_id,
                        },
                        ClaimedTask::Materialize {
                            epoch,
                            range,
                            schema_id,
                            last_index_delta,
                        },
                    )
                }
            };

            let attempt_id = self.rng.rng().gen_uuid();
            let token = TaskToken {
                worker_id,
                catalog_id: target.catalog_id.clone(),
                table_uuid: target.table_uuid,
                table_ident: machine.state().table_ident.clone(),
                attempt_id,
            };
            let expires_at = now + LEASE_DURATION;
            let assignment = TaskAssignment {
                token: token.clone(),
                eligible_at: Some(eligible_at),
                expires_at,
                task,
            };

            machine.assign(target.kind, assignment)?;
            let scheduled = machine.save(&tx).await?;

            Ok(TxOutcome::scheduled(
                tx,
                PollClaimOutcome::Claimed(Box::new(TaskClaimAttempt {
                    claim: TaskClaim {
                        token,
                        eligible_at: Some(eligible_at),
                        expires_at,
                        task: claimed_task,
                    },
                    has_more_ready,
                })),
                scheduled,
                now,
            ))
        })
        .await
    }

    /// Inspects the head of the ready-work index on a read-only snapshot without loading table state.
    pub(crate) async fn peek_ready_work(&self) -> Result<ReadyWorkSchedule> {
        let snapshot = self.db.snapshot().await?;
        let now = self.clock.now();
        let scan = ReadyWorkKey::scan();
        let mut entries = snapshot.scan_prefix(scan.prefix, scan.suffix).await?;
        let Some(first) = entries.next().await? else {
            return Ok(ReadyWorkSchedule {
                has_ready_now: false,
                first_ready_at: None,
                next_eligible_at: None,
                preferred_worker: None,
            });
        };

        let first_at = ReadyWorkKey::decode_timestamp(&first.key)?;
        if first_at > now {
            return Ok(ReadyWorkSchedule {
                has_ready_now: false,
                first_ready_at: None,
                next_eligible_at: Some(first_at),
                preferred_worker: None,
            });
        }

        let first_target: Target = decode(&first.value)?;
        let preferred_worker = if first_target.kind == TaskKind::Materialize {
            let table = TableKey {
                catalog_id: &first_target.catalog_id,
                table_uuid: first_target.table_uuid,
            };
            snapshot
                .get(&table.record(TableRecordType::WalState))
                .await?
                .map(|bytes| decode::<crate::encoding::WalStateValue>(&bytes))
                .transpose()?
                .and_then(|state| state.last_worker_id)
        } else {
            None
        };

        let after_scan = ReadyWorkKey::scan_after(now);
        let mut future_entries = snapshot
            .scan_prefix(after_scan.prefix, after_scan.suffix)
            .await?;
        let next_eligible_at = future_entries
            .next()
            .await?
            .map(|entry| ReadyWorkKey::decode_timestamp(&entry.key))
            .transpose()?;

        Ok(ReadyWorkSchedule {
            has_ready_now: true,
            first_ready_at: Some(first_at),
            next_eligible_at,
            preferred_worker,
        })
    }

    /// Returns the next virtual timestamp to advance to when no live worker holds an active lease.
    #[cfg(feature = "test-util")]
    pub async fn next_idle_wakeup(
        &self,
        live_workers: &[Uuid],
        sticky_grace: TimeDelta,
    ) -> Result<Option<DateTime<Utc>>> {
        let snapshot = self.db.snapshot().await?;
        let now = self.clock.now();

        for &worker_id in live_workers {
            let key = WorkerAssignmentKey { worker_id }.encode();
            if let Some(bytes) = snapshot.get(&key).await? {
                let assignment: TaskAssignment = decode(&bytes)?;
                if assignment.expires_at > now {
                    return Ok(None);
                }
            }
        }

        let scan = ReadyWorkKey::scan();
        let mut entries = snapshot.scan_prefix(scan.prefix, scan.suffix).await?;
        let Some(first) = entries.next().await? else {
            return Ok(None);
        };

        let first_at = ReadyWorkKey::decode_timestamp(&first.key)?;
        if first_at > now {
            return Ok(Some(first_at));
        }
        if first_at + sticky_grace > now {
            return Ok(Some(first_at + sticky_grace));
        }

        Ok(Some(now + TimeDelta::seconds(1)))
    }

    /// Renews the current attempt without allowing an expired worker to regain ownership.
    pub async fn heartbeat_task(&self, token: &TaskToken) -> Result<TaskAssignment> {
        info!(catalog.id = %token.catalog_id, table.uuid = %token.table_uuid, "heartbeating metadata task");

        let table = TableKey::for_token(token);
        self.transact(|tx| async move {
            let now = self.clock.now();
            let (work, assignment) = self.active_assignment(&tx, token).await?;
            let mut machine = TableStateMachine::from_state(table, work);
            let updated = machine.heartbeat(assignment.task.kind(), now + LEASE_DURATION)?;
            let scheduled = machine.save(&tx).await?;

            Ok(TxOutcome::scheduled(tx, updated, scheduled, now))
        })
        .await
    }

    /// Completes an active task attempt with its variant-specific outcome.
    pub async fn complete_task(&self, token: &TaskToken, completion: TaskCompletion) -> Result<()> {
        match completion {
            TaskCompletion::DeleteTable => self.complete_delete_table(token).await,
            TaskCompletion::GarbageCollectWal => self.complete_wal_cleanup(token).await,
            TaskCompletion::Materialize(result) => {
                self.complete_materialization(token, result).await
            }
            TaskCompletion::RebaseIndex(result) => self.complete_rebase(token, result).await,
            TaskCompletion::Reconcile(ReconciliationOutcome::Commit(commit)) => {
                self.complete_reconciliation(token, commit).await
            }
            TaskCompletion::Reconcile(ReconciliationOutcome::Rebase(request)) => {
                self.request_rebase(token, request).await
            }
        }
    }

    /// Releases a failed attempt, records its failure code, and schedules retry with backoff.
    pub async fn fail_task(&self, token: &TaskToken, failure: TaskFailureCode) -> Result<()> {
        info!(catalog.id = %token.catalog_id, table.uuid = %token.table_uuid, "failing metadata task");

        let table = TableKey::for_token(token);
        self.transact(|tx| async move {
            let now = self.clock.now();
            if self.ignore_task_result(&tx, token).await? {
                return Ok(TxOutcome::Abort(()));
            }
            let (work, assignment) = self.active_assignment(&tx, token).await?;
            let mut machine = TableStateMachine::from_state(table, work);
            machine
                .fail(&tx, assignment.task.kind(), failure, now, retry_delay)
                .await?;
            let scheduled = machine.save(&tx).await?;

            Ok(TxOutcome::scheduled(tx, (), scheduled, now))
        })
        .await
    }

    /// Prunes a bounded page of expired receipts from each family atomically.
    pub(super) async fn prune_completion_receipts(
        &self,
        tx: &DbTransaction,
        token: &TaskToken,
        now: DateTime<Utc>,
    ) -> Result<()> {
        let table = TableKey::for_token(token);
        for kind in [
            TableRecordType::MaterializationReceipt,
            TableRecordType::WalCleanupReceipt,
        ] {
            let cursor_key = table.receipt_prune_cursor(kind);
            let mut scan = table.scan(kind);
            if let Some(bytes) = tx.get(&cursor_key).await? {
                let cursor: ReceiptPruneCursorValue = decode(&bytes)?;
                scan.suffix.0 = Bound::Excluded(cursor.key_suffix);
            }
            let prefix_len = scan.prefix.len();
            let mut entries = tx.scan_prefix(scan.prefix, scan.suffix).await?;
            let mut cursor = None;
            for _ in 0..RECEIPT_PRUNE_BATCH_SIZE {
                let Some(entry) = entries.next().await? else {
                    cursor = None;
                    break;
                };
                cursor = Some(entry.key.slice(prefix_len..));
                let completed_at = if kind == TableRecordType::MaterializationReceipt {
                    decode::<MaterializationReceipt>(&entry.value)?.completed_at
                } else {
                    decode::<WalCleanupReceipt>(&entry.value)?.completed_at
                };
                if receipt_expired(completed_at, now) {
                    tx.delete(entry.key)?;
                }
            }
            if let Some(key_suffix) = cursor {
                tx.put(cursor_key, encode(&ReceiptPruneCursorValue { key_suffix }))?;
            } else {
                tx.delete(cursor_key)?;
            }
        }
        Ok(())
    }

    /// Loads the active table state and verifies that `token` still owns a live assignment.
    pub(super) async fn active_assignment(
        &self,
        tx: &DbTransaction,
        token: &TaskToken,
    ) -> Result<(TableState, TaskAssignment)> {
        let state: TableState = decode(
            &tx.get(TableKey::for_token(token).record(TableRecordType::TableState))
                .await?
                .ok_or(Error::TaskFenced)?,
        )?;
        let worker: TaskAssignment = decode(
            &tx.get(WorkerAssignmentKey::for_token(token).encode())
                .await?
                .ok_or(Error::TaskFenced)?,
        )?;
        let assignment = state
            .lane_assignment(worker.task.kind())
            .ok_or(Error::TaskFenced)?;
        if assignment != &worker || worker.token != *token || worker.expires_at <= self.clock.now()
        {
            return Err(Error::TaskFenced);
        }
        Ok((state, worker))
    }

    /// Returns whether task outcomes for `token` should be ignored because the table is deleting or deleted.
    pub(super) async fn ignore_task_result(
        &self,
        tx: &DbTransaction,
        token: &TaskToken,
    ) -> Result<bool> {
        let Some(bytes) = tx
            .get(TableKey::for_token(token).record(TableRecordType::TableState))
            .await?
        else {
            self.db.flush().await?;
            return Ok(true);
        };
        let state: TableState = decode(&bytes)?;
        let ignored = match &state.lifecycle {
            LifecycleState::Deleting { task } => {
                task.assignment().map(|assignment| &assignment.token) != Some(token)
            }
            LifecycleState::Active { .. } | LifecycleState::Halted { .. } => false,
        };
        if ignored {
            self.db.flush().await?;
        }
        Ok(ignored)
    }
}

impl ClaimedTask {
    /// Returns the task kind used in tracing fields.
    pub fn task_kind(&self) -> &'static str {
        match self {
            Self::DeleteTable => "delete_table",
            Self::GarbageCollectWal { .. } => "garbage_collect_wal",
            Self::Materialize { .. } => "materialize",
            Self::RebaseIndex { .. } => "rebase_index",
            Self::Reconcile(_) => "reconcile",
        }
    }
}

impl TaskFailureCode {
    /// Returns whether this failure requires external intervention instead of transient retries.
    pub fn is_non_transient(self) -> bool {
        matches!(
            self,
            Self::ReconciliationConflict
                | Self::TableNotFound
                | Self::CatalogNotFound
                | Self::TableUuidMismatch
                | Self::SchemaNotFound
                | Self::UnsupportedReconciliation
        )
    }

    /// Returns whether resolving or updating the table binding can unhalt this failure.
    pub(crate) fn is_resolved_by_table_lookup(self) -> bool {
        matches!(
            self,
            Self::TableNotFound | Self::TableUuidMismatch | Self::CatalogNotFound
        )
    }

    /// Returns a sanitized user-facing description of the failure.
    pub fn message(self) -> &'static str {
        match self {
            Self::ReconciliationConflict => {
                "Iceberg table metadata changed concurrently outside Airfoil."
            }
            Self::TableNotFound => "Table was not found in the Iceberg catalog.",
            Self::CatalogNotFound => "Catalog configuration was not found.",
            Self::TableUuidMismatch => "Iceberg table UUID no longer matches the tracked table.",
            Self::SchemaNotFound => {
                "Schema referenced by pending WAL data was not found on the Iceberg table."
            }
            Self::UnsupportedReconciliation => {
                "Reconciliation encountered an unsupported file removal."
            }
            Self::CatalogError => "Failed to communicate with the Iceberg catalog.",
            Self::StorageError => "Failed to access object storage.",
            Self::MaterializationError => "Failed to materialize pending WAL batches.",
            Self::LeaseExpired => "Worker lease expired before the task completed.",
            Self::InternalError => "Task failed due to an internal error.",
        }
    }
}

impl Task {
    /// Returns the task kind used in tracing fields.
    pub fn task_kind(&self) -> &'static str {
        match self {
            Self::DeleteTable => "delete_table",
            Self::GarbageCollectWal { .. } => "garbage_collect_wal",
            Self::Materialize { .. } => "materialize",
            Self::RebaseIndex { .. } => "rebase_index",
            Self::Reconcile { .. } => "reconcile",
        }
    }

    pub(crate) fn kind(&self) -> TaskKind {
        match self {
            Self::DeleteTable => TaskKind::DeleteTable,
            Self::GarbageCollectWal { .. } => TaskKind::GarbageCollectWal,
            Self::Materialize { .. } | Self::RebaseIndex { .. } => TaskKind::Materialize,
            Self::Reconcile { .. } => TaskKind::Reconcile,
        }
    }
}

pub(super) fn receipt_expired(completed_at: DateTime<Utc>, now: DateTime<Utc>) -> bool {
    now - completed_at >= RECEIPT_RETENTION
}

async fn select_ready_target(
    tx: &DbTransaction,
    now: DateTime<Utc>,
    worker_id: Uuid,
    sticky_grace: TimeDelta,
) -> Result<SelectedTarget> {
    let scan = ReadyWorkKey::scan_through(now);
    let mut ready = tx.scan_prefix(scan.prefix, scan.suffix).await?;
    let mut candidates = Vec::with_capacity(READY_CLAIM_LOOKAHEAD);

    while candidates.len() < READY_CLAIM_LOOKAHEAD {
        let Some(entry) = ready.next().await? else {
            break;
        };
        let ready_at = ReadyWorkKey::decode_timestamp(&entry.key)?;
        let target: Target = decode(&entry.value)?;
        candidates.push((ready_at, target));
    }

    if candidates.is_empty() {
        return Ok(SelectedTarget::None {
            next_grace_at: None,
        });
    }

    let more_beyond_window =
        candidates.len() == READY_CLAIM_LOOKAHEAD && ready.next().await?.is_some();
    let total_candidates = candidates.len();
    let mut best_idx = None;
    let mut best_rank = u8::MAX;
    let mut next_grace_at: Option<DateTime<Utc>> = None;

    for (idx, (ready_at, candidate)) in candidates.iter().enumerate() {
        let rank = target_affinity_rank(tx, candidate, worker_id).await?;
        if rank == 2 && sticky_grace > TimeDelta::zero() {
            let grace_until = *ready_at + sticky_grace;
            if now < grace_until {
                next_grace_at = Some(next_grace_at.map_or(grace_until, |cur| cur.min(grace_until)));
                continue;
            }
        }
        if rank < best_rank {
            best_rank = rank;
            best_idx = Some(idx);
            if best_rank == 0 {
                break;
            }
        }
    }

    let Some(idx) = best_idx else {
        return Ok(SelectedTarget::None { next_grace_at });
    };

    Ok(SelectedTarget::Chosen {
        target: candidates.swap_remove(idx).1,
        has_more_ready: total_candidates > 1 || more_beyond_window,
    })
}

async fn target_affinity_rank(tx: &DbTransaction, target: &Target, worker_id: Uuid) -> Result<u8> {
    if target.kind != TaskKind::Materialize {
        return Ok(1);
    }

    let table = TableKey {
        catalog_id: &target.catalog_id,
        table_uuid: target.table_uuid,
    };
    Ok(match wal::last_materializer_worker(tx, &table).await? {
        Some(sticky) if sticky == worker_id => 0,
        None => 1,
        Some(_) => 2,
    })
}

async fn hydrate_claim(tx: &DbTransaction, assignment: TaskAssignment) -> Result<TaskClaim> {
    let table = TableKey::for_token(&assignment.token);
    let state: TableState = decode(
        &tx.get(table.record(TableRecordType::TableState))
            .await?
            .ok_or(Error::InvalidTaskState)?,
    )?;
    let task = match assignment.task {
        Task::DeleteTable => ClaimedTask::DeleteTable,
        Task::GarbageCollectWal { batches } => ClaimedTask::GarbageCollectWal { batches },
        Task::Materialize {
            epoch,
            range,
            schema_id,
        } => ClaimedTask::Materialize {
            epoch,
            range,
            schema_id,
            last_index_delta: state.last_index_delta,
        },
        Task::RebaseIndex { epoch, rebase_id } => {
            if state.pending_rebase() != Some(rebase_id) {
                return Err(Error::InvalidTaskState);
            }
            let rebase = rebase::load_pending_rebase(tx, &table, rebase_id).await?;
            ClaimedTask::RebaseIndex {
                epoch,
                applied_through: state.materialized_next,
                last_index_delta: state.last_index_delta,
                rebase,
            }
        }
        Task::Reconcile { plan, .. } => {
            let input =
                reconcile::load_reconciliation_input(tx, &table, &state, &plan, false).await?;
            ClaimedTask::Reconcile(input)
        }
    };

    Ok(TaskClaim {
        token: assignment.token,
        eligible_at: assignment.eligible_at,
        expires_at: assignment.expires_at,
        task,
    })
}

fn retry_delay(consecutive_failures: u32) -> TimeDelta {
    let shift = consecutive_failures.saturating_sub(1).min(16);
    let delay_secs = RETRY_BASE_DELAY_SECS
        .saturating_mul(1_u64 << shift)
        .min(MAX_RETRY_DELAY_SECS);
    // PANIC: delay_secs is capped at MAX_RETRY_DELAY_SECS which fits in i64.
    TimeDelta::seconds(i64::try_from(delay_secs).expect("capped retry delay fits in i64"))
}
