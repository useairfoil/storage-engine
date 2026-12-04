use std::{
    collections::{BTreeMap, HashSet},
    ops::Bound,
    time::Duration,
};

use chrono::{DateTime, TimeDelta, Utc};
use iceberg::{TableIdent, spec::DataFileFormat};
use se_common::id::IdGenerator;
use serde::{Deserialize, Serialize};
use slatedb::{DbTransaction, ErrorKind, IsolationLevel};
use tracing::info;
use uuid::Uuid;

use crate::{
    BatchMetadata, CatalogId, Error, IndexRebaseDelta, LifecycleState, Metadata, RebaseRequest,
    RebaseResult, ReconciliationPlan, Result, TableState,
    encoding::{
        ReadyWorkKey, ReceiptPruneCursorValue, TableKey, TableRecordType, WalStateValue,
        WorkerAssignmentKey, decode, encode,
    },
    state::{ClaimedLane, TableStateMachine},
};

pub const CHECKPOINT_INTERVAL_PROPERTY: &str = "airfoil.checkpoint.interval-sec";

pub(crate) const DEFAULT_CHECKPOINT_INTERVAL_SEC: u64 = 60;
pub(crate) const RECONCILIATION_DELAY: TimeDelta = TimeDelta::seconds(5);
pub(crate) const WAL_CLEANUP_DELAY: TimeDelta = TimeDelta::seconds(60);

const LEASE_DURATION: TimeDelta = TimeDelta::seconds(30);
const RETRY_BASE_DELAY_SECS: u64 = 5;
const MAX_RETRY_DELAY_SECS: u64 = 300;
const WAL_CLEANUP_BATCH_SIZE: usize = 128;
const RECEIPT_RETENTION: TimeDelta = TimeDelta::hours(24);
const RECEIPT_PRUNE_BATCH_SIZE: usize = 128;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct WalRange {
    pub start: u64,
    /// Exclusive upper bound.
    pub end: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WalDeletion {
    pub sequence: u64,
    pub metadata: BatchMetadata,
    pub queued_at: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DataFileMetadata {
    pub path: String,
    pub format: DataFileFormat,
    pub size: u64,
    pub num_rows: u64,
    pub partition_spec_id: i32,
    /// Iceberg-encoded values keyed by partition field ID; None represents null.
    #[serde(deserialize_with = "deserialize_field_map")]
    pub partition: BTreeMap<i32, Option<Vec<u8>>>,
    pub sort_order_id: Option<i64>,
    #[serde(deserialize_with = "deserialize_field_map")]
    pub column_sizes: BTreeMap<i32, u64>,
    #[serde(deserialize_with = "deserialize_field_map")]
    pub value_counts: BTreeMap<i32, u64>,
    #[serde(deserialize_with = "deserialize_field_map")]
    pub null_value_counts: BTreeMap<i32, u64>,
    #[serde(deserialize_with = "deserialize_field_map")]
    pub nan_value_counts: BTreeMap<i32, u64>,
    /// Iceberg single-value binary encodings keyed by schema field ID.
    #[serde(deserialize_with = "deserialize_field_map")]
    pub lower_bounds: BTreeMap<i32, Vec<u8>>,
    #[serde(deserialize_with = "deserialize_field_map")]
    pub upper_bounds: BTreeMap<i32, Vec<u8>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeletionVectorMetadata {
    pub puffin_path: String,
    pub target_file: String,
    pub cardinality: u64,
    pub file_size: u64,
    pub offset: u64,
    pub length: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeletionVectorReplacement {
    pub previous: Option<DeletionVectorMetadata>,
    pub current: DeletionVectorMetadata,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MaterializationResult {
    pub range: WalRange,
    pub schema_id: i32,
    #[serde(default)]
    pub index_delta: Option<Uuid>,
    pub data_files: Vec<DataFileMetadata>,
    /// Each current vector includes all earlier deletions for its target file.
    pub deletion_vectors: Vec<DeletionVectorReplacement>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IndexDelta {
    pub id: Uuid,
    pub range: WalRange,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MaterializationInput {
    pub deltas: Vec<IndexDelta>,
    #[serde(default)]
    pub rebase_deltas: Vec<IndexRebaseDelta>,
}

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
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskAssignment {
    pub token: TaskToken,
    #[serde(default)]
    pub eligible_at: Option<DateTime<Utc>>,
    pub expires_at: DateTime<Utc>,
    pub task: Task,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TaskAssignmentResponse {
    #[serde(flatten)]
    pub assignment: TaskAssignment,
    pub timeout: Duration,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case")]
pub enum TaskRequest {
    CompleteWalCleanup {
        token: TaskToken,
    },
    CompleteDeleteTable {
        token: TaskToken,
    },
    Claim {
        worker_id: Uuid,
    },
    Heartbeat {
        token: TaskToken,
    },
    CompleteMaterialization {
        token: TaskToken,
        result: MaterializationResult,
    },
    MaterializationInput {
        token: TaskToken,
        applied_through: u64,
        #[serde(default)]
        rebase_seq: u64,
    },
    RequestRebase {
        token: TaskToken,
        request: RebaseRequest,
    },
    RebaseInput {
        token: TaskToken,
        applied_through: u64,
        rebase_seq: u64,
    },
    CompleteRebase {
        token: TaskToken,
        result: RebaseResult,
    },
    ReconciliationInput {
        token: TaskToken,
    },
    CompleteReconciliation {
        token: TaskToken,
        commit: crate::PreparedCommit,
    },
    Fail {
        token: TaskToken,
        #[serde(default)]
        failure: Option<TaskFailureCode>,
    },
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

#[derive(Serialize, Deserialize)]
pub(crate) struct MaterializationReceipt {
    pub(crate) token: TaskToken,
    pub(crate) result: MaterializationResult,
    pub(crate) completed_at: DateTime<Utc>,
}

#[derive(Serialize, Deserialize)]
pub(crate) struct WalCleanupReceipt {
    pub(crate) token: TaskToken,
    pub(crate) completed_at: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct PersistedTaskFailure {
    pub(crate) code: TaskFailureCode,
    pub(crate) failed_at: DateTime<Utc>,
    pub(crate) consecutive_failures: u32,
}

impl From<TaskAssignment> for TaskAssignmentResponse {
    fn from(assignment: TaskAssignment) -> Self {
        Self {
            assignment,
            // PANIC: The constant lease duration is positive and fits in Duration.
            timeout: LEASE_DURATION.to_std().expect("positive lease duration"),
        }
    }
}

impl Metadata {
    /// Claims eligible work, returning the same live assignment on repeated worker requests.
    pub async fn claim_task(&self, worker_id: Uuid) -> Result<Option<TaskAssignment>> {
        info!(worker.id = %worker_id, "claiming metadata task");

        loop {
            let tx = self.db.begin(IsolationLevel::SerializableSnapshot).await?;
            let now = self.clock.now();
            let worker_key = WorkerAssignmentKey { worker_id }.encode();
            if let Some(bytes) = tx.get(&worker_key).await? {
                let assignment: TaskAssignment = decode(&bytes)?;
                if assignment.expires_at > now {
                    // Assignment visibility alone does not make its deletion authority durable.
                    if matches!(assignment.task, Task::GarbageCollectWal { .. }) {
                        self.db.flush().await?;
                    }
                    return Ok(Some(assignment));
                }
            }

            let scan = ReadyWorkKey::scan();
            let mut ready = tx.scan_prefix(scan.prefix, scan.suffix).await?;
            let Some(entry) = ready.next().await? else {
                return Ok(None);
            };
            let target: Target = decode(&entry.value)?;
            let table = TableKey {
                catalog_id: &target.catalog_id,
                table_uuid: target.table_uuid,
            };
            let mut machine = TableStateMachine::load_optional(&tx, table)
                .await?
                .ok_or(Error::InvalidTaskState)?;
            let Some(inspection) =
                machine.inspect_claim(target.kind, now, || rand::rng().gen_uuid())?
            else {
                return Ok(None);
            };
            let crate::state::ClaimInspection {
                lane,
                eligible_at,
                expired_at,
            } = inspection;

            if let Some(failed_at) = expired_at {
                let failure_key = table.task_failure(target.kind);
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
                        code: TaskFailureCode::LeaseExpired,
                        failed_at,
                        consecutive_failures,
                    })?,
                )?;
            }

            let task = match lane {
                ClaimedLane::DeleteTable => Task::DeleteTable,
                ClaimedLane::GarbageCollectWal => {
                    let scan = table.scan(TableRecordType::WalDeletion);
                    let mut scan = tx.scan_prefix(scan.prefix, scan.suffix).await?;
                    let mut batches = Vec::new();
                    while batches.len() < WAL_CLEANUP_BATCH_SIZE {
                        let Some(entry) = scan.next().await? else {
                            break;
                        };
                        batches.push(decode(&entry.value)?);
                    }
                    if batches.is_empty() {
                        return Err(Error::InvalidTaskState);
                    }
                    Task::GarbageCollectWal { batches }
                }
                ClaimedLane::Reconcile { plan } => Task::Reconcile { plan },
                ClaimedLane::RebaseIndex { rebase_id } => {
                    let epoch = next_materializer_epoch(&tx, &table).await?;
                    Task::RebaseIndex { epoch, rebase_id }
                }
                ClaimedLane::Materialize => {
                    let epoch = next_materializer_epoch(&tx, &table).await?;
                    let start = machine.state().materialized_next;
                    let scan = table.wal_batches(start..);
                    let mut batches = tx.scan_prefix(scan.prefix, scan.suffix).await?;
                    let mut schema_id = None;
                    let mut end = start;
                    while let Some(batch) = batches.next().await? {
                        let descriptor: BatchMetadata = decode(&batch.value)?;
                        if schema_id.is_some_and(|id| id != descriptor.schema_id) {
                            break;
                        }
                        schema_id = Some(descriptor.schema_id);
                        end = end.checked_add(1).ok_or(Error::WalSequenceExhausted)?;
                    }
                    Task::Materialize {
                        epoch,
                        range: WalRange { start, end },
                        schema_id: schema_id.ok_or(Error::InvalidTaskState)?,
                    }
                }
            };

            let assignment = TaskAssignment {
                token: TaskToken {
                    worker_id,
                    catalog_id: target.catalog_id.clone(),
                    table_uuid: target.table_uuid,
                    table_ident: machine.state().table_ident.clone(),
                    attempt_id: rand::rng().gen_uuid(),
                },
                eligible_at: Some(eligible_at),
                expires_at: now + LEASE_DURATION,
                task,
            };

            machine.assign(target.kind, assignment.clone())?;
            machine.save(&tx).await?;

            match tx.commit().await {
                Ok(handle) => {
                    if let Some(handle) = handle {
                        handle.await_durable().await?;
                    }
                    return Ok(Some(assignment));
                }
                Err(error) if error.kind() == ErrorKind::Transaction => continue,
                Err(error) => return Err(error.into()),
            }
        }
    }

    /// Removes deleted WAL candidates after the assigned batch succeeds, allowing exact retries.
    pub async fn complete_wal_cleanup(&self, token: &TaskToken) -> Result<()> {
        let table = TableKey::for_token(token);
        loop {
            let tx = self.db.begin(IsolationLevel::SerializableSnapshot).await?;
            let now = self.clock.now();
            if self.ignore_task_result(&tx, token).await? {
                return Ok(());
            }
            let receipt_key = table.wal_cleanup_receipt(token.attempt_id);
            if let Some(bytes) = tx.get(&receipt_key).await? {
                let receipt: WalCleanupReceipt = decode(&bytes)?;
                if receipt.token != *token {
                    return Err(Error::InvalidTaskResult);
                }
                if receipt_expired(receipt.completed_at, now) {
                    return Err(Error::TaskFenced);
                }
                self.db.flush().await?;
                return Ok(());
            }
            let (work, assignment) = self.active_assignment(&tx, token).await?;
            let Task::GarbageCollectWal { batches } = assignment.task else {
                return Err(Error::InvalidTaskResult);
            };
            self.prune_completion_receipts(&tx, token, now).await?;
            for batch in batches {
                tx.delete(table.wal_deletion(batch.sequence))?;
            }
            let scan = table.scan(TableRecordType::WalDeletion);
            let mut remaining = tx.scan_prefix(scan.prefix, scan.suffix).await?;
            let has_remaining = remaining.next().await?.is_some();

            let mut machine = TableStateMachine::from_state(table, work);
            machine.complete_wal_cleanup(&tx, has_remaining, self.clock.now())?;
            tx.put(
                receipt_key,
                encode(&WalCleanupReceipt {
                    token: token.clone(),
                    completed_at: now,
                })?,
            )?;
            machine.save(&tx).await?;
            match tx.commit().await {
                Ok(handle) => {
                    if let Some(handle) = handle {
                        handle.await_durable().await?;
                    }
                    return Ok(());
                }
                Err(error) if error.kind() == ErrorKind::Transaction => continue,
                Err(error) => return Err(error.into()),
            }
        }
    }

    /// Renews the current attempt without allowing an expired worker to regain ownership.
    pub async fn heartbeat_task(&self, token: &TaskToken) -> Result<TaskAssignment> {
        info!(catalog.id = %token.catalog_id, table.uuid = %token.table_uuid, "heartbeating metadata task");

        let table = TableKey::for_token(token);
        loop {
            let tx = self.db.begin(IsolationLevel::SerializableSnapshot).await?;
            let now = self.clock.now();
            let (work, assignment) = self.active_assignment(&tx, token).await?;
            let mut machine = TableStateMachine::from_state(table, work);
            let updated = machine.heartbeat(assignment.task.kind(), now + LEASE_DURATION)?;
            machine.save(&tx).await?;
            match tx.commit().await {
                Ok(handle) => {
                    if let Some(handle) = handle {
                        handle.await_durable().await?;
                    }
                    return Ok(updated);
                }
                Err(error) if error.kind() == ErrorKind::Transaction => continue,
                Err(error) => return Err(error.into()),
            }
        }
    }

    /// Atomically accepts files and index deltas with WAL acknowledgment, allowing exact retries.
    pub async fn complete_materialization(
        &self,
        token: &TaskToken,
        result: MaterializationResult,
    ) -> Result<()> {
        info!(catalog.id = %token.catalog_id, table.uuid = %token.table_uuid, "completing materialization");

        let table = TableKey::for_token(token);
        loop {
            let tx = self.db.begin(IsolationLevel::SerializableSnapshot).await?;
            let now = self.clock.now();
            if self.ignore_task_result(&tx, token).await? {
                return Ok(());
            }
            validate_result(&result)?;
            if result.index_delta.is_some_and(|id| id != token.attempt_id) {
                return Err(Error::InvalidTaskResult);
            }
            let receipt_key = table.materialization_receipt(token.attempt_id);
            if let Some(bytes) = tx.get(&receipt_key).await? {
                let receipt: MaterializationReceipt = decode(&bytes)?;
                if receipt.token != *token || receipt.result != result {
                    return Err(Error::InvalidTaskResult);
                }
                if receipt_expired(receipt.completed_at, now) {
                    return Err(Error::TaskFenced);
                }
                // Reading an in-memory receipt must not authorize index application early.
                self.db.flush().await?;
                return Ok(());
            }
            let (work, assignment) = self.active_assignment(&tx, token).await?;
            let Task::Materialize {
                range, schema_id, ..
            } = assignment.task
            else {
                return Err(Error::InvalidTaskResult);
            };
            if result.range != range || result.schema_id != schema_id {
                return Err(Error::InvalidTaskResult);
            }
            self.prune_completion_receipts(&tx, token, now).await?;
            let revision = work
                .desired_revision
                .checked_add(1)
                .ok_or(Error::TableRevisionExhausted)?;
            crate::files::apply_materialization(&tx, token, &result, revision).await?;
            tx.put(
                receipt_key,
                encode(&MaterializationReceipt {
                    token: token.clone(),
                    result: result.clone(),
                    completed_at: now,
                })?,
            )?;
            if let Some(id) = result.index_delta {
                let delta_key = table.index_delta(range.start);
                // TODO: prune accepted references after durable application acknowledgment.
                tx.put(delta_key, encode(&IndexDelta { id, range })?)?;
            }
            let scan = table.wal_batches(range.start..range.end);
            let mut batches = tx.scan_prefix(scan.prefix, scan.suffix).await?;
            while let Some(batch) = batches.next().await? {
                let sequence = table.wal_sequence(&batch.key)?;
                tx.put(
                    table.wal_deletion(sequence),
                    encode(&WalDeletion {
                        sequence,
                        metadata: decode(&batch.value)?,
                        queued_at: now,
                    })?,
                )?;
                tx.delete(batch.key)?;
            }
            let state: WalStateValue = decode(
                &tx.get(table.record(TableRecordType::WalState))
                    .await?
                    .ok_or(Error::InvalidTaskState)?,
            )?;

            let mut machine = TableStateMachine::from_state(table, work);
            machine.complete_materialization(&tx, range.end, revision, state.next_sequence, now)?;
            machine.save(&tx).await?;
            match tx.commit().await {
                Ok(handle) => {
                    if let Some(handle) = handle {
                        handle.await_durable().await?;
                    }
                    return Ok(());
                }
                Err(error) if error.kind() == ErrorKind::Transaction => continue,
                Err(error) => return Err(error.into()),
            }
        }
    }

    /// Returns accepted index deltas needed before the active materialization range.
    pub async fn materialization_input(
        &self,
        token: &TaskToken,
        applied_through: u64,
        rebase_seq: u64,
    ) -> Result<MaterializationInput> {
        info!(
            catalog.id = %token.catalog_id,
            table.uuid = %token.table_uuid,
            args.applied_through = applied_through,
            args.rebase_seq = rebase_seq,
            "reading materialization input"
        );

        let tx = self.db.begin(IsolationLevel::SerializableSnapshot).await?;
        let (work, assignment) = self.active_assignment(&tx, token).await?;
        let Task::Materialize { range, .. } = assignment.task else {
            return Err(Error::InvalidTaskResult);
        };
        if applied_through > range.start || rebase_seq > work.index_rebase_seq {
            return Err(Error::InvalidTaskResult);
        }
        let table = TableKey::for_token(token);
        let deltas = self
            .read_index_deltas(&tx, &table, applied_through, range.start)
            .await?;
        let rebase_deltas = self
            .read_index_rebase_deltas(&tx, &table, rebase_seq, range.start)
            .await?;
        // A concurrent completion may be visible before its durability wait finishes.
        self.db.flush().await?;
        Ok(MaterializationInput {
            deltas,
            rebase_deltas,
        })
    }

    /// Releases a failed attempt, records its failure code, and schedules retry with backoff.
    pub async fn fail_task(&self, token: &TaskToken, failure: TaskFailureCode) -> Result<()> {
        info!(catalog.id = %token.catalog_id, table.uuid = %token.table_uuid, "failing metadata task");

        let table = TableKey::for_token(token);
        loop {
            let tx = self.db.begin(IsolationLevel::SerializableSnapshot).await?;
            let now = self.clock.now();
            if self.ignore_task_result(&tx, token).await? {
                return Ok(());
            }
            let (work, assignment) = self.active_assignment(&tx, token).await?;
            let mut machine = TableStateMachine::from_state(table, work);
            machine
                .fail(&tx, assignment.task.kind(), failure, now, retry_delay)
                .await?;
            machine.save(&tx).await?;
            match tx.commit().await {
                Ok(handle) => {
                    if let Some(handle) = handle {
                        handle.await_durable().await?;
                    }
                    return Ok(());
                }
                Err(error) if error.kind() == ErrorKind::Transaction => continue,
                Err(error) => return Err(error.into()),
            }
        }
    }

    /// Prunes a bounded page of expired receipts from each family atomically.
    pub(crate) async fn prune_completion_receipts(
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
                tx.put(cursor_key, encode(&ReceiptPruneCursorValue { key_suffix })?)?;
            } else {
                tx.delete(cursor_key)?;
            }
        }
        Ok(())
    }

    pub(crate) async fn active_assignment(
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

    pub(crate) async fn ignore_task_result(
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

async fn next_materializer_epoch(tx: &DbTransaction, table: &TableKey<'_>) -> Result<u64> {
    let state_key = table.record(TableRecordType::WalState);
    let mut state: WalStateValue = tx
        .get(&state_key)
        .await?
        .map(|bytes| decode(&bytes))
        .transpose()?
        .unwrap_or_default();
    state.materializer_epoch = state
        .materializer_epoch
        .checked_add(1)
        .ok_or(Error::WalEpochExhausted)?;
    tx.put(state_key, encode(&state)?)?;

    Ok(state.materializer_epoch)
}

fn retry_delay(consecutive_failures: u32) -> TimeDelta {
    let shift = consecutive_failures.saturating_sub(1).min(16);
    let delay_secs = RETRY_BASE_DELAY_SECS
        .saturating_mul(1_u64 << shift)
        .min(MAX_RETRY_DELAY_SECS);
    // PANIC: delay_secs is capped at MAX_RETRY_DELAY_SECS which fits in i64.
    TimeDelta::seconds(i64::try_from(delay_secs).expect("capped retry delay fits in i64"))
}

fn receipt_expired(completed_at: DateTime<Utc>, now: DateTime<Utc>) -> bool {
    now - completed_at >= RECEIPT_RETENTION
}

// Tagged enums buffer JSON objects, losing serde_json's numeric map-key conversion.
fn deserialize_field_map<'de, D, T>(
    deserializer: D,
) -> std::result::Result<BTreeMap<i32, T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    BTreeMap::<String, T>::deserialize(deserializer)?
        .into_iter()
        .map(|(field, value)| Ok((field.parse().map_err(serde::de::Error::custom)?, value)))
        .collect()
}

fn validate_result(result: &MaterializationResult) -> Result<()> {
    let mut paths = HashSet::new();
    let mut targets = HashSet::new();
    if result.range.start >= result.range.end
        || result
            .data_files
            .iter()
            .any(|file| file.path.is_empty() || !paths.insert(&file.path))
        || result.deletion_vectors.iter().any(|replacement| {
            let vector = &replacement.current;
            vector.puffin_path.is_empty()
                || vector.target_file.is_empty()
                || !targets.insert(&vector.target_file)
                || vector.length == 0
                || vector
                    .offset
                    .checked_add(vector.length)
                    .is_none_or(|end| end > vector.file_size)
                || replacement
                    .previous
                    .as_ref()
                    .is_some_and(|previous| previous.target_file != vector.target_file)
        })
    {
        return Err(Error::InvalidTaskResult);
    }
    Ok(())
}
