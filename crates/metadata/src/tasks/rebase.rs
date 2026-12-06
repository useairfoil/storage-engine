use std::collections::HashSet;

use iceberg::spec::DataFileFormat;
use se_common::id::IdGenerator;
use serde::{Deserialize, Serialize};
use slatedb::DbTransaction;
use tracing::info;
use uuid::Uuid;

use crate::{
    AcceptedIndexDelta, DeletionVectorMetadata, DeletionVectorReplacement, Error, ExternalDataFile,
    IndexRebaseDelta, Metadata, Result, TableState, Task, TaskToken, TxOutcome,
    encoding::{KvRead, TableKey, TableRecordType},
    files::{self, UpsertRebaseChanges},
    state::{RebaseCompletion, TableStateMachine},
    wal,
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RebaseRequest {
    pub base_snapshot_id: Option<i64>,
    pub target_snapshot_id: i64,
    pub target_schema_id: i32,
    pub requires_index_rebase: bool,
    pub removed_data_files: Vec<String>,
    pub added_data_files: Vec<ExternalDataFile>,
    pub removed_delete_files: Vec<DeletionVectorMetadata>,
    pub added_delete_files: Vec<DeletionVectorMetadata>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingRebase {
    pub id: Uuid,
    pub base_revision: u64,
    pub base_snapshot_id: Option<i64>,
    pub target_snapshot_id: i64,
    pub target_schema_id: i32,
    pub removed_data_files: Vec<String>,
    pub added_data_files: Vec<ExternalDataFile>,
    pub removed_delete_files: Vec<DeletionVectorMetadata>,
    pub added_delete_files: Vec<DeletionVectorMetadata>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RebaseResult {
    pub rebase_id: Uuid,
    pub index_delta: Uuid,
    pub deletion_vectors: Vec<DeletionVectorReplacement>,
}

impl Metadata {
    /// Records an external Iceberg rewrite, rebasing directly or scheduling an index rebase.
    pub(super) async fn request_rebase(
        &self,
        token: &TaskToken,
        request: RebaseRequest,
    ) -> Result<()> {
        info!(
            catalog.id = %token.catalog_id,
            table.uuid = %token.table_uuid,
            target_snapshot_id = request.target_snapshot_id,
            requires_index_rebase = request.requires_index_rebase,
            "requesting external rewrite rebase"
        );

        validate_rebase_request(&request)?;

        let table = TableKey::for_token(token);
        let request = &request;

        self.transact(|tx| async move {
            let now = self.clock.now();

            if self.ignore_task_result(&tx, token).await? {
                return Ok(TxOutcome::Abort(()));
            }

            let (work, assignment) = self.active_assignment(&tx, token).await?;
            let Task::Reconcile { plan, .. } = assignment.task else {
                return Err(Error::InvalidTaskResult);
            };

            if plan.base_snapshot_id != request.base_snapshot_id {
                return Err(Error::TaskFenced);
            }

            let mut machine = TableStateMachine::from_state(table, work);
            if request.requires_index_rebase {
                let id = self.rng.rng().gen_uuid();
                let pending = PendingRebase::from_request(id, plan.base_revision, request);
                machine.begin_rebase(
                    &tx,
                    &plan,
                    request.target_snapshot_id,
                    Some(&pending),
                    now,
                )?;
            } else {
                machine.begin_rebase(&tx, &plan, request.target_snapshot_id, None, now)?;
                files::apply_baseline_data_files(
                    &tx,
                    &table,
                    plan.base_revision,
                    &request.removed_data_files,
                    &request.added_data_files,
                )
                .await?;
            }

            let sticky_worker = if request.requires_index_rebase {
                wal::last_materializer_worker(&tx, &table).await?
            } else {
                None
            };
            let scheduled = machine.save(&tx).await?;
            Ok(TxOutcome::scheduled_sticky(
                tx,
                (),
                scheduled,
                now,
                sticky_worker,
            ))
        })
        .await
    }

    /// Atomically applies external rewrite file metadata, rebased DVs, and the index rebase delta.
    pub(super) async fn complete_rebase(
        &self,
        token: &TaskToken,
        result: RebaseResult,
    ) -> Result<()> {
        info!(
            catalog.id = %token.catalog_id,
            table.uuid = %token.table_uuid,
            rebase.id = %result.rebase_id,
            "completing index rebase"
        );

        validate_rebase_result(token, &result)?;

        let table = TableKey::for_token(token);
        let result = &result;

        self.transact(|tx| async move {
            let now = self.clock.now();

            if self.ignore_task_result(&tx, token).await? {
                return Ok(TxOutcome::Abort(()));
            }

            let (work, assignment) = match self.active_assignment(&tx, token).await {
                Ok(active) => active,
                Err(Error::TaskFenced)
                    if has_completed_rebase(&tx, &table, token.attempt_id).await? =>
                {
                    self.db.flush().await?;
                    return Ok(TxOutcome::Abort(()));
                }
                Err(error) => return Err(error),
            };

            let Task::RebaseIndex { rebase_id, .. } = assignment.task else {
                return Err(Error::InvalidTaskResult);
            };
            if work.pending_rebase() != Some(rebase_id) || result.rebase_id != rebase_id {
                return Err(Error::InvalidTaskResult);
            }

            let pending = load_pending_rebase(&tx, &table, rebase_id).await?;

            // Bump desired_revision when writing new rebased DVs so history keys never collide.
            let desired_revision = if result.deletion_vectors.is_empty() {
                work.desired_revision
            } else {
                work.desired_revision
                    .checked_add(1)
                    .ok_or(Error::TableRevisionExhausted)?
            };

            files::apply_upsert_rebase(
                &tx,
                &table,
                UpsertRebaseChanges {
                    base_revision: pending.base_revision,
                    dv_revision: desired_revision,
                    removed_data_files: &pending.removed_data_files,
                    added_data_files: &pending.added_data_files,
                    added_delete_files: &pending.added_delete_files,
                    replacements: &result.deletion_vectors,
                },
            )
            .await?;

            let next_seq = work
                .index_rebase_seq
                .checked_add(1)
                .ok_or(Error::TableRevisionExhausted)?;
            let rebase_delta = IndexRebaseDelta {
                id: result.index_delta,
                seq: next_seq,
                applied_through: work.materialized_next,
            };

            wal::set_last_materializer_worker(&tx, &table, Some(token.worker_id)).await?;
            let next_sequence = wal::read_next_sequence(&tx, &table).await?;

            let mut machine = TableStateMachine::from_state(table, work);
            machine.complete_rebase(
                &tx,
                RebaseCompletion {
                    rebase_id,
                    target_snapshot_id: pending.target_snapshot_id,
                    desired_revision,
                    rebase_delta,
                    next_sequence,
                },
                now,
            )?;
            let scheduled = machine.save(&tx).await?;

            Ok(TxOutcome::scheduled_sticky(
                tx,
                (),
                scheduled,
                now,
                Some(token.worker_id),
            ))
        })
        .await
    }
}

impl PendingRebase {
    fn from_request(id: Uuid, base_revision: u64, request: &RebaseRequest) -> Self {
        Self {
            id,
            base_revision,
            base_snapshot_id: request.base_snapshot_id,
            target_snapshot_id: request.target_snapshot_id,
            target_schema_id: request.target_schema_id,
            removed_data_files: request.removed_data_files.clone(),
            added_data_files: request.added_data_files.clone(),
            removed_delete_files: request.removed_delete_files.clone(),
            added_delete_files: request.added_delete_files.clone(),
        }
    }
}

pub(super) async fn load_pending_rebase(
    tx: &DbTransaction,
    table: &TableKey<'_>,
    expected_id: Uuid,
) -> Result<PendingRebase> {
    let pending: PendingRebase = tx
        .get_required(
            table.record(TableRecordType::PendingRebase),
            Error::InvalidTaskState,
        )
        .await?;
    if pending.id != expected_id {
        return Err(Error::InvalidTaskState);
    }

    Ok(pending)
}

fn validate_rebase_request(request: &RebaseRequest) -> Result<()> {
    if request.removed_data_files.is_empty() && !request.added_data_files.is_empty() {
        return Err(Error::InvalidTaskResult);
    }

    let mut removed_paths = HashSet::with_capacity(request.removed_data_files.len());
    for path in &request.removed_data_files {
        if path.is_empty() || !removed_paths.insert(path.as_str()) {
            return Err(Error::InvalidTaskResult);
        }
    }

    let mut added_paths = HashSet::with_capacity(request.added_data_files.len());
    for file in &request.added_data_files {
        if file.metadata.path.is_empty()
            || (request.requires_index_rebase && file.metadata.format != DataFileFormat::Parquet)
            || !added_paths.insert(file.metadata.path.as_str())
        {
            return Err(Error::InvalidTaskResult);
        }
    }

    for vector in &request.removed_delete_files {
        files::validate_deletion_vector(vector)?;
    }

    let mut added_dv_targets = HashSet::with_capacity(request.added_delete_files.len());
    for vector in &request.added_delete_files {
        files::validate_deletion_vector(vector)?;
        if !added_dv_targets.insert(vector.target_file.as_str()) {
            return Err(Error::InvalidTaskResult);
        }
    }

    Ok(())
}

fn validate_rebase_result(token: &TaskToken, result: &RebaseResult) -> Result<()> {
    if result.index_delta != token.attempt_id {
        return Err(Error::InvalidTaskResult);
    }

    files::validate_deletion_vector_replacements(&result.deletion_vectors)
}

async fn has_completed_rebase(
    tx: &DbTransaction,
    table: &TableKey<'_>,
    attempt_id: Uuid,
) -> Result<bool> {
    let Some(state) = tx
        .get_decoded::<TableState>(table.record(TableRecordType::TableState))
        .await?
    else {
        return Ok(false);
    };

    Ok(matches!(
        state.last_index_delta,
        Some(AcceptedIndexDelta::Rebase(delta)) if delta.id == attempt_id
    ))
}
