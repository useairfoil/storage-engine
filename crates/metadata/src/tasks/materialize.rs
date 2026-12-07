use std::collections::HashSet;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use tracing::info;
use uuid::Uuid;

use super::receipt_expired;
use crate::{
    DataFileMetadata, DeletionVectorReplacement, Error, IndexDelta, Metadata, Result, Task,
    TaskToken, TxOutcome, WalRange,
    encoding::{KvRead, TableKey, put_encoded},
    files,
    state::{MaterializationCompletion, TableStateMachine},
    wal,
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MaterializationResult {
    pub range: WalRange,
    pub schema_id: i32,
    pub index_delta: Option<Uuid>,
    pub data_files: Vec<DataFileMetadata>,
    /// Each current vector includes all earlier deletions for its target file.
    pub deletion_vectors: Vec<DeletionVectorReplacement>,
}

#[derive(Serialize)]
pub(crate) struct MaterializationReceipt {
    pub(crate) token: TaskToken,
    pub(crate) result: MaterializationResult,
    pub(crate) completed_at: DateTime<Utc>,
}

impl Metadata {
    /// Atomically accepts files and index deltas with WAL acknowledgment, allowing exact retries.
    pub(super) async fn complete_materialization(
        &self,
        token: &TaskToken,
        result: MaterializationResult,
    ) -> Result<()> {
        info!(catalog.id = %token.catalog_id, table.uuid = %token.table_uuid, "completing materialization");

        let table = TableKey::for_token(token);
        let result = &result;
        self.transact(|tx| async move {
            let now = self.clock.now();
            if self.ignore_task_result(&tx, token).await? {
                return Ok(TxOutcome::Abort(()));
            }

            validate_materialization_result(token, result)?;

            let receipt_key = table.materialization_receipt(token.attempt_id);
            if let Some(receipt) = tx
                .get_decoded::<MaterializationReceipt>(&receipt_key)
                .await?
            {
                if receipt.token != *token || &receipt.result != result {
                    return Err(Error::InvalidTaskResult);
                }
                if receipt_expired(receipt.completed_at, now) {
                    return Err(Error::TaskFenced);
                }
                // Reading an in-memory receipt must not authorize index application early.
                self.db.flush().await?;
                return Ok(TxOutcome::Abort(()));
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

            files::apply_materialization(
                &tx,
                &table,
                result.schema_id,
                &result.data_files,
                &result.deletion_vectors,
                revision,
            )
            .await?;

            put_encoded(
                &tx,
                receipt_key,
                &MaterializationReceipt {
                    token: token.clone(),
                    result: result.clone(),
                    completed_at: now,
                },
            )?;
            let index_delta = result.index_delta.map(|id| IndexDelta { id, range });

            let sticky_worker = index_delta.as_ref().map(|_| token.worker_id);
            let retired =
                wal::retire_wal_range(&tx, &table, range, schema_id, sticky_worker, now).await?;

            let mut machine = TableStateMachine::from_state(table, work);
            machine.complete_materialization(
                &tx,
                MaterializationCompletion {
                    materialized_next: range.end,
                    desired_revision: revision,
                    index_delta,
                    next_sequence: retired.next_sequence,
                    capped: retired.capped,
                },
                now,
            )?;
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
}

fn validate_materialization_result(
    token: &TaskToken,
    result: &MaterializationResult,
) -> Result<()> {
    let mut paths = HashSet::with_capacity(result.data_files.len());
    if result.range.start >= result.range.end
        || result.index_delta.is_some_and(|id| id != token.attempt_id)
        || result
            .data_files
            .iter()
            .any(|file| file.path.is_empty() || !paths.insert(file.path.as_str()))
    {
        return Err(Error::InvalidTaskResult);
    }

    files::validate_deletion_vector_replacements(&result.deletion_vectors)
}
