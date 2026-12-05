use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use slatedb::IsolationLevel;

use super::receipt_expired;
use crate::{
    Error, Metadata, Result, Task, TaskToken, commit_tx,
    encoding::{TableKey, decode, encode},
    state::TableStateMachine,
    wal,
};

#[derive(Serialize, Deserialize)]
pub(crate) struct WalCleanupReceipt {
    pub(crate) token: TaskToken,
    pub(crate) completed_at: DateTime<Utc>,
}

impl Metadata {
    /// Removes deleted WAL candidates after the assigned batch succeeds, allowing exact retries.
    pub(super) async fn complete_wal_cleanup(&self, token: &TaskToken) -> Result<()> {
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
            let has_remaining = wal::remove_wal_deletions(&tx, &table, &batches).await?;

            let mut machine = TableStateMachine::from_state(table, work);
            machine.complete_wal_cleanup(&tx, has_remaining, now)?;
            tx.put(
                receipt_key,
                encode(&WalCleanupReceipt {
                    token: token.clone(),
                    completed_at: now,
                })?,
            )?;
            let scheduled = machine.save(&tx).await?;

            if commit_tx(tx).await? {
                self.notify_work_scheduled(scheduled, now);
                return Ok(());
            }
        }
    }
}
