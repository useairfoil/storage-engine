use tracing::info;

use crate::{
    Error, Metadata, Result, Task, TaskToken, TxOutcome,
    encoding::{TableKey, TableRecordType},
    state::TableStateMachine,
};

impl Metadata {
    /// Removes all persisted table records after its deletion worker finishes.
    pub(super) async fn complete_delete_table(&self, token: &TaskToken) -> Result<()> {
        info!(catalog.id = %token.catalog_id, table.uuid = %token.table_uuid, "completing table deletion");

        let table = TableKey::for_token(token);
        self.transact(|tx| async move {
            if tx
                .get(table.record(TableRecordType::TableState))
                .await?
                .is_none()
            {
                self.db.flush().await?;
                return Ok(TxOutcome::Abort(()));
            }

            let (state, assignment) = self.active_assignment(&tx, token).await?;
            if assignment.task != Task::DeleteTable {
                return Err(Error::InvalidTaskResult);
            }

            TableStateMachine::from_state(table, state)
                .destroy(&tx, token)
                .await?;

            Ok(TxOutcome::commit(tx, ()))
        })
        .await
    }
}
