use iceberg::table::Table;
use se_metadata_client::{
    Heartbeat, PreparedCommit, ReconciliationInput, ReconciliationOutcome, ReconciliationPlan,
    TaskCompletion, TaskToken,
};
use tokio_util::sync::CancellationToken;
use tracing::{instrument, warn};

use crate::{Error, Result, Worker};

impl Worker {
    #[instrument(name = "worker.reconcile", skip_all)]
    pub(super) async fn reconcile(
        &self,
        token: TaskToken,
        input: ReconciliationInput,
        heartbeat: Heartbeat,
        ct: CancellationToken,
    ) -> Result<()> {
        let plan = input.plan;

        if let Some(commit) = input.prepared {
            // A persisted payload is canonical even if the catalog has advanced.
            ct.run_until_cancelled(heartbeat.beat())
                .await
                .ok_or(Error::Cancelled)?
                .map_err(Error::Heartbeat)?;
            return self
                .submit_or_rebase(token, &plan, commit, &heartbeat, ct)
                .await;
        }

        let table = self.load_table(&token, &ct).await?;
        if table.metadata().current_snapshot_id() != plan.base_snapshot_id {
            return self
                .handle_external_snapshots(token, &table, &plan, None, &heartbeat, ct)
                .await;
        }

        let commit = se_reconciliation::prepare_reconciliation(
            &table,
            &plan,
            &input.files,
            &input.added_vectors,
            &input.removed_vectors,
            &heartbeat,
            self.rng.clone(),
            self.clock.clone(),
            ct.clone(),
        )
        .await?;

        self.submit_or_rebase(token, &plan, commit, &heartbeat, ct)
            .await
    }

    async fn submit_or_rebase(
        &self,
        token: TaskToken,
        plan: &ReconciliationPlan,
        commit: PreparedCommit,
        heartbeat: &Heartbeat,
        ct: CancellationToken,
    ) -> Result<()> {
        let submitted = ct
            .run_until_cancelled(self.metadata.complete_task(
                token.clone(),
                TaskCompletion::Reconcile(ReconciliationOutcome::Commit(commit.clone())),
            ))
            .await
            .ok_or(Error::Cancelled)?;

        match submitted {
            Ok(()) => Ok(()),
            Err(se_metadata_client::Error::ReconciliationConflict) => {
                let table = self.load_table(&token, &ct).await?;
                self.handle_external_snapshots(token, &table, plan, Some(commit), heartbeat, ct)
                    .await
            }
            Err(error) => Err(error.into()),
        }
    }

    async fn handle_external_snapshots(
        &self,
        token: TaskToken,
        table: &Table,
        plan: &ReconciliationPlan,
        prepared: Option<PreparedCommit>,
        heartbeat: &Heartbeat,
        ct: CancellationToken,
    ) -> Result<()> {
        let outcome = match se_reconciliation::resolve_external_snapshots(
            table,
            plan,
            prepared,
            heartbeat,
            ct.clone(),
        )
        .await
        {
            Ok(outcome) => outcome,
            Err(se_reconciliation::Error::Conflict(reason)) => {
                warn!(
                    catalog.id = %token.catalog_id,
                    table.uuid = %token.table_uuid,
                    reason,
                    "external Iceberg snapshot cannot be rebased"
                );
                return Err(Error::Reconciliation(se_reconciliation::Error::Conflict(
                    reason,
                )));
            }
            Err(error) => return Err(error.into()),
        };

        ct.run_until_cancelled(
            self.metadata
                .complete_task(token, TaskCompletion::Reconcile(outcome)),
        )
        .await
        .ok_or(Error::Cancelled)?
        .map_err(Into::into)
    }
}
