use iceberg::table::Table;
use se_iceberg::snapshot::{ExternalSnapshotOutcome, inspect_external_snapshots};
use se_metadata_client::{
    Heartbeat, PreparedCommit, RECONCILIATION_ID_PROPERTY, REVISION_PROPERTY, ReconciliationPlan,
    TaskToken,
};
use tracing::{instrument, warn};

use crate::{Error, Result, Worker, reconciliation};

impl Worker {
    #[instrument(name = "worker.reconcile", skip_all)]
    pub(super) async fn reconcile(
        &self,
        token: TaskToken,
        plan: ReconciliationPlan,
        heartbeat: Heartbeat,
    ) -> Result<()> {
        let input = self.metadata.reconciliation_input(token.clone()).await?;
        if input.plan != plan {
            return Err(Error::InvalidReconciliation(
                "assigned plan does not match input".into(),
            ));
        }

        if let Some(commit) = input.prepared {
            // A persisted payload is canonical even if the catalog has advanced.
            heartbeat.beat().await.map_err(Error::Heartbeat)?;
            return self
                .submit_or_rebase(token, &plan, commit, &heartbeat)
                .await;
        }

        let table = self.load_table(&token).await?;
        if table.metadata().current_snapshot_id() != plan.base_snapshot_id {
            return self
                .handle_external_snapshots(token, &table, &plan, None, &heartbeat)
                .await;
        }

        let commit = reconciliation::prepare_reconciliation(
            &table,
            &plan,
            &input.files,
            &input.added_vectors,
            &input.removed_vectors,
            &heartbeat,
        )
        .await?;

        self.submit_or_rebase(token, &plan, commit, &heartbeat)
            .await
    }

    async fn submit_or_rebase(
        &self,
        token: TaskToken,
        plan: &ReconciliationPlan,
        commit: PreparedCommit,
        heartbeat: &Heartbeat,
    ) -> Result<()> {
        match self
            .metadata
            .complete_reconciliation(token.clone(), commit.clone())
            .await
        {
            Ok(()) => Ok(()),
            Err(se_metadata_client::Error::ReconciliationConflict) => {
                let table = self.load_table(&token).await?;
                self.handle_external_snapshots(token, &table, plan, Some(commit), heartbeat)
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
    ) -> Result<()> {
        let plan_id = plan.id.to_string();
        let target_revision = plan.target_revision.to_string();
        let outcome = inspect_external_snapshots(
            table,
            plan.base_snapshot_id,
            (RECONCILIATION_ID_PROPERTY, &plan_id),
            (REVISION_PROPERTY, &target_revision),
        )
        .await?;

        heartbeat.beat().await.map_err(Error::Heartbeat)?;

        match outcome {
            ExternalSnapshotOutcome::AlreadyPublished { .. } => {
                let Some(commit) = prepared else {
                    return Err(Error::Metadata(
                        se_metadata_client::Error::ReconciliationConflict,
                    ));
                };
                self.metadata
                    .complete_reconciliation(token, commit)
                    .await
                    .map_err(Into::into)
            }
            ExternalSnapshotOutcome::PureRewrite(rewrite) => {
                let request = reconciliation::build_rebase_request(table, rewrite)?;
                self.metadata
                    .request_rebase(token, request)
                    .await
                    .map_err(Into::into)
            }
            ExternalSnapshotOutcome::Conflict(reason) => {
                warn!(
                    catalog.id = %token.catalog_id,
                    table.uuid = %token.table_uuid,
                    reason,
                    "external Iceberg snapshot cannot be rebased"
                );
                Err(Error::Metadata(
                    se_metadata_client::Error::ReconciliationConflict,
                ))
            }
        }
    }
}
