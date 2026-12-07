use std::collections::HashSet;

use iceberg::{
    TableCommit, TableRequirement, TableUpdate,
    spec::{MAIN_BRANCH, Operation, Snapshot, TableMetadata},
};
use serde::{Deserialize, Serialize};
use slatedb::DbTransaction;
use tracing::info;
use uuid::Uuid;

use crate::{
    Error, IngestionState, LifecycleState, Metadata, RebaseRequest, ReconciliationState, Result,
    TableState, Task, TaskToken, TxOutcome, VersionedDataFile, VersionedDeletionVector,
    encoding::{KvRead, TableKey, TableRecordType},
    files,
    state::{PrepareCommitOutcome, TableStateMachine},
};

pub const RECONCILIATION_ID_PROPERTY: &str = "airfoil.reconciliation-id";
pub const REVISION_PROPERTY: &str = "airfoil.revision";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReconciliationPlan {
    pub id: Uuid,
    pub base_revision: u64,
    pub target_revision: u64,
    pub base_snapshot_id: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PreparedCommit {
    pub updates: Vec<TableUpdate>,
    pub requirements: Vec<TableRequirement>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ReconciliationInput {
    pub plan: ReconciliationPlan,
    pub files: Vec<VersionedDataFile>,
    pub added_vectors: Vec<VersionedDeletionVector>,
    pub removed_vectors: Vec<VersionedDeletionVector>,
    pub prepared: Option<PreparedCommit>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReconciliationOutcome {
    Commit(PreparedCommit),
    Rebase(RebaseRequest),
}

impl Metadata {
    /// Durably fixes file changes, submits them without rebasing, and confirms their revision.
    pub(super) async fn complete_reconciliation(
        &self,
        token: &TaskToken,
        commit: PreparedCommit,
    ) -> Result<()> {
        info!(catalog.id = %token.catalog_id, table.uuid = %token.table_uuid, "completing reconciliation");

        let table_key = TableKey::for_token(token);
        let prepared_key = table_key.record(TableRecordType::PreparedCommit);

        let prepared_key = &prepared_key;
        let commit_ref = &commit;
        let Some((plan, snapshot_id)) = self
            .transact(|tx| async move {
                if self.ignore_task_result(&tx, token).await? {
                    return Ok(TxOutcome::Abort(None));
                }
                let (state, assignment) = self.active_assignment(&tx, token).await?;
                let Task::Reconcile {
                    plan,
                    has_deletion_vectors,
                } = assignment.task
                else {
                    return Err(Error::InvalidTaskResult);
                };
                let snapshot_id =
                    validate_commit(token, &plan, has_deletion_vectors, commit_ref)?.snapshot_id();
                let mut machine = TableStateMachine::from_state(table_key, state);
                match machine.mark_commit_prepared(&tx, &plan, commit_ref)? {
                    PrepareCommitOutcome::AlreadyPrepared => {
                        let prepared: PreparedCommit =
                            tx.get_required(prepared_key, Error::InvalidTaskState).await?;
                        if &prepared != commit_ref {
                            return Err(Error::InvalidPreparedCommit);
                        }
                        Ok(TxOutcome::Abort(Some((plan, snapshot_id))))
                    }
                    PrepareCommitOutcome::NewlyPrepared => {
                        machine.save(&tx).await?;
                        Ok(TxOutcome::commit(tx, Some((plan, snapshot_id))))
                    }
                }
            })
            .await?
        else {
            return Ok(());
        };

        // A timeout may leave this request running. Every retry must use this exact payload/base.
        let catalog = self.open_catalog(&token.catalog_id).await?;
        let table = match catalog.load_table(&token.table_ident).await {
            Ok(table) => table,
            Err(error) => {
                if !matches!(
                    error.kind(),
                    iceberg::ErrorKind::TableNotFound | iceberg::ErrorKind::NamespaceNotFound
                ) {
                    self.evict_catalog_client(&token.catalog_id, &catalog);
                }
                return Err(error.into());
            }
        };
        if table.metadata().uuid() != token.table_uuid {
            return Err(Error::ReconciliationConflict);
        }

        let already_committed = commit_in_ancestry(table.metadata(), snapshot_id, &plan);
        if !already_committed {
            if table.metadata().current_snapshot_id() != plan.base_snapshot_id {
                return Err(Error::ReconciliationConflict);
            }
            for requirement in &commit.requirements {
                requirement.check(Some(table.metadata()))?;
            }
            let updated = catalog
                .update_table(
                    TableCommit::builder()
                        .ident(token.table_ident.clone())
                        .updates(commit.updates)
                        .requirements(commit.requirements)
                        .build(),
                )
                .await?;
            if updated.metadata().uuid() != token.table_uuid
                || updated.metadata().current_snapshot_id() != Some(snapshot_id)
            {
                return Err(Error::ReconciliationConflict);
            }
        }

        // Confirmation follows an observed catalog effect, even if the submitting lease expired.
        let plan = &plan;
        self.transact(|tx| async move {
            if self.ignore_task_result(&tx, token).await? {
                return Ok(TxOutcome::Abort(()));
            }
            let mut machine = TableStateMachine::load_optional(&tx, table_key)
                .await?
                .ok_or(Error::TaskFenced)?;
            let now = self.clock.now();
            self.prune_completion_receipts(&tx, token, now).await?;
            machine
                .confirm_reconciliation(&tx, plan, snapshot_id, now)
                .await?;
            let scheduled = machine.save(&tx).await?;

            Ok(TxOutcome::scheduled(tx, (), scheduled, now))
        })
        .await
    }
}

pub(super) async fn load_reconciliation_input(
    tx: &DbTransaction,
    table: &TableKey<'_>,
    state: &TableState,
    plan: &ReconciliationPlan,
    allow_waiting: bool,
) -> Result<ReconciliationInput> {
    let is_prepared = match &state.lifecycle {
        LifecycleState::Active {
            ingestion:
                IngestionState::Normal {
                    reconciliation: ReconciliationState::Waiting { .. },
                    ..
                },
            ..
        } if allow_waiting => false,
        LifecycleState::Active {
            ingestion:
                IngestionState::Normal {
                    reconciliation: ReconciliationState::Planned { plan: active, .. },
                    ..
                },
            ..
        } if active == plan => false,
        LifecycleState::Active {
            ingestion:
                IngestionState::Normal {
                    reconciliation: ReconciliationState::Prepared { plan: active, .. },
                    ..
                },
            ..
        } if active == plan => true,
        _ => return Err(Error::InvalidTaskState),
    };

    let changes =
        files::read_reconciliation_changes(tx, table, plan.base_revision, plan.target_revision)
            .await?;
    let prepared = if is_prepared {
        Some(
            tx.get_required(
                table.record(TableRecordType::PreparedCommit),
                Error::InvalidTaskState,
            )
            .await?,
        )
    } else {
        None
    };

    Ok(ReconciliationInput {
        plan: plan.clone(),
        files: changes.files,
        added_vectors: changes.added_vectors,
        removed_vectors: changes.removed_vectors,
        prepared,
    })
}

fn validate_commit<'a>(
    token: &TaskToken,
    plan: &ReconciliationPlan,
    has_deletion_vectors: bool,
    commit: &'a PreparedCommit,
) -> Result<&'a Snapshot> {
    let operation = if has_deletion_vectors {
        Operation::Overwrite
    } else {
        Operation::Append
    };
    let [
        TableUpdate::AddSnapshot { snapshot },
        TableUpdate::SetSnapshotRef {
            ref_name,
            reference,
        },
    ] = commit.updates.as_slice()
    else {
        return Err(Error::InvalidPreparedCommit);
    };
    if ref_name != MAIN_BRANCH
        || reference.snapshot_id != snapshot.snapshot_id()
        || snapshot.parent_snapshot_id() != plan.base_snapshot_id
        || snapshot.summary().operation != operation
        || snapshot
            .summary()
            .additional_properties
            .get(RECONCILIATION_ID_PROPERTY)
            != Some(&plan.id.to_string())
        || snapshot
            .summary()
            .additional_properties
            .get(REVISION_PROPERTY)
            != Some(&plan.target_revision.to_string())
        || !commit.requirements.contains(&TableRequirement::UuidMatch {
            uuid: token.table_uuid,
        })
        || !commit
            .requirements
            .contains(&TableRequirement::RefSnapshotIdMatch {
                r#ref: MAIN_BRANCH.into(),
                snapshot_id: plan.base_snapshot_id,
            })
        || !commit
            .requirements
            .iter()
            .any(|requirement| matches!(requirement, TableRequirement::CurrentSchemaIdMatch { .. }))
    {
        return Err(Error::InvalidPreparedCommit);
    }
    Ok(snapshot)
}

fn commit_in_ancestry(
    metadata: &TableMetadata,
    snapshot_id: i64,
    plan: &ReconciliationPlan,
) -> bool {
    let plan_id = plan.id.to_string();
    let target_revision = plan.target_revision.to_string();
    let mut current_id = metadata.current_snapshot_id();
    let mut seen = HashSet::new();

    while let Some(id) = current_id {
        if !seen.insert(id) {
            return false;
        }
        if Some(id) == plan.base_snapshot_id {
            return false;
        }
        let Some(snapshot) = metadata.snapshot_by_id(id) else {
            return false;
        };
        if snapshot.snapshot_id() == snapshot_id
            && snapshot
                .summary()
                .additional_properties
                .get(RECONCILIATION_ID_PROPERTY)
                == Some(&plan_id)
            && snapshot
                .summary()
                .additional_properties
                .get(REVISION_PROPERTY)
                == Some(&target_revision)
        {
            return true;
        }
        current_id = snapshot.parent_snapshot_id();
    }

    false
}
