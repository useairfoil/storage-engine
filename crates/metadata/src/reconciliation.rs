use std::{collections::HashSet, sync::Arc};

use iceberg::{
    TableCommit, TableRequirement, TableUpdate,
    spec::{MAIN_BRANCH, Operation, Snapshot, TableMetadata},
};
use se_iceberg::storage::ObjectStoreStorageFactory;
use serde::{Deserialize, Serialize};
use slatedb::{ErrorKind, IsolationLevel};
use tracing::info;
use uuid::Uuid;

use crate::{
    Error, Metadata, Result, Task, TaskToken, VersionedDataFile, VersionedDeletionVector,
    encoding::{ReadyWorkKey, TableKey, TableRecordType, WorkerAssignmentKey, decode, encode},
    tasks::{TableWork, Target, TaskKind},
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

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReconciliationInput {
    pub plan: ReconciliationPlan,
    pub files: Vec<VersionedDataFile>,
    pub added_vectors: Vec<VersionedDeletionVector>,
    pub removed_vectors: Vec<VersionedDeletionVector>,
    pub prepared: Option<PreparedCommit>,
}

impl Metadata {
    /// Reads the fixed file changes and any durable prepared commit.
    pub async fn reconciliation_input(&self, token: &TaskToken) -> Result<ReconciliationInput> {
        info!(catalog.id = %token.catalog_id, table.uuid = %token.table_uuid, "reading reconciliation input");

        let tx = self.db.begin(IsolationLevel::SerializableSnapshot).await?;
        let (work, assignment) = self.active_assignment(&tx, token).await?;
        let Task::Reconcile { plan } = assignment.task else {
            return Err(Error::InvalidTaskResult);
        };
        if work.reconciliation_plan.as_ref() != Some(&plan) {
            return Err(Error::InvalidTaskState);
        }
        let table = TableKey::for_token(token);
        let mut files = Vec::new();
        let scan = table.scan(TableRecordType::DataFile);
        let mut scan = tx.scan_prefix(scan.prefix, scan.suffix).await?;
        while let Some(entry) = scan.next().await? {
            let file: VersionedDataFile = decode(&entry.value)?;
            if file.added_revision > plan.target_revision {
                continue;
            }
            if file.removed_revision.is_some_and(|revision| {
                revision > plan.base_revision && revision <= plan.target_revision
            }) {
                return Err(Error::UnsupportedReconciliation);
            }
            if file.added_revision > plan.base_revision
                && file
                    .removed_revision
                    .is_none_or(|revision| revision > plan.target_revision)
            {
                files.push(file);
            }
        }
        let mut added_vectors = Vec::new();
        let mut removed_vectors = Vec::new();
        let scan = table.scan(TableRecordType::DeletionVector);
        let mut scan = tx.scan_prefix(scan.prefix, scan.suffix).await?;
        while let Some(entry) = scan.next().await? {
            let vector: VersionedDeletionVector = decode(&entry.value)?;
            if vector.added_revision > plan.target_revision {
                continue;
            }
            if vector.added_revision > plan.base_revision
                && vector
                    .removed_revision
                    .is_none_or(|revision| revision > plan.target_revision)
            {
                added_vectors.push(vector);
            } else if vector.added_revision <= plan.base_revision
                && vector.removed_revision.is_some_and(|revision| {
                    revision > plan.base_revision && revision <= plan.target_revision
                })
            {
                removed_vectors.push(vector);
            }
        }
        let prepared = tx
            .get(table.record(TableRecordType::PreparedCommit))
            .await?
            .map(|bytes| decode(&bytes))
            .transpose()?;
        Ok(ReconciliationInput {
            plan,
            files,
            added_vectors,
            removed_vectors,
            prepared,
        })
    }

    /// Durably fixes file changes, submits them without rebasing, and confirms their revision.
    pub async fn complete_reconciliation(
        &self,
        token: &TaskToken,
        commit: PreparedCommit,
    ) -> Result<()> {
        info!(catalog.id = %token.catalog_id, table.uuid = %token.table_uuid, "completing reconciliation");

        let tx = self.db.begin(IsolationLevel::SerializableSnapshot).await?;
        if self.ignore_task_result(&tx, token).await? {
            return Ok(());
        }
        let input = match self.reconciliation_input(token).await {
            Ok(input) => input,
            Err(Error::TaskFenced) => {
                let tx = self.db.begin(IsolationLevel::SerializableSnapshot).await?;
                return if self.ignore_task_result(&tx, token).await? {
                    Ok(())
                } else {
                    Err(Error::TaskFenced)
                };
            }
            Err(error) => return Err(error),
        };
        let snapshot = validate_commit(token, &input, &commit)?;
        let snapshot_id = snapshot.snapshot_id();
        let table_key = TableKey::for_token(token);
        let prepared_key = table_key.record(TableRecordType::PreparedCommit);
        loop {
            let tx = self.db.begin(IsolationLevel::SerializableSnapshot).await?;
            if self.ignore_task_result(&tx, token).await? {
                return Ok(());
            }
            let (work, _) = self.active_assignment(&tx, token).await?;
            if work.reconciliation_plan.as_ref() != Some(&input.plan) {
                return Err(Error::TaskFenced);
            }
            if let Some(bytes) = tx.get(&prepared_key).await? {
                let prepared: PreparedCommit = decode(&bytes)?;
                if prepared != commit {
                    return Err(Error::InvalidPreparedCommit);
                }
                break;
            }
            tx.put(prepared_key.clone(), encode(&commit)?)?;
            match tx.commit().await {
                Ok(handle) => {
                    if let Some(handle) = handle {
                        handle.await_durable().await?;
                    }
                    break;
                }
                Err(error) if error.kind() == ErrorKind::Transaction => continue,
                Err(error) => return Err(error.into()),
            }
        }

        // A timeout may leave this request running. Every retry must use this exact payload/base.
        let config = self
            .get_catalog(&token.catalog_id)
            .await?
            .ok_or_else(|| Error::CatalogNotFound(token.catalog_id.clone()))?;
        let catalog = config
            .to_catalog(&token.catalog_id, Arc::new(ObjectStoreStorageFactory))
            .await?;
        let table = catalog.load_table(&token.table_ident).await?;
        if table.metadata().uuid() != token.table_uuid {
            return Err(Error::ReconciliationConflict);
        }
        let already_committed =
            commit_in_ancestry(table.metadata(), snapshot_id, &input.plan);
        if !already_committed {
            if table.metadata().current_snapshot_id() != input.plan.base_snapshot_id {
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
        let key = table_key.record(TableRecordType::TableWork);
        loop {
            let tx = self.db.begin(IsolationLevel::SerializableSnapshot).await?;
            if self.ignore_task_result(&tx, token).await? {
                return Ok(());
            }
            let mut work: TableWork = decode(&tx.get(&key).await?.ok_or(Error::TaskFenced)?)?;
            if work.reconciliation_plan.as_ref() != Some(&input.plan) {
                return Err(Error::TaskFenced);
            }
            let target = Target {
                catalog_id: token.catalog_id.clone(),
                table_uuid: token.table_uuid,
                kind: TaskKind::Reconcile,
            };
            if let Some(scheduled) = work.reconciliation.take() {
                tx.delete(
                    ReadyWorkKey {
                        target: &target,
                        at: scheduled.eligible_at,
                    }
                    .encode(),
                )?;
                if let Some(assignment) = scheduled.assignment {
                    let worker_key = WorkerAssignmentKey::for_token(&assignment.token).encode();
                    if tx
                        .get(&worker_key)
                        .await?
                        .map(|bytes| decode::<crate::TaskAssignment>(&bytes))
                        .transpose()?
                        .as_ref()
                        == Some(&assignment)
                    {
                        tx.delete(worker_key)?;
                    }
                }
            }
            self.prune_completion_receipts(&tx, token, self.clock.now())
                .await?;
            work.reconciled_revision = input.plan.target_revision;
            work.reconciled_snapshot_id = Some(snapshot_id);
            work.reconciliation_plan = None;
            work.enqueue_reconciliation(&tx, token, self.clock.now())?;
            tx.put(key.clone(), encode(&work)?)?;
            tx.delete(prepared_key.clone())?;
            tx.delete(table_key.task_failure(TaskKind::Reconcile))?;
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
}

fn validate_commit<'a>(
    token: &TaskToken,
    input: &ReconciliationInput,
    commit: &'a PreparedCommit,
) -> Result<&'a Snapshot> {
    let plan = &input.plan;
    let operation = if input.added_vectors.is_empty() && input.removed_vectors.is_empty() {
        Operation::Append
    } else {
        Operation::Overwrite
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
