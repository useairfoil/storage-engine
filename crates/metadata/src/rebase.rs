use std::collections::{HashMap, HashSet};

use iceberg::spec::DataFileFormat;
use se_common::id::IdGenerator;
use serde::{Deserialize, Serialize};
use slatedb::{DbTransaction, ErrorKind, IsolationLevel};
use tracing::info;
use uuid::Uuid;

use crate::{
    DataFileMetadata, DeletionVectorMetadata, DeletionVectorReplacement, Error, IndexDelta,
    Metadata, Result, Task, TaskToken, VersionedDataFile, VersionedDeletionVector,
    encoding::{TableKey, TableRecordType, WalStateValue, decode, encode},
    tasks::TaskKind,
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExternalDataFile {
    pub metadata: DataFileMetadata,
    pub schema_id: i32,
}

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
pub struct IndexRebaseDelta {
    pub id: Uuid,
    pub seq: u64,
    pub applied_through: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RebaseInput {
    pub rebase: PendingRebase,
    pub applied_through: u64,
    pub deltas: Vec<IndexDelta>,
    pub rebase_deltas: Vec<IndexRebaseDelta>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RebaseResult {
    pub rebase_id: Uuid,
    pub index_delta: Uuid,
    pub deletion_vectors: Vec<DeletionVectorReplacement>,
}

impl Metadata {
    /// Records an external Iceberg rewrite, rebasing directly or scheduling an index rebase.
    pub async fn request_rebase(&self, token: &TaskToken, request: RebaseRequest) -> Result<()> {
        info!(
            catalog.id = %token.catalog_id,
            table.uuid = %token.table_uuid,
            target_snapshot_id = request.target_snapshot_id,
            requires_index_rebase = request.requires_index_rebase,
            "requesting external rewrite rebase"
        );

        validate_rebase_request(&request)?;

        let table = TableKey::for_token(token);
        let work_key = table.record(TableRecordType::TableWork);

        loop {
            let tx = self.db.begin(IsolationLevel::SerializableSnapshot).await?;
            let now = self.clock.now();

            if self.ignore_task_result(&tx, token).await? {
                return Ok(());
            }

            let (mut work, assignment) = self.active_assignment(&tx, token).await?;
            let Task::Reconcile { plan } = assignment.task else {
                return Err(Error::InvalidTaskResult);
            };

            if work.reconciliation_plan.as_ref() != Some(&plan)
                || plan.base_snapshot_id != request.base_snapshot_id
            {
                return Err(Error::TaskFenced);
            }

            // Release the current reconciliation attempt and discard any stale prepared commit.
            work.cancel_scheduled(&tx, &token.catalog_id, token.table_uuid, TaskKind::Reconcile)
                .await?;
            work.reconciliation_plan = None;
            tx.delete(table.record(TableRecordType::PreparedCommit))?;
            tx.delete(table.task_failure(TaskKind::Reconcile))?;

            if request.requires_index_rebase {
                let pending = PendingRebase::from_request(plan.base_revision, &request);
                work.pending_rebase = Some(pending.id);
                tx.put(table.record(TableRecordType::PendingRebase), encode(&pending)?)?;

                // Fence any active materializer and dispatch the rebase immediately on its lane.
                work.cancel_scheduled(
                    &tx,
                    &token.catalog_id,
                    token.table_uuid,
                    TaskKind::Materialize,
                )
                .await?;
                work.schedule_now(
                    &tx,
                    &token.catalog_id,
                    token.table_uuid,
                    TaskKind::Materialize,
                    now,
                )?;
            } else {
                apply_baseline_data_files(
                    &tx,
                    &table,
                    plan.base_revision,
                    &request.removed_data_files,
                    &request.added_data_files,
                )
                .await?;
                work.reconciled_snapshot_id = Some(request.target_snapshot_id);

                if work.desired_revision > work.reconciled_revision {
                    work.schedule_now(
                        &tx,
                        &token.catalog_id,
                        token.table_uuid,
                        TaskKind::Reconcile,
                        now,
                    )?;
                }
            }

            tx.put(work_key.clone(), encode(&work)?)?;
            if commit_tx(tx).await? {
                return Ok(());
            }
        }
    }

    /// Reads the pending rebase payload and any unapplied index deltas required before rebasing.
    pub async fn rebase_input(
        &self,
        token: &TaskToken,
        applied_through: u64,
        rebase_seq: u64,
    ) -> Result<RebaseInput> {
        info!(
            catalog.id = %token.catalog_id,
            table.uuid = %token.table_uuid,
            args.applied_through = applied_through,
            args.rebase_seq = rebase_seq,
            "reading rebase input"
        );

        let tx = self.db.begin(IsolationLevel::SerializableSnapshot).await?;
        let (work, assignment) = self.active_assignment(&tx, token).await?;
        let Task::RebaseIndex { rebase_id, .. } = assignment.task else {
            return Err(Error::InvalidTaskResult);
        };

        if work.pending_rebase != Some(rebase_id) {
            return Err(Error::InvalidTaskState);
        }
        if applied_through > work.materialized_next || rebase_seq > work.index_rebase_seq {
            return Err(Error::InvalidTaskResult);
        }

        let table = TableKey::for_token(token);
        let rebase = load_pending_rebase(&tx, &table, rebase_id).await?;
        let deltas = self
            .read_index_deltas(&tx, &table, applied_through, work.materialized_next)
            .await?;
        let rebase_deltas = self
            .read_index_rebase_deltas(&tx, &table, rebase_seq, work.materialized_next)
            .await?;

        self.db.flush().await?;
        Ok(RebaseInput {
            rebase,
            applied_through: work.materialized_next,
            deltas,
            rebase_deltas,
        })
    }

    /// Atomically applies external rewrite file metadata, rebased DVs, and the index rebase delta.
    pub async fn complete_rebase(&self, token: &TaskToken, result: RebaseResult) -> Result<()> {
        info!(
            catalog.id = %token.catalog_id,
            table.uuid = %token.table_uuid,
            rebase.id = %result.rebase_id,
            "completing index rebase"
        );

        validate_rebase_result(token, &result)?;

        let table = TableKey::for_token(token);
        let work_key = table.record(TableRecordType::TableWork);

        loop {
            let tx = self.db.begin(IsolationLevel::SerializableSnapshot).await?;
            let now = self.clock.now();

            if self.ignore_task_result(&tx, token).await? {
                return Ok(());
            }

            let (mut work, assignment) = match self.active_assignment(&tx, token).await {
                Ok(active) => active,
                Err(Error::TaskFenced)
                    if self
                        .rebase_already_completed(&tx, &table, token.attempt_id)
                        .await? =>
                {
                    self.db.flush().await?;
                    return Ok(());
                }
                Err(error) => return Err(error),
            };

            let Task::RebaseIndex { rebase_id, .. } = assignment.task else {
                return Err(Error::InvalidTaskResult);
            };
            if work.pending_rebase != Some(rebase_id) || result.rebase_id != rebase_id {
                return Err(Error::InvalidTaskResult);
            }

            let pending = load_pending_rebase(&tx, &table, rebase_id).await?;

            // Bump desired_revision when writing new rebased DVs so history keys never collide.
            let dv_revision = if result.deletion_vectors.is_empty() {
                work.desired_revision
            } else {
                work.desired_revision = work
                    .desired_revision
                    .checked_add(1)
                    .ok_or(Error::TableRevisionExhausted)?;
                work.desired_revision
            };

            apply_upsert_rebase(&tx, &table, &pending, &result, dv_revision).await?;

            let next_seq = work
                .index_rebase_seq
                .checked_add(1)
                .ok_or(Error::TableRevisionExhausted)?;
            work.index_rebase_seq = next_seq;
            tx.put(
                table.index_rebase_delta(next_seq),
                encode(&IndexRebaseDelta {
                    id: result.index_delta,
                    seq: next_seq,
                    applied_through: work.materialized_next,
                })?,
            )?;

            work.reconciled_snapshot_id = Some(pending.target_snapshot_id);
            work.pending_rebase = None;
            tx.delete(table.record(TableRecordType::PendingRebase))?;
            tx.delete(table.task_failure(TaskKind::Materialize))?;

            work.cancel_scheduled(
                &tx,
                &token.catalog_id,
                token.table_uuid,
                TaskKind::Materialize,
            )
            .await?;

            let wal_state: WalStateValue = tx
                .get(table.record(TableRecordType::WalState))
                .await?
                .map(|bytes| decode(&bytes))
                .transpose()?
                .unwrap_or_default();

            if work.materialized_next < wal_state.next_sequence
                && let Some((ready_key, ready_value)) =
                    work.enqueue(&token.catalog_id, token.table_uuid, now)?
            {
                tx.put(ready_key, ready_value)?;
            }

            if work.reconciliation.is_none() && work.desired_revision > work.reconciled_revision {
                work.schedule_now(
                    &tx,
                    &token.catalog_id,
                    token.table_uuid,
                    TaskKind::Reconcile,
                    now,
                )?;
            }

            tx.put(work_key.clone(), encode(&work)?)?;
            if commit_tx(tx).await? {
                return Ok(());
            }
        }
    }

    pub(crate) async fn read_index_deltas(
        &self,
        tx: &DbTransaction,
        table: &TableKey<'_>,
        applied_through: u64,
        up_to: u64,
    ) -> Result<Vec<IndexDelta>> {
        let scan = table.index_deltas_before(up_to);
        let mut scan = tx.scan_prefix(scan.prefix, scan.suffix).await?;
        let mut deltas = Vec::new();

        while let Some(entry) = scan.next().await? {
            let delta: IndexDelta = decode(&entry.value)?;
            if delta.range.start < applied_through && applied_through < delta.range.end {
                return Err(Error::InvalidTaskResult);
            }
            if delta.range.end > up_to {
                return Err(Error::InvalidTaskState);
            }
            if delta.range.end > applied_through {
                deltas.push(delta);
            }
        }

        Ok(deltas)
    }

    pub(crate) async fn read_index_rebase_deltas(
        &self,
        tx: &DbTransaction,
        table: &TableKey<'_>,
        after_seq: u64,
        max_applied_through: u64,
    ) -> Result<Vec<IndexRebaseDelta>> {
        let scan = table.index_rebase_deltas_after(after_seq);
        let mut scan = tx.scan_prefix(scan.prefix, scan.suffix).await?;
        let mut deltas = Vec::new();

        while let Some(entry) = scan.next().await? {
            let delta: IndexRebaseDelta = decode(&entry.value)?;
            if delta.applied_through > max_applied_through {
                return Err(Error::InvalidTaskState);
            }
            deltas.push(delta);
        }

        Ok(deltas)
    }

    async fn rebase_already_completed(
        &self,
        tx: &DbTransaction,
        table: &TableKey<'_>,
        attempt_id: Uuid,
    ) -> Result<bool> {
        let scan = table.scan(TableRecordType::IndexRebaseDelta);
        let mut scan = tx.scan_prefix(scan.prefix, scan.suffix).await?;

        while let Some(entry) = scan.next().await? {
            let delta: IndexRebaseDelta = decode(&entry.value)?;
            if delta.id == attempt_id {
                return Ok(true);
            }
        }

        Ok(false)
    }
}

impl PendingRebase {
    fn from_request(base_revision: u64, request: &RebaseRequest) -> Self {
        Self {
            id: rand::rng().gen_uuid(),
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

async fn load_pending_rebase(
    tx: &DbTransaction,
    table: &TableKey<'_>,
    expected_id: Uuid,
) -> Result<PendingRebase> {
    let pending: PendingRebase = decode(
        &tx.get(table.record(TableRecordType::PendingRebase))
            .await?
            .ok_or(Error::InvalidTaskState)?,
    )?;
    if pending.id != expected_id {
        return Err(Error::InvalidTaskState);
    }

    Ok(pending)
}

async fn commit_tx(tx: DbTransaction) -> Result<bool> {
    match tx.commit().await {
        Ok(handle) => {
            if let Some(handle) = handle {
                handle.await_durable().await?;
            }
            Ok(true)
        }
        Err(error) if error.kind() == ErrorKind::Transaction => Ok(false),
        Err(error) => Err(error.into()),
    }
}

async fn apply_baseline_data_files(
    tx: &DbTransaction,
    table: &TableKey<'_>,
    base_revision: u64,
    removed_data_files: &[String],
    added_data_files: &[ExternalDataFile],
) -> Result<()> {
    for path in removed_data_files {
        let key = table.data_file(path);
        if let Some(bytes) = tx.get(&key).await? {
            let mut file: VersionedDataFile = decode(&bytes)?;
            if file.removed_revision.is_none() {
                file.removed_revision = Some(base_revision);
                tx.put(key, encode(&file)?)?;
            }
        }
    }

    for added in added_data_files {
        let key = table.data_file(&added.metadata.path);
        if tx.get(&key).await?.is_none() {
            let file = VersionedDataFile {
                metadata: added.metadata.clone(),
                schema_id: added.schema_id,
                added_revision: base_revision,
                removed_revision: None,
            };
            tx.put(key, encode(&file)?)?;
        }
    }

    Ok(())
}

async fn apply_upsert_rebase(
    tx: &DbTransaction,
    table: &TableKey<'_>,
    pending: &PendingRebase,
    result: &RebaseResult,
    dv_revision: u64,
) -> Result<()> {
    let base_rev = pending.base_revision;

    retire_removed_data_files(tx, table, base_rev, &pending.removed_data_files).await?;
    let added_data = register_added_data_files(tx, table, base_rev, &pending.added_data_files)?;

    let external_added_dvs: HashMap<&str, &DeletionVectorMetadata> = pending
        .added_delete_files
        .iter()
        .map(|dv| (dv.target_file.as_str(), dv))
        .collect();
    let new_dvs: HashMap<&str, &DeletionVectorReplacement> = result
        .deletion_vectors
        .iter()
        .map(|rep| (rep.current.target_file.as_str(), rep))
        .collect();

    reconcile_external_delete_files(
        tx,
        table,
        base_rev,
        dv_revision,
        &added_data,
        &external_added_dvs,
        &new_dvs,
    )
    .await?;

    apply_compacted_file_deletes(
        tx,
        table,
        dv_revision,
        &added_data,
        &external_added_dvs,
        &result.deletion_vectors,
    )
}

async fn retire_removed_data_files(
    tx: &DbTransaction,
    table: &TableKey<'_>,
    base_rev: u64,
    removed_data_files: &[String],
) -> Result<()> {
    for path in removed_data_files {
        let key = table.data_file(path);
        if let Some(bytes) = tx.get(&key).await? {
            let mut file: VersionedDataFile = decode(&bytes)?;
            file.removed_revision = Some(base_rev);
            tx.put(key, encode(&file)?)?;
        }

        tx.delete(table.current_deletion_vector(path))?;

        let scan = table.deletion_vectors_for_target(path);
        let mut scan = tx.scan_prefix(scan.prefix, scan.suffix).await?;
        while let Some(entry) = scan.next().await? {
            tx.delete(entry.key)?;
        }
    }

    Ok(())
}

fn register_added_data_files<'a>(
    tx: &DbTransaction,
    table: &TableKey<'_>,
    base_rev: u64,
    added_data_files: &'a [ExternalDataFile],
) -> Result<HashMap<&'a str, &'a DataFileMetadata>> {
    let mut added_map = HashMap::with_capacity(added_data_files.len());

    for added in added_data_files {
        let file = VersionedDataFile {
            metadata: added.metadata.clone(),
            schema_id: added.schema_id,
            added_revision: base_rev,
            removed_revision: None,
        };
        tx.put(table.data_file(&added.metadata.path), encode(&file)?)?;
        added_map.insert(added.metadata.path.as_str(), &added.metadata);
    }

    Ok(added_map)
}

async fn reconcile_external_delete_files(
    tx: &DbTransaction,
    table: &TableKey<'_>,
    base_rev: u64,
    dv_revision: u64,
    added_data: &HashMap<&str, &DataFileMetadata>,
    external_added_dvs: &HashMap<&str, &DeletionVectorMetadata>,
    new_dvs: &HashMap<&str, &DeletionVectorReplacement>,
) -> Result<()> {
    for (&target, &dv_ext) in external_added_dvs {
        let file: VersionedDataFile = decode(
            &tx.get(table.data_file(target))
                .await?
                .ok_or(Error::InvalidTaskResult)?,
        )?;
        if file.removed_revision.is_some() || dv_ext.cardinality > file.metadata.num_rows {
            return Err(Error::InvalidTaskResult);
        }

        let had_unreconciled_live_dv = if added_data.contains_key(target) {
            false
        } else {
            supersede_untouched_file_vectors(tx, table, target, base_rev, dv_revision).await?
        };

        if let Some(&replacement) = new_dvs.get(target) {
            if replacement.previous.as_ref() != Some(dv_ext)
                || replacement.current.cardinality < dv_ext.cardinality
                || replacement.current.cardinality > file.metadata.num_rows
            {
                return Err(Error::InvalidTaskResult);
            }

            put_versioned_vector(tx, table, dv_ext, base_rev, Some(dv_revision), false)?;
            put_versioned_vector(tx, table, &replacement.current, dv_revision, None, true)?;
        } else {
            if had_unreconciled_live_dv {
                return Err(Error::InvalidTaskResult);
            }

            put_versioned_vector(tx, table, dv_ext, base_rev, None, true)?;
        }
    }

    Ok(())
}

async fn supersede_untouched_file_vectors(
    tx: &DbTransaction,
    table: &TableKey<'_>,
    target: &str,
    base_rev: u64,
    dv_revision: u64,
) -> Result<bool> {
    let mut had_unreconciled_live_dv = false;
    let scan = table.deletion_vectors_for_target(target);
    let mut scan = tx.scan_prefix(scan.prefix, scan.suffix).await?;

    while let Some(entry) = scan.next().await? {
        let mut existing: VersionedDeletionVector = decode(&entry.value)?;
        if existing.added_revision <= base_rev {
            tx.delete(entry.key)?;
        } else if existing.removed_revision.is_none() {
            had_unreconciled_live_dv = true;
            existing.removed_revision = Some(dv_revision);
            tx.put(entry.key, encode(&existing)?)?;
        }
    }

    Ok(had_unreconciled_live_dv)
}

fn apply_compacted_file_deletes(
    tx: &DbTransaction,
    table: &TableKey<'_>,
    dv_revision: u64,
    added_data: &HashMap<&str, &DataFileMetadata>,
    external_added_dvs: &HashMap<&str, &DeletionVectorMetadata>,
    replacements: &[DeletionVectorReplacement],
) -> Result<()> {
    for replacement in replacements {
        let target = replacement.current.target_file.as_str();
        if external_added_dvs.contains_key(target) {
            continue;
        }

        let Some(added) = added_data.get(target) else {
            return Err(Error::InvalidTaskResult);
        };
        if replacement.previous.is_some() || replacement.current.cardinality > added.num_rows {
            return Err(Error::InvalidTaskResult);
        }

        put_versioned_vector(tx, table, &replacement.current, dv_revision, None, true)?;
    }

    Ok(())
}

fn put_versioned_vector(
    tx: &DbTransaction,
    table: &TableKey<'_>,
    metadata: &DeletionVectorMetadata,
    added_revision: u64,
    removed_revision: Option<u64>,
    set_current: bool,
) -> Result<()> {
    let encoded = encode(&VersionedDeletionVector {
        metadata: metadata.clone(),
        added_revision,
        removed_revision,
    })?;

    tx.put(
        table.deletion_vector(&metadata.target_file, added_revision),
        encoded.clone(),
    )?;
    if set_current {
        tx.put(
            table.current_deletion_vector(&metadata.target_file),
            encoded,
        )?;
    }

    Ok(())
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
        validate_vector(vector)?;
    }

    let mut added_dv_targets = HashSet::with_capacity(request.added_delete_files.len());
    for vector in &request.added_delete_files {
        validate_vector(vector)?;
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

    let mut targets = HashSet::with_capacity(result.deletion_vectors.len());
    for replacement in &result.deletion_vectors {
        validate_vector(&replacement.current)?;
        if !targets.insert(replacement.current.target_file.as_str()) {
            return Err(Error::InvalidTaskResult);
        }

        if let Some(previous) = &replacement.previous {
            validate_vector(previous)?;
            if previous.target_file != replacement.current.target_file {
                return Err(Error::InvalidTaskResult);
            }
        }
    }

    Ok(())
}

fn validate_vector(vector: &DeletionVectorMetadata) -> Result<()> {
    if vector.puffin_path.is_empty()
        || vector.target_file.is_empty()
        || vector.length == 0
        || vector
            .offset
            .checked_add(vector.length)
            .is_none_or(|end| end > vector.file_size)
    {
        return Err(Error::InvalidTaskResult);
    }

    Ok(())
}
