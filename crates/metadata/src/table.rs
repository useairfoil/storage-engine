use std::sync::Arc;

use iceberg::{TableIdent, spec::TableMetadata};
use se_iceberg::storage::ObjectStoreStorageFactory;
use serde::{Deserialize, Serialize};
use slatedb::{DbTransaction, ErrorKind, IsolationLevel};
use tracing::{info, instrument};
use uuid::Uuid;

use crate::{
    BatchDescriptor, CatalogId, Error, IndexDelta, IndexRebaseDelta, Metadata, PendingRebase,
    PreparedCommit, Result, TableState, VersionedDataFile, VersionedDeletionVector,
    encoding::{TableKey, TableRecordType, WalStateValue, decode},
    state::TableStateMachine,
    tasks::{self, PersistedTaskFailure, TaskKind},
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TablePatch {
    pub table_ident: TableIdent,
}

#[derive(Serialize)]
pub struct TableDebugState {
    pub catalog_id: CatalogId,
    pub table_uuid: Uuid,
    #[serde(flatten)]
    pub state: TableState,
    pub next_sequence: u64,
    pub materializer_epoch: u64,
    pub wal: Vec<BatchDescriptor>,
    pub wal_deletions: Vec<crate::WalDeletion>,
    pub files: Vec<VersionedDataFile>,
    pub deletion_vectors: Vec<VersionedDeletionVector>,
    pub index_deltas: Vec<IndexDelta>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub index_rebase_deltas: Vec<IndexRebaseDelta>,
    pub prepared_commit: Option<PreparedCommit>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_rebase: Option<PendingRebase>,
}

impl Metadata {
    /// Loads catalog metadata and durably records the table binding and checkpoint interval.
    #[instrument(name = "metadata.resolve_table", skip_all, fields(catalog.id = %catalog_id, table.ident = %table))]
    pub async fn resolve_table(
        &self,
        catalog_id: &CatalogId,
        table: &TableIdent,
    ) -> Result<TableMetadata> {
        info!(catalog.id = %catalog_id, table.ident = %table, "resolving table");

        let metadata = self.load_catalog_table(catalog_id, table).await?;
        let checkpoint_interval_sec = parse_checkpoint_interval(&metadata)?;
        let table_key = TableKey {
            catalog_id,
            table_uuid: metadata.uuid(),
        };

        loop {
            let tx = self.db.begin(IsolationLevel::SerializableSnapshot).await?;
            let now = self.clock.now();
            let mut machine = TableStateMachine::load_or_init(&tx, table_key, table).await?;
            if machine.state().is_deleting() {
                return Err(Error::TableDeleting(metadata.uuid()));
            }
            if machine.state().is_halted() {
                if !can_unhalt_on_lookup(&tx, &table_key).await? {
                    return Err(Error::TableHalted(metadata.uuid()));
                }

                let next_sequence = read_next_sequence(&tx, &table_key).await?;
                machine.resume(&tx, next_sequence, now)?;
            }
            machine.rebind_and_configure(table, checkpoint_interval_sec, now)?;
            machine.save(&tx).await?;

            match tx.commit().await {
                Ok(handle) => {
                    if let Some(handle) = handle {
                        handle.await_durable().await?;
                    }

                    return Ok(metadata);
                }
                Err(error) if error.kind() == ErrorKind::Transaction => continue,
                Err(error) => return Err(error.into()),
            }
        }
    }

    /// Updates a tracked table's Airfoil metadata binding after verifying it against the catalog.
    #[instrument(name = "metadata.update_table", skip_all, fields(catalog.id = %catalog_id, table.uuid = %table_uuid, table.ident = %patch.table_ident))]
    pub async fn update_table(
        &self,
        catalog_id: &CatalogId,
        table_uuid: Uuid,
        patch: TablePatch,
    ) -> Result<()> {
        info!(catalog.id = %catalog_id, table.uuid = %table_uuid, table.ident = %patch.table_ident, "updating table");

        let metadata = self
            .load_catalog_table(catalog_id, &patch.table_ident)
            .await?;
        if metadata.uuid() != table_uuid {
            return Err(Error::TableUuidMismatch {
                expected: table_uuid,
                actual: metadata.uuid(),
            });
        }

        let checkpoint_interval_sec = parse_checkpoint_interval(&metadata)?;
        let table_key = TableKey {
            catalog_id,
            table_uuid,
        };

        loop {
            let tx = self.db.begin(IsolationLevel::SerializableSnapshot).await?;
            let now = self.clock.now();
            let mut machine = TableStateMachine::load(&tx, table_key).await?;

            machine.rebind_and_configure(&patch.table_ident, checkpoint_interval_sec, now)?;

            if machine.state().is_halted() && can_unhalt_on_lookup(&tx, &table_key).await? {
                let next_sequence = read_next_sequence(&tx, &table_key).await?;
                machine.resume(&tx, next_sequence, now)?;
            }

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

    /// Resumes a halted table, clearing ingestion task failures and re-enqueuing pending work.
    pub async fn resume_table(&self, catalog_id: &CatalogId, table_uuid: Uuid) -> Result<()> {
        info!(catalog.id = %catalog_id, table.uuid = %table_uuid, "resuming table");

        let table = TableKey {
            catalog_id,
            table_uuid,
        };

        loop {
            let tx = self.db.begin(IsolationLevel::SerializableSnapshot).await?;
            let mut machine = TableStateMachine::load(&tx, table).await?;
            let next_sequence = read_next_sequence(&tx, &table).await?;

            if !machine.resume(&tx, next_sequence, self.clock.now())? {
                self.db.flush().await?;
                return Ok(());
            }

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

    /// Marks a table for deletion and replaces its scheduled work with a deletion job.
    pub async fn delete_table(&self, catalog_id: &CatalogId, table_uuid: Uuid) -> Result<()> {
        info!(catalog.id = %catalog_id, table.uuid = %table_uuid, "deleting table");

        let table = TableKey {
            catalog_id,
            table_uuid,
        };

        loop {
            let tx = self.db.begin(IsolationLevel::SerializableSnapshot).await?;
            let mut machine = TableStateMachine::load(&tx, table).await?;

            if !machine.begin_delete(&tx, self.clock.now())? {
                self.db.flush().await?;
                return Ok(());
            }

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

    /// Removes all persisted table records after its deletion worker finishes.
    pub async fn complete_delete_table(&self, token: &crate::TaskToken) -> Result<()> {
        info!(catalog.id = %token.catalog_id, table.uuid = %token.table_uuid, "completing table deletion");

        loop {
            let tx = self.db.begin(IsolationLevel::SerializableSnapshot).await?;
            let table = TableKey::for_token(token);

            if tx
                .get(table.record(TableRecordType::TableState))
                .await?
                .is_none()
            {
                self.db.flush().await?;
                return Ok(());
            }

            let (state, assignment) = self.active_assignment(&tx, token).await?;
            if assignment.task != crate::Task::DeleteTable {
                return Err(Error::InvalidTaskResult);
            }

            TableStateMachine::from_state(table, state)
                .destroy(&tx, token)
                .await?;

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

    /// Dumps a consistent snapshot of a resolved table's persisted metadata without changing it.
    pub async fn debug_table(
        &self,
        catalog_id: &CatalogId,
        table_uuid: Uuid,
    ) -> Result<TableDebugState> {
        info!(catalog.id = %catalog_id, table.uuid = %table_uuid, "reading table debug state");

        let snapshot = self.db.snapshot().await?;
        let table = TableKey {
            catalog_id,
            table_uuid,
        };
        let state = decode(
            &snapshot
                .get(table.record(TableRecordType::TableState))
                .await?
                .ok_or(Error::TableNotResolved(table_uuid))?,
        )?;
        let wal_state: WalStateValue = snapshot
            .get(table.record(TableRecordType::WalState))
            .await?
            .map(|bytes| decode(&bytes))
            .transpose()?
            .unwrap_or_default();
        let scan = table.wal_batches(..);
        let mut scan = snapshot.scan_prefix(scan.prefix, scan.suffix).await?;
        let mut wal = Vec::new();

        while let Some(entry) = scan.next().await? {
            wal.push(BatchDescriptor {
                sequence: table.wal_sequence(&entry.key)?,
                metadata: decode(&entry.value)?,
            });
        }

        let scan = table.scan(TableRecordType::WalDeletion);
        let mut scan = snapshot.scan_prefix(scan.prefix, scan.suffix).await?;
        let mut wal_deletions = Vec::new();
        while let Some(entry) = scan.next().await? {
            wal_deletions.push(decode(&entry.value)?);
        }

        let scan = table.scan(TableRecordType::DataFile);
        let mut scan = snapshot.scan_prefix(scan.prefix, scan.suffix).await?;
        let mut files = Vec::new();
        while let Some(entry) = scan.next().await? {
            files.push(decode(&entry.value)?);
        }

        let scan = table.scan(TableRecordType::DeletionVector);
        let mut scan = snapshot.scan_prefix(scan.prefix, scan.suffix).await?;
        let mut deletion_vectors = Vec::new();
        while let Some(entry) = scan.next().await? {
            deletion_vectors.push(decode(&entry.value)?);
        }

        let scan = table.scan(TableRecordType::IndexDelta);
        let mut scan = snapshot.scan_prefix(scan.prefix, scan.suffix).await?;
        let mut index_deltas = Vec::new();
        while let Some(entry) = scan.next().await? {
            index_deltas.push(decode(&entry.value)?);
        }

        let scan = table.scan(TableRecordType::IndexRebaseDelta);
        let mut scan = snapshot.scan_prefix(scan.prefix, scan.suffix).await?;
        let mut index_rebase_deltas = Vec::new();
        while let Some(entry) = scan.next().await? {
            index_rebase_deltas.push(decode(&entry.value)?);
        }

        Ok(TableDebugState {
            catalog_id: catalog_id.clone(),
            table_uuid,
            state,
            next_sequence: wal_state.next_sequence,
            materializer_epoch: wal_state.materializer_epoch,
            wal,
            wal_deletions,
            files,
            deletion_vectors,
            index_deltas,
            index_rebase_deltas,
            prepared_commit: snapshot
                .get(table.record(TableRecordType::PreparedCommit))
                .await?
                .map(|bytes| decode(&bytes))
                .transpose()?,
            pending_rebase: snapshot
                .get(table.record(TableRecordType::PendingRebase))
                .await?
                .map(|bytes| decode(&bytes))
                .transpose()?,
        })
    }

    async fn load_catalog_table(
        &self,
        catalog_id: &CatalogId,
        table: &TableIdent,
    ) -> Result<TableMetadata> {
        let config = self
            .get_catalog(catalog_id)
            .await?
            .ok_or_else(|| Error::CatalogNotFound(catalog_id.clone()))?;
        let catalog = config
            .to_catalog(catalog_id, Arc::new(ObjectStoreStorageFactory))
            .await?;

        Ok(catalog.load_table(table).await?.metadata().clone())
    }
}

fn parse_checkpoint_interval(metadata: &TableMetadata) -> Result<u64> {
    Ok(metadata
        .properties()
        .get(tasks::CHECKPOINT_INTERVAL_PROPERTY)
        .map(|value| {
            value
                .parse::<u64>()
                .ok()
                .filter(|seconds| *seconds <= 900)
                .ok_or_else(|| Error::InvalidCheckpointInterval(value.clone()))
        })
        .transpose()?
        .unwrap_or(tasks::DEFAULT_CHECKPOINT_INTERVAL_SEC))
}

async fn can_unhalt_on_lookup(tx: &DbTransaction, table: &TableKey<'_>) -> Result<bool> {
    let mut has_lookup_failure = false;

    for kind in [TaskKind::Materialize, TaskKind::Reconcile] {
        if let Some(bytes) = tx.get(&table.task_failure(kind)).await? {
            let failure: PersistedTaskFailure = decode(&bytes)?;
            if failure.code.is_non_transient() {
                if failure.code.is_resolved_by_table_lookup() {
                    has_lookup_failure = true;
                } else {
                    return Ok(false);
                }
            }
        }
    }

    Ok(has_lookup_failure)
}

async fn read_next_sequence(tx: &DbTransaction, table: &TableKey<'_>) -> Result<u64> {
    let wal_state: WalStateValue = tx
        .get(table.record(TableRecordType::WalState))
        .await?
        .map(|bytes| decode(&bytes))
        .transpose()?
        .unwrap_or_default();

    Ok(wal_state.next_sequence)
}
