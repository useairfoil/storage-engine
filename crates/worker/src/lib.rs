//! A single worker executing tasks from the metadata server.

mod delete_table;
mod garbage_collect_wal;
mod materialize;
mod rebase_index;
mod reconcile;

use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
    time::Duration,
};

use iceberg::{io::StorageFactory, table::Table};
use object_store::{ObjectStore, path::Path};
use se_common::{clock::SystemClock, rand::SeRand};
use se_materialization::TableIndex;
use se_metadata_client::{
    CatalogCache, CatalogCacheError, CatalogId, ClaimedTask, MetadataClient, TaskClaim,
    TaskFailureCode, TaskToken,
};
use tokio_util::sync::CancellationToken;
use tracing::{Span, info, instrument, warn};
use uuid::Uuid;

pub const DEFAULT_INDEX_CACHE_SIZE: usize = 64;

const POLL_INTERVAL: Duration = Duration::from_secs(1);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WorkerOptions {
    pub index_cache_size: usize,
}

pub struct Worker {
    worker_id: Uuid,
    metadata: Arc<dyn MetadataClient>,
    catalogs: CatalogCache,
    rng: Arc<SeRand>,
    clock: Arc<dyn SystemClock>,
    object_store: Arc<dyn ObjectStore>,
    index_cache: Mutex<IndexCache<TableIndex>>,
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("metadata request failed: {0}")]
    Metadata(#[from] se_metadata_client::Error),

    #[error("catalog not found")]
    CatalogNotFound,

    #[error("iceberg error: {0}")]
    Iceberg(#[from] iceberg::Error),

    #[error("object store error: {0}")]
    ObjectStore(#[from] object_store::Error),

    #[error("loaded table UUID {actual} does not match assigned table UUID {expected}")]
    TableUuidMismatch { expected: Uuid, actual: Uuid },

    #[error("materialization failed: {0}")]
    Materialization(#[from] se_materialization::Error),

    #[error("reconciliation failed: {0}")]
    Reconciliation(#[from] se_reconciliation::Error),

    #[error("progress heartbeat failed: {0}")]
    Heartbeat(se_metadata_client::Error),

    #[error("worker task cancelled")]
    Cancelled,
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

struct IndexCache<V> {
    capacity: usize,
    entries: VecDeque<((CatalogId, Uuid), V)>,
}

impl Default for WorkerOptions {
    fn default() -> Self {
        Self {
            index_cache_size: DEFAULT_INDEX_CACHE_SIZE,
        }
    }
}

impl Worker {
    /// Creates a new worker bound to the given metadata client and storage backends.
    pub fn new(
        worker_id: Uuid,
        metadata: Arc<dyn MetadataClient>,
        object_store: Arc<dyn ObjectStore>,
        storage_factory: Arc<dyn StorageFactory>,
        options: WorkerOptions,
        rng: Arc<SeRand>,
        clock: Arc<dyn SystemClock>,
    ) -> Self {
        let catalogs = CatalogCache::new(metadata.clone(), storage_factory, clock.clone());

        Self {
            worker_id,
            metadata,
            catalogs,
            rng,
            clock,
            object_store,
            index_cache: Mutex::new(IndexCache::new(options.index_cache_size)),
        }
    }

    /// Executes and supervises one task at a time until cancelled, closing cached indexes on exit.
    pub async fn run(self, ct: CancellationToken) -> Result<()> {
        let outcome = self.run_loop(ct).await;
        self.close_cached_indexes().await;
        outcome
    }

    async fn run_loop(&self, ct: CancellationToken) -> Result<()> {
        loop {
            let Some(assignment) = ct
                .run_until_cancelled(self.metadata.claim_task(self.worker_id))
                .await
            else {
                return Ok(());
            };

            match assignment? {
                Some(claimed) => {
                    let timeout = claimed.timeout;
                    let claim = claimed.claim;
                    let token = claim.token.clone();
                    let task_kind = claim.task.task_kind();
                    info!(worker.id = %self.worker_id, attempt.id = %token.attempt_id, catalog.id = %token.catalog_id, table.ident = %token.table_ident, table.uuid = %token.table_uuid, task.kind = task_kind, "task assigned");

                    match Box::pin(self.run_task(claim, timeout, ct.clone())).await {
                        Ok(()) => {
                            info!(worker.id = %self.worker_id, attempt.id = %token.attempt_id, catalog.id = %token.catalog_id, table.ident = %token.table_ident, table.uuid = %token.table_uuid, task.kind = task_kind, "task completed");
                        }
                        Err(error) if error.is_cancelled() || ct.is_cancelled() => {
                            return Ok(());
                        }
                        Err(error) if error.is_fenced() => {
                            info!(worker.id = %self.worker_id, attempt.id = %token.attempt_id, catalog.id = %token.catalog_id, table.ident = %token.table_ident, table.uuid = %token.table_uuid, task.kind = task_kind, "task fenced");
                        }
                        Err(error) => {
                            tracing::error!(error = %error, worker.id = %self.worker_id, attempt.id = %token.attempt_id, catalog.id = %token.catalog_id, table.ident = %token.table_ident, table.uuid = %token.table_uuid, task.kind = task_kind, message = "task failed");

                            if error.is_heartbeat() {
                                return Err(error);
                            }

                            // Release only the attempt; accepted progress and prepared commits survive.
                            let Some(failed) = ct
                                .run_until_cancelled(
                                    self.metadata.fail_task(token, error.failure_code()),
                                )
                                .await
                            else {
                                return Ok(());
                            };
                            match failed {
                                Ok(()) | Err(se_metadata_client::Error::TaskFenced) => {}
                                Err(error) => return Err(error.into()),
                            }
                        }
                    }
                }
                None => {
                    if ct
                        .run_until_cancelled(self.clock.sleep(POLL_INTERVAL))
                        .await
                        .is_none()
                    {
                        return Ok(());
                    }
                }
            }
        }
    }

    #[instrument(
        name = "worker.task",
        skip_all,
        fields(
            worker.id = %self.worker_id,
            attempt.id = %claim.token.attempt_id,
            catalog.id = %claim.token.catalog_id,
            table.ident = %claim.token.table_ident,
            table.uuid = %claim.token.table_uuid,
            task.kind = claim.task.task_kind(),
            task.start_delay_ms,
        ),
        err
    )]
    async fn run_task(
        &self,
        claim: TaskClaim,
        timeout: Duration,
        ct: CancellationToken,
    ) -> Result<()> {
        if ct.is_cancelled() {
            return Err(Error::Cancelled);
        }

        if let Some(eligible_at) = claim.eligible_at {
            let delay = (self.clock.now() - eligible_at)
                .to_std()
                .unwrap_or_default();
            Span::current().record("task.start_delay_ms", delay.as_secs_f64() * 1000.0);
        }

        let heartbeat =
            self.metadata
                .heartbeat_task(claim.token.clone(), timeout, self.clock.clone());
        match claim.task {
            ClaimedTask::Materialize {
                range,
                schema_id,
                epoch,
                last_index_delta,
            } => {
                self.materialize(
                    claim.token,
                    range,
                    schema_id,
                    epoch,
                    last_index_delta,
                    heartbeat,
                    ct,
                )
                .await
            }
            ClaimedTask::RebaseIndex {
                epoch,
                applied_through,
                last_index_delta,
                rebase,
            } => {
                self.rebase_index(
                    claim.token,
                    epoch,
                    applied_through,
                    last_index_delta,
                    rebase,
                    heartbeat,
                    ct,
                )
                .await
            }
            ClaimedTask::Reconcile(input) => {
                self.reconcile(claim.token, input, heartbeat, ct).await
            }
            ClaimedTask::DeleteTable => self.delete_table(claim.token, heartbeat, ct).await,
            ClaimedTask::GarbageCollectWal { batches } => {
                self.garbage_collect_wal(claim.token, batches, heartbeat, ct)
                    .await
            }
        }
    }

    pub(crate) async fn load_table(
        &self,
        token: &TaskToken,
        ct: &CancellationToken,
    ) -> Result<Table> {
        let (catalog, from_cache) = ct
            .run_until_cancelled(self.catalogs.get_with_status(&token.catalog_id))
            .await
            .ok_or(Error::Cancelled)?
            .map_err(|error| match error {
                CatalogCacheError::Metadata(error) => Error::Metadata(error),
                CatalogCacheError::Iceberg(error) => Error::Iceberg(error),
            })?
            .ok_or(Error::CatalogNotFound)?;

        let table = match ct
            .run_until_cancelled(catalog.load_table(&token.table_ident))
            .await
            .ok_or(Error::Cancelled)?
        {
            Ok(table) => table,
            Err(error)
                if from_cache
                    && !matches!(
                        error.kind(),
                        iceberg::ErrorKind::TableNotFound | iceberg::ErrorKind::NamespaceNotFound
                    ) =>
            {
                let (refreshed, config_changed) = ct
                    .run_until_cancelled(
                        self.catalogs
                            .refresh_after_error(&token.catalog_id, &catalog),
                    )
                    .await
                    .ok_or(Error::Cancelled)?
                    .map_err(|refresh_error| match refresh_error {
                        CatalogCacheError::Metadata(err) => Error::Metadata(err),
                        CatalogCacheError::Iceberg(err) => Error::Iceberg(err),
                    })?
                    .ok_or(Error::CatalogNotFound)?;

                if config_changed {
                    ct.run_until_cancelled(refreshed.load_table(&token.table_ident))
                        .await
                        .ok_or(Error::Cancelled)??
                } else {
                    return Err(error.into());
                }
            }
            Err(error) => return Err(error.into()),
        };

        let actual = table.metadata().uuid();

        if actual != token.table_uuid {
            return Err(Error::TableUuidMismatch {
                expected: token.table_uuid,
                actual,
            });
        }

        Ok(table)
    }

    pub(crate) fn index_path(token: &TaskToken) -> Path {
        Path::from("catalogs")
            .join(token.catalog_id.to_string())
            .join("tables")
            .join(token.table_uuid.to_string())
            .join("pk-index")
    }

    pub(crate) async fn open_index(
        &self,
        token: &TaskToken,
        epoch: u64,
        ct: &CancellationToken,
    ) -> Result<TableIndex> {
        if ct.is_cancelled() {
            return Err(Error::Cancelled);
        }

        let key = (token.catalog_id.clone(), token.table_uuid);
        let cached = self.take_cached_index(&key);

        if let Some(mut index) = cached {
            if epoch < index.epoch() {
                if let Some(evicted) = self.put_cached_index(key, index) {
                    let _ = evicted.close().await;
                }
                return Err(se_materialization::Error::IndexFenced.into());
            }

            match ct.run_until_cancelled(index.acquire_epoch(epoch)).await {
                Some(Ok(())) => return Ok(index),
                Some(Err(_)) => {
                    let _ = index.close().await;
                }
                None => {
                    let _ = index.close().await;
                    return Err(Error::Cancelled);
                }
            }
        }

        Ok(ct
            .run_until_cancelled(TableIndex::open(
                Self::index_path(token),
                self.object_store.clone(),
                epoch,
                self.rng.clone(),
                self.clock.clone(),
            ))
            .await
            .ok_or(Error::Cancelled)??)
    }

    pub(crate) async fn release_index(
        &self,
        token: &TaskToken,
        index: TableIndex,
        completed: bool,
        applied: se_materialization::Result<()>,
    ) {
        if completed && applied.is_ok() {
            let key = (token.catalog_id.clone(), token.table_uuid);
            if let Some(evicted) = self.put_cached_index(key, index) {
                close_index(evicted, Ok(())).await;
            }
        } else {
            close_index(index, applied).await;
        }
    }

    pub(crate) async fn evict_index(&self, token: &TaskToken) -> bool {
        let key = (token.catalog_id.clone(), token.table_uuid);
        if let Some(index) = self.take_cached_index(&key) {
            close_index(index, Ok(())).await;
            true
        } else {
            false
        }
    }

    async fn close_cached_indexes(&self) {
        // PANIC: index_cache mutex only guards in-memory VecDeque operations and is never poisoned.
        let indexes = self.index_cache.lock().expect("index_cache lock").drain();
        for index in indexes {
            close_index(index, Ok(())).await;
        }
    }

    fn take_cached_index(&self, key: &(CatalogId, Uuid)) -> Option<TableIndex> {
        // PANIC: index_cache mutex only guards in-memory VecDeque operations and is never poisoned.
        self.index_cache.lock().expect("index_cache lock").take(key)
    }

    fn put_cached_index(&self, key: (CatalogId, Uuid), index: TableIndex) -> Option<TableIndex> {
        // PANIC: index_cache mutex only guards in-memory VecDeque operations and is never poisoned.
        self.index_cache
            .lock()
            .expect("index_cache lock")
            .insert(key, index)
    }
}

impl Error {
    /// Returns whether the task stopped due to cooperative cancellation.
    pub fn is_cancelled(&self) -> bool {
        matches!(
            self,
            Self::Cancelled
                | Self::Materialization(se_materialization::Error::Cancelled)
                | Self::Reconciliation(se_reconciliation::Error::Cancelled)
        )
    }

    /// Returns whether metadata fenced the task attempt.
    pub fn is_fenced(&self) -> bool {
        matches!(
            self,
            Self::Metadata(se_metadata_client::Error::TaskFenced)
                | Self::Heartbeat(se_metadata_client::Error::TaskFenced)
                | Self::Materialization(
                    se_materialization::Error::IndexFenced
                        | se_materialization::Error::Heartbeat(
                            se_metadata_client::Error::TaskFenced,
                        )
                )
                | Self::Reconciliation(se_reconciliation::Error::Heartbeat(
                    se_metadata_client::Error::TaskFenced,
                ))
        )
    }

    /// Returns whether a task progress heartbeat failed.
    pub fn is_heartbeat(&self) -> bool {
        matches!(
            self,
            Self::Heartbeat(_)
                | Self::Materialization(se_materialization::Error::Heartbeat(_))
                | Self::Reconciliation(se_reconciliation::Error::Heartbeat(_))
        )
    }

    /// Maps a worker failure into a sanitized task failure code for table status reporting.
    pub fn failure_code(&self) -> TaskFailureCode {
        match self {
            Self::CatalogNotFound => TaskFailureCode::CatalogNotFound,
            Self::TableUuidMismatch { .. } => TaskFailureCode::TableUuidMismatch,
            Self::Iceberg(error) => classify_iceberg_error(error),
            Self::ObjectStore(_) => TaskFailureCode::StorageError,
            Self::Materialization(error) => match error {
                se_materialization::Error::SchemaMissing(_) => TaskFailureCode::SchemaNotFound,
                se_materialization::Error::Iceberg(error) => classify_iceberg_error(error),
                error if error.is_storage() => TaskFailureCode::StorageError,
                _ => TaskFailureCode::MaterializationError,
            },
            Self::Reconciliation(error) => match error {
                se_reconciliation::Error::Iceberg(error) => classify_iceberg_error(error),
                se_reconciliation::Error::Conflict(_) => TaskFailureCode::ReconciliationConflict,
                _ => TaskFailureCode::InternalError,
            },
            Self::Metadata(error) => match error {
                se_metadata_client::Error::CatalogNotFound => TaskFailureCode::CatalogNotFound,
                se_metadata_client::Error::TableUuidMismatch => TaskFailureCode::TableUuidMismatch,
                se_metadata_client::Error::ReconciliationConflict => {
                    TaskFailureCode::ReconciliationConflict
                }
                se_metadata_client::Error::UnsupportedReconciliation => {
                    TaskFailureCode::UnsupportedReconciliation
                }
                se_metadata_client::Error::NotFound
                | se_metadata_client::Error::TableNotFound(_) => TaskFailureCode::TableNotFound,
                _ => TaskFailureCode::InternalError,
            },
            Self::Heartbeat(_) | Self::Cancelled => TaskFailureCode::InternalError,
        }
    }
}

impl<V> IndexCache<V> {
    fn new(capacity: usize) -> Self {
        Self {
            capacity,
            entries: VecDeque::with_capacity(capacity),
        }
    }

    fn take(&mut self, key: &(CatalogId, Uuid)) -> Option<V> {
        let pos = self.entries.iter().position(|(k, _)| k == key)?;
        self.entries.remove(pos).map(|(_, index)| index)
    }

    fn insert(&mut self, key: (CatalogId, Uuid), index: V) -> Option<V> {
        if self.capacity == 0 {
            return Some(index);
        }

        let mut evicted = self.take(&key);
        if evicted.is_none() && self.entries.len() >= self.capacity {
            evicted = self.entries.pop_front().map(|(_, old)| old);
        }
        self.entries.push_back((key, index));
        evicted
    }

    fn drain(&mut self) -> Vec<V> {
        self.entries.drain(..).map(|(_, index)| index).collect()
    }
}

async fn close_index(index: TableIndex, applied: se_materialization::Result<()>) {
    let closed = index.close().await;
    if let Err(error) = applied.and(closed) {
        // Local maintenance must not turn an accepted completion into a failed task.
        warn!(
            error = %error,
            message = "index maintenance failed; recovering on next assignment"
        );
    }
}

fn classify_iceberg_error(error: &iceberg::Error) -> TaskFailureCode {
    match error.kind() {
        iceberg::ErrorKind::TableNotFound | iceberg::ErrorKind::NamespaceNotFound => {
            TaskFailureCode::TableNotFound
        }
        _ => TaskFailureCode::CatalogError,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn failure_code_classifies_worker_errors() {
        let cases = [
            ("catalog_not_found", Error::CatalogNotFound.failure_code()),
            (
                "table_uuid_mismatch",
                Error::TableUuidMismatch {
                    expected: Uuid::from_u128(1),
                    actual: Uuid::from_u128(2),
                }
                .failure_code(),
            ),
            (
                "iceberg_table_not_found",
                Error::Iceberg(iceberg::Error::new(
                    iceberg::ErrorKind::TableNotFound,
                    "missing",
                ))
                .failure_code(),
            ),
            (
                "iceberg_unexpected",
                Error::Iceberg(iceberg::Error::new(iceberg::ErrorKind::Unexpected, "boom"))
                    .failure_code(),
            ),
            (
                "object_store",
                Error::ObjectStore(object_store::Error::Generic {
                    store: "s3",
                    source: "io".into(),
                })
                .failure_code(),
            ),
            (
                "schema_missing",
                Error::Materialization(se_materialization::Error::SchemaMissing(1)).failure_code(),
            ),
            (
                "materialization_wal_storage",
                Error::Materialization(se_materialization::Error::Wal(se_wal::Error::Storage(
                    "io".into(),
                )))
                .failure_code(),
            ),
            (
                "materialization_other",
                Error::Materialization(se_materialization::Error::InvalidWalRange).failure_code(),
            ),
            (
                "reconciliation_conflict",
                Error::Metadata(se_metadata_client::Error::ReconciliationConflict).failure_code(),
            ),
            (
                "unsupported_reconciliation",
                Error::Metadata(se_metadata_client::Error::UnsupportedReconciliation)
                    .failure_code(),
            ),
            (
                "metadata_catalog_not_found",
                Error::Metadata(se_metadata_client::Error::CatalogNotFound).failure_code(),
            ),
            (
                "metadata_table_uuid_mismatch",
                Error::Metadata(se_metadata_client::Error::TableUuidMismatch).failure_code(),
            ),
            (
                "metadata_not_found",
                Error::Metadata(se_metadata_client::Error::NotFound).failure_code(),
            ),
            (
                "invalid_reconciliation",
                Error::Reconciliation(se_reconciliation::Error::InvalidInput("bad plan".into()))
                    .failure_code(),
            ),
            (
                "reconciliation_conflict_error",
                Error::Reconciliation(se_reconciliation::Error::Conflict("external append"))
                    .failure_code(),
            ),
            (
                "reconciliation_iceberg_table_not_found",
                Error::Reconciliation(se_reconciliation::Error::Iceberg(iceberg::Error::new(
                    iceberg::ErrorKind::TableNotFound,
                    "missing",
                )))
                .failure_code(),
            ),
        ];

        insta::assert_yaml_snapshot!(cases, @r"
        - - catalog_not_found
          - catalog_not_found
        - - table_uuid_mismatch
          - table_uuid_mismatch
        - - iceberg_table_not_found
          - table_not_found
        - - iceberg_unexpected
          - catalog_error
        - - object_store
          - storage_error
        - - schema_missing
          - schema_not_found
        - - materialization_wal_storage
          - storage_error
        - - materialization_other
          - materialization_error
        - - reconciliation_conflict
          - reconciliation_conflict
        - - unsupported_reconciliation
          - unsupported_reconciliation
        - - metadata_catalog_not_found
          - catalog_not_found
        - - metadata_table_uuid_mismatch
          - table_uuid_mismatch
        - - metadata_not_found
          - table_not_found
        - - invalid_reconciliation
          - internal_error
        - - reconciliation_conflict_error
          - reconciliation_conflict
        - - reconciliation_iceberg_table_not_found
          - table_not_found
        ");
    }

    #[test]
    fn index_cache_respects_capacity_and_lru_order() {
        let key = |id: u128| (CatalogId::from(Uuid::from_u128(1)), Uuid::from_u128(id));

        let mut disabled = IndexCache::new(0);
        let evicted_when_disabled = disabled.insert(key(1), "idx-1");

        let mut lru = IndexCache::new(2);
        let first_evicted = lru.insert(key(1), "idx-1");
        let second_evicted = lru.insert(key(2), "idx-2");
        let hit_one = lru.take(&key(1));
        let reinsert_one = lru.insert(key(1), "idx-1b");
        let third_evicted = lru.insert(key(3), "idx-3");
        let remaining = lru.drain();

        insta::assert_yaml_snapshot!(
            (
                evicted_when_disabled,
                first_evicted,
                second_evicted,
                hit_one,
                reinsert_one,
                third_evicted,
                remaining,
            ),
            @r"
        - idx-1
        - ~
        - ~
        - idx-1
        - ~
        - idx-2
        - - idx-1b
          - idx-3
        "
        );
    }
}
