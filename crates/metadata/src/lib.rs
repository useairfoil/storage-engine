//! The metadata database at the heart of the Storage Engine.

mod catalog;
mod encoding;
mod files;
pub mod http;
mod index;
pub mod polling;
mod state;
mod status;
mod table;
mod tasks;
mod wal;
pub mod wire;

use std::{
    sync::{Arc, Mutex, Weak},
    time::Duration,
};

pub use catalog::{
    CatalogConfig, CatalogConfigUpdate, CatalogId, CatalogSlot, CatalogSlotCache,
    DEFAULT_CATALOG_CACHE_TTL, RestCatalogConfig, RestCatalogUpdate,
};
use chrono::{DateTime, Utc};
#[cfg(feature = "test-util")]
pub use encoding::testing;
use encoding::{FormatVersionKey, FormatVersionValue, KvRead, put_encoded};
pub use files::{
    DataFileMetadata, DeletionVectorMetadata, DeletionVectorReplacement, ExternalDataFile,
    VersionedDataFile, VersionedDeletionVector,
};
pub use index::{AcceptedIndexDelta, IndexDelta, IndexRebaseDelta};
use object_store::{ObjectStore, path::Path};
pub use polling::{STICKY_HANDOFF_GRACE, TaskPolling};
use se_common::{clock::SystemClock, rand::SeRand};
use se_secret_store::SecretStore;
use slatedb::{
    Db, DbTransaction, ErrorKind, IsolationLevel,
    config::{GarbageCollectorDirectoryOptions, GarbageCollectorOptions, Settings},
};
pub use state::{
    CHECKPOINT_INTERVAL_PROPERTY, IngestionState, LifecycleState, ReconciliationState,
    ScheduledTask, SuspendedWork, TableState,
};
pub use status::{
    TableHealth, TableIcebergStatus, TableIngestionStatus, TableLifecycle, TableMaintenanceStatus,
    TableStatus, TableTaskFailure, TableTaskState, TableTaskStatus, TableWalGcStatus,
    TableWalStatus,
};
pub use table::{TableDebugState, TablePatch};
pub use tasks::{
    ClaimedTask, MaterializationResult, PendingRebase, PreparedCommit, RECONCILIATION_ID_PROPERTY,
    REVISION_PROPERTY, RebaseRequest, RebaseResult, ReconciliationInput, ReconciliationOutcome,
    ReconciliationPlan, Task, TaskAssignment, TaskClaim, TaskCompletion, TaskFailureCode,
    TaskToken, WorkNotification,
};
use tracing::instrument;
use uuid::Uuid;
pub use wal::{
    BatchDescriptor, BatchMetadata, MAX_MATERIALIZATION_BATCHES, MAX_MATERIALIZATION_BYTES,
    WalDeletion, WalRange,
};

pub const FORMAT_VERSION: u32 = 2;

#[derive(Clone)]
pub struct Metadata {
    db: Db,
    secret_store: Arc<dyn SecretStore>,
    rng: Arc<SeRand>,
    clock: Arc<dyn SystemClock>,
    catalogs: Arc<catalog::CatalogSlotCache>,
    work_listeners: Arc<Mutex<Vec<Weak<WorkListener>>>>,
}

pub(crate) enum TxOutcome<T> {
    Commit {
        tx: DbTransaction,
        value: T,
        scheduled: [Option<DateTime<Utc>>; 4],
        now: DateTime<Utc>,
        sticky_worker: Option<Uuid>,
    },
    Abort(T),
    CommitAndRetry {
        tx: DbTransaction,
        scheduled: [Option<DateTime<Utc>>; 4],
        now: DateTime<Utc>,
    },
}

type WorkListener = dyn Fn(WorkNotification) + Send + Sync;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("slatedb error: {0}")]
    SlateDb(#[from] slatedb::Error),

    #[error("catalog id must be valid UUID v7: {0:?}")]
    InvalidCatalogId(String),

    #[error("catalog already exists: {0}")]
    CatalogAlreadyExists(CatalogId),

    #[error("catalog not found: {0}")]
    CatalogNotFound(CatalogId),

    #[error("catalog property {0:?} cannot be set in properties")]
    ReservedCatalogProperty(&'static str),

    #[error("catalog probe failed: {0}")]
    CatalogProbeFailed(#[source] iceberg::Error),

    #[error("table UUID has not been resolved: {0}")]
    TableNotResolved(uuid::Uuid),

    #[error("table is being deleted: {0}")]
    TableDeleting(uuid::Uuid),

    #[error("table is halted: {0}")]
    TableHalted(uuid::Uuid),

    #[error("loaded table UUID {actual} does not match tracked table UUID {expected}")]
    TableUuidMismatch {
        expected: uuid::Uuid,
        actual: uuid::Uuid,
    },

    #[error("table identifier {actual} does not match tracked table {expected}")]
    TableIdentMismatch {
        expected: iceberg::TableIdent,
        actual: iceberg::TableIdent,
    },

    #[error(
        "invalid airfoil.checkpoint.interval-sec: {0:?}; expected whole seconds between 0 and 900 inclusive"
    )]
    InvalidCheckpointInterval(String),

    #[error("iceberg error: {0}")]
    Iceberg(#[from] iceberg::Error),

    #[error("secret store error: {0}")]
    SecretStore(#[from] se_secret_store::Error),

    #[error("catalog configuration encoding error: {0}")]
    CatalogConfigEncoding(#[from] serde_json::Error),

    #[error("WAL sequence numbers exhausted")]
    WalSequenceExhausted,

    #[error("materializer epochs exhausted")]
    WalEpochExhausted,

    #[error("table revisions exhausted")]
    TableRevisionExhausted,

    #[error("reconciliation does not support data file removals")]
    UnsupportedReconciliation,

    #[error("Iceberg table UUID or main snapshot differs from the reconciliation baseline")]
    ReconciliationConflict,

    #[error("prepared Iceberg commit does not match the reconciliation plan")]
    InvalidPreparedCommit,

    #[error("task attempt is no longer active")]
    TaskFenced,

    #[error(
        "materialization result does not match its assignment or contains invalid file metadata"
    )]
    InvalidTaskResult,

    #[error("invalid persisted task state")]
    InvalidTaskState,

    #[error("invalid metadata encoding: {0}")]
    InvalidEncoding(&'static str),

    #[error("protobuf decoding error: {0}")]
    ProtobufDecode(#[from] prost::DecodeError),

    #[error("unsupported metadata format version {found}; expected {supported}")]
    UnsupportedFormatVersion { found: u32, supported: u32 },

    #[error("metadata database is not empty and is missing a format version")]
    MissingFormatVersion,
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

impl From<wire::Error> for Error {
    fn from(error: wire::Error) -> Self {
        match error {
            wire::Error::InvalidEncoding(message) => Self::InvalidEncoding(message),
            wire::Error::ProtobufDecode(error) => Self::ProtobufDecode(error),
        }
    }
}

impl Metadata {
    /// Opens the metadata database with WAL fence cleanup after 24 hours.
    #[instrument(name = "metadata.open", skip_all)]
    pub async fn new(
        path: impl Into<Path>,
        object_store: Arc<dyn ObjectStore>,
        secret_store: Arc<dyn SecretStore>,
        rng: Arc<SeRand>,
        clock: Arc<dyn SystemClock>,
    ) -> Result<Self> {
        let db = Db::builder(path, object_store)
            .with_settings(Settings {
                garbage_collector_options: Some(GarbageCollectorOptions {
                    // Writers must not resume after being stale for 24 hours.
                    wal_fence_options: Some(GarbageCollectorDirectoryOptions {
                        min_age: Duration::from_secs(24 * 60 * 60),
                        dry_run: false,
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
                ..Default::default()
            })
            .with_seed(rng.seed())
            .with_system_clock(clock.clone())
            .build()
            .await?;

        Self::from_db(db, secret_store, rng, clock).await
    }

    /// Takes ownership of a pre-built database after verifying or initializing its format version.
    #[instrument(name = "metadata.from_db", skip_all)]
    pub async fn from_db(
        db: Db,
        secret_store: Arc<dyn SecretStore>,
        rng: Arc<SeRand>,
        clock: Arc<dyn SystemClock>,
    ) -> Result<Self> {
        if let Err(err) = ensure_format_version(&db).await {
            let _ = db.close().await;
            return Err(err);
        }

        Ok(Self {
            db,
            secret_store,
            rng,
            clock,
            catalogs: Arc::new(catalog::CatalogSlotCache::new(
                DEFAULT_CATALOG_CACHE_TTL,
            )),
            work_listeners: Arc::new(Mutex::new(Vec::new())),
        })
    }

    /// Registers a weak callback invoked whenever committed state transitions schedule work.
    pub fn subscribe_work_notifications(&self, listener: Weak<WorkListener>) {
        // PANIC: work_listeners mutex is never poisoned because callbacks only signal atomics/locks.
        let mut listeners = self.work_listeners.lock().expect("work_listeners lock");
        listeners.retain(|existing| existing.strong_count() > 0);
        listeners.push(listener);
    }

    fn notify_work_scheduled(
        &self,
        scheduled: [Option<DateTime<Utc>>; 4],
        now: DateTime<Utc>,
        sticky_worker: Option<Uuid>,
    ) {
        let mut ready_now = false;
        let mut next_future_at: Option<DateTime<Utc>> = None;

        for at in scheduled.into_iter().flatten() {
            if at <= now {
                ready_now = true;
            } else {
                next_future_at = Some(next_future_at.map_or(at, |current| current.min(at)));
            }
        }

        if !ready_now && next_future_at.is_none() {
            return;
        }

        let materialize_ready =
            scheduled[state::TaskKind::Materialize.tag() as usize].is_some_and(|at| at <= now);
        let notification = WorkNotification {
            ready_now,
            next_future_at,
            preferred_worker: materialize_ready.then_some(sticky_worker).flatten(),
        };
        let active: Vec<Arc<WorkListener>> = {
            // PANIC: work_listeners mutex is only held briefly to snapshot live Weak pointers.
            let mut listeners = self.work_listeners.lock().expect("work_listeners lock");
            let mut upgraded = Vec::with_capacity(listeners.len());
            listeners.retain(|weak| match weak.upgrade() {
                Some(listener) => {
                    upgraded.push(listener);
                    true
                }
                None => false,
            });
            upgraded
        };

        for listener in active {
            listener(notification);
        }
    }

    /// Returns the store used for secrets such as catalog configuration.
    pub fn secret_store(&self) -> &dyn SecretStore {
        self.secret_store.as_ref()
    }

    /// Closes the database, including all clones, using SlateDB's default close options.
    #[instrument(name = "metadata.close", skip_all)]
    pub async fn close(&self) -> Result<()> {
        self.db.close().await?;

        Ok(())
    }

    /// Runs a serializable transaction closure until it commits without conflict or aborts.
    pub(crate) async fn transact<T, F, Fut>(&self, mut f: F) -> Result<T>
    where
        F: FnMut(DbTransaction) -> Fut,
        Fut: std::future::Future<Output = Result<TxOutcome<T>>>,
    {
        loop {
            let tx = self.db.begin(IsolationLevel::SerializableSnapshot).await?;
            match f(tx).await? {
                TxOutcome::Abort(value) => return Ok(value),
                TxOutcome::Commit {
                    tx,
                    value,
                    scheduled,
                    now,
                    sticky_worker,
                } => {
                    if commit_tx(tx).await? {
                        self.notify_work_scheduled(scheduled, now, sticky_worker);
                        return Ok(value);
                    }
                }
                TxOutcome::CommitAndRetry { tx, scheduled, now } => {
                    if commit_tx(tx).await? {
                        self.notify_work_scheduled(scheduled, now, None);
                    }
                }
            }
        }
    }
}

impl<T> TxOutcome<T> {
    /// Commits the transaction without scheduling any ready-work notifications.
    pub(crate) fn commit(tx: DbTransaction, value: T) -> Self {
        Self::Commit {
            tx,
            value,
            scheduled: [None; 4],
            now: DateTime::UNIX_EPOCH,
            sticky_worker: None,
        }
    }

    /// Commits the transaction and notifies listeners of newly scheduled work.
    pub(crate) fn scheduled(
        tx: DbTransaction,
        value: T,
        scheduled: [Option<DateTime<Utc>>; 4],
        now: DateTime<Utc>,
    ) -> Self {
        Self::Commit {
            tx,
            value,
            scheduled,
            now,
            sticky_worker: None,
        }
    }

    /// Commits the transaction and notifies listeners with a preferred sticky worker.
    pub(crate) fn scheduled_sticky(
        tx: DbTransaction,
        value: T,
        scheduled: [Option<DateTime<Utc>>; 4],
        now: DateTime<Utc>,
        sticky_worker: Option<Uuid>,
    ) -> Self {
        Self::Commit {
            tx,
            value,
            scheduled,
            now,
            sticky_worker,
        }
    }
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

async fn ensure_format_version(db: &Db) -> Result<()> {
    let tx = db.begin(IsolationLevel::SerializableSnapshot).await?;
    let key = FormatVersionKey::encode();

    if let Some(stored) = tx.get_decoded::<FormatVersionValue>(&key).await? {
        if stored.version != FORMAT_VERSION {
            return Err(Error::UnsupportedFormatVersion {
                found: stored.version,
                supported: FORMAT_VERSION,
            });
        }
        return Ok(());
    }

    if tx.scan(..).await?.next().await?.is_some() {
        return Err(Error::MissingFormatVersion);
    }

    put_encoded(
        &tx,
        key,
        &FormatVersionValue {
            version: FORMAT_VERSION,
        },
    )?;
    tx.commit().await?;

    Ok(())
}
