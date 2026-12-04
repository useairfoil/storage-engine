use std::{sync::Arc, time::Duration};

use object_store::{ObjectStore, path::Path};
use se_common::clock::SystemClock;
use se_metadata::{
    DeletionVectorMetadata, IndexDelta, IndexRebaseDelta, MaterializationResult, RebaseResult,
};
use se_metadata_client::Heartbeat;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use slatedb::{
    Db, DbTransaction, IsolationLevel,
    config::{GarbageCollectorDirectoryOptions, GarbageCollectorOptions, Settings},
};
use tracing::{Span, instrument};
use uuid::Uuid;

use crate::{Error, Result};

const EPOCH: &[u8] = b"epoch";
const APPLIED: &[u8] = b"applied";
const REBASE_SEQ: &[u8] = b"rebase_seq";
const IDENTIFIERS: &[u8] = b"identifiers";

pub struct TableIndex {
    db: Db,
    epoch: u64,
}

pub(crate) struct IndexReader {
    tx: DbTransaction,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct RowLocation {
    pub(crate) file: String,
    pub(crate) row: u64,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct VectorState {
    pub(crate) metadata: DeletionVectorMetadata,
    pub(crate) bitmap: Vec<u8>,
}

#[derive(PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct PreparedDelta {
    pub(crate) result: MaterializationResult,
    pub(crate) identifiers: Vec<(i32, String)>,
    pub(crate) rows: Vec<(Vec<u8>, RowLocation)>,
    pub(crate) vectors: Vec<VectorState>,
}

#[derive(PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct PreparedRebaseDelta {
    pub(crate) result: RebaseResult,
    pub(crate) applied_through: u64,
    pub(crate) expected_rebase_seq: u64,
    pub(crate) rows: Vec<(Vec<u8>, RowLocation)>,
    pub(crate) removed_vectors: Vec<String>,
    pub(crate) vectors: Vec<VectorState>,
}

impl TableIndex {
    /// Opens a table's index, fencing previous writers and rejecting older task epochs.
    #[instrument(name = "TableIndex::open", skip_all, fields(path))]
    pub async fn open(
        path: impl Into<Path>,
        store: Arc<dyn ObjectStore>,
        epoch: u64,
        clock: Arc<dyn SystemClock>,
    ) -> Result<Self> {
        let path = path.into();
        Span::current().record("path", tracing::field::display(&path));

        let db = Db::builder(path, store)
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
            .with_system_clock(clock)
            .build()
            .await?;

        let index = Self { db, epoch };
        if let Err(error) = index.acquire().await {
            index.close().await?;
            return Err(error);
        }

        Ok(index)
    }

    /// Returns the exclusive WAL cursor durably reflected in the committed index.
    pub async fn applied_through(&self) -> Result<u64> {
        Ok(self.read(APPLIED).await?.unwrap_or(0))
    }

    /// Returns the highest external rewrite rebase sequence durably applied to the index.
    pub async fn rebase_seq(&self) -> Result<u64> {
        Ok(self.read(REBASE_SEQ).await?.unwrap_or(0))
    }

    /// Applies metadata-authorized WAL and rebase deltas in causal order before further work.
    pub async fn catch_up(
        &self,
        deltas: &[IndexDelta],
        rebase_deltas: &[IndexRebaseDelta],
        heartbeat: &Heartbeat,
    ) -> Result<()> {
        let mut wal_idx = 0;
        let mut rebase_idx = 0;

        while wal_idx < deltas.len() || rebase_idx < rebase_deltas.len() {
            let current_wal = self.applied_through().await?;

            while rebase_idx < rebase_deltas.len()
                && rebase_deltas[rebase_idx].applied_through <= current_wal
            {
                self.apply_rebase(&rebase_deltas[rebase_idx]).await?;
                heartbeat.beat().await?;
                rebase_idx += 1;
            }

            if wal_idx < deltas.len() {
                self.apply(&deltas[wal_idx]).await?;
                heartbeat.beat().await?;
                wal_idx += 1;
            } else if rebase_idx < rebase_deltas.len() {
                return Err(Error::InvalidIndexState);
            }
        }

        Ok(())
    }

    /// Atomically applies an accepted delta and advances the durable index cursor.
    pub async fn apply(&self, accepted: &IndexDelta) -> Result<()> {
        let tx = self.transaction().await?;
        let applied: u64 = read_tx(&tx, APPLIED).await?.unwrap_or(0);
        if applied >= accepted.range.end {
            return Ok(());
        }

        let delta: PreparedDelta = read_tx(&tx, &delta_key(accepted.id))
            .await?
            .ok_or(Error::InvalidIndexState)?;
        if delta.result.index_delta != Some(accepted.id)
            || delta.result.range != accepted.range
            || applied != accepted.range.start
        {
            return Err(Error::InvalidIndexState);
        }

        write_rows_and_vectors(&tx, &delta.rows, &delta.vectors)?;
        tx.put(IDENTIFIERS, serde_json::to_vec(&delta.identifiers)?)?;
        tx.put(APPLIED, serde_json::to_vec(&accepted.range.end)?)?;
        commit(tx).await
    }

    /// Atomically applies an accepted external rewrite rebase delta and advances the rebase sequence.
    pub async fn apply_rebase(&self, accepted: &IndexRebaseDelta) -> Result<()> {
        let tx = self.transaction().await?;
        let current_seq: u64 = read_tx(&tx, REBASE_SEQ).await?.unwrap_or(0);
        if current_seq >= accepted.seq {
            return Ok(());
        }

        let applied: u64 = read_tx(&tx, APPLIED).await?.unwrap_or(0);
        let delta: PreparedRebaseDelta = read_tx(&tx, &rebase_key(accepted.id))
            .await?
            .ok_or(Error::InvalidIndexState)?;
        if delta.result.index_delta != accepted.id
            || delta.applied_through != accepted.applied_through
            || applied != accepted.applied_through
            || delta.expected_rebase_seq != current_seq
            || current_seq.checked_add(1) != Some(accepted.seq)
        {
            return Err(Error::InvalidIndexState);
        }

        for target in &delta.removed_vectors {
            tx.delete(vector_key(target))?;
        }
        write_rows_and_vectors(&tx, &delta.rows, &delta.vectors)?;
        tx.put(REBASE_SEQ, serde_json::to_vec(&accepted.seq)?)?;
        commit(tx).await
    }

    /// Closes the table writer without discarding prepared or accepted state.
    pub async fn close(&self) -> Result<()> {
        self.db.close().await?;
        Ok(())
    }

    pub(crate) async fn reader(&self) -> Result<IndexReader> {
        Ok(IndexReader {
            tx: self.transaction().await?,
        })
    }

    pub(crate) async fn check_identifiers(&self, identifiers: &[(i32, String)]) -> Result<()> {
        let current: Option<Vec<(i32, String)>> = self.read(IDENTIFIERS).await?;

        if current.is_some_and(|current| current != identifiers) {
            return Err(Error::IdentifierSchemaChanged);
        }

        Ok(())
    }

    pub(crate) async fn location(&self, key: &[u8]) -> Result<Option<RowLocation>> {
        self.read(&row_key(key)).await
    }

    pub(crate) async fn vector(&self, target: &str) -> Result<Option<VectorState>> {
        self.read(&vector_key(target)).await
    }

    pub(crate) async fn prepared(&self, id: Uuid) -> Result<Option<MaterializationResult>> {
        let delta: Option<PreparedDelta> = self.read(&delta_key(id)).await?;
        if delta.is_some() {
            self.db.flush().await?;
        }

        Ok(delta.map(|delta| delta.result))
    }

    pub(crate) async fn prepare(&self, delta: PreparedDelta) -> Result<MaterializationResult> {
        let id = delta.result.index_delta.ok_or(Error::InvalidIndexState)?;
        let tx = self.transaction().await?;
        let applied: u64 = read_tx(&tx, APPLIED).await?.unwrap_or(0);
        if applied != delta.result.range.start {
            return Err(Error::InvalidIndexState);
        }

        if let Some(previous) = read_tx::<PreparedDelta>(&tx, &delta_key(id)).await? {
            if previous != delta {
                return Err(Error::InvalidIndexState);
            }
            self.db.flush().await?;
            return Ok(previous.result);
        }

        tx.put(delta_key(id), serde_json::to_vec(&delta)?)?;
        commit(tx).await?;
        // TODO: Reclaim rejected deltas and orphan files once metadata proves they cannot commit.
        Ok(delta.result)
    }

    pub(crate) async fn prepared_rebase(&self, id: Uuid) -> Result<Option<RebaseResult>> {
        let delta: Option<PreparedRebaseDelta> = self.read(&rebase_key(id)).await?;
        if delta.is_some() {
            self.db.flush().await?;
        }

        Ok(delta.map(|delta| delta.result))
    }

    pub(crate) async fn prepare_rebase(&self, delta: PreparedRebaseDelta) -> Result<RebaseResult> {
        let id = delta.result.index_delta;
        let tx = self.transaction().await?;
        let applied: u64 = read_tx(&tx, APPLIED).await?.unwrap_or(0);
        let current_seq: u64 = read_tx(&tx, REBASE_SEQ).await?.unwrap_or(0);
        if applied != delta.applied_through || current_seq != delta.expected_rebase_seq {
            return Err(Error::InvalidIndexState);
        }

        if let Some(previous) = read_tx::<PreparedRebaseDelta>(&tx, &rebase_key(id)).await? {
            if previous != delta {
                return Err(Error::InvalidIndexState);
            }
            self.db.flush().await?;
            return Ok(previous.result);
        }

        tx.put(rebase_key(id), serde_json::to_vec(&delta)?)?;
        commit(tx).await?;
        Ok(delta.result)
    }

    async fn acquire(&self) -> Result<()> {
        let tx = self.db.begin(IsolationLevel::SerializableSnapshot).await?;
        let previous: u64 = read_tx(&tx, EPOCH).await?.unwrap_or(0);
        if self.epoch < previous {
            return Err(Error::IndexFenced);
        }

        tx.put(EPOCH, serde_json::to_vec(&self.epoch)?)?;
        commit(tx).await
    }

    async fn transaction(&self) -> Result<DbTransaction> {
        let tx = self.db.begin(IsolationLevel::SerializableSnapshot).await?;
        if read_tx::<u64>(&tx, EPOCH).await? != Some(self.epoch) {
            return Err(Error::IndexFenced);
        }

        Ok(tx)
    }

    async fn read<T: DeserializeOwned>(&self, key: &[u8]) -> Result<Option<T>> {
        let tx = self.transaction().await?;
        read_tx(&tx, key).await
    }
}

impl IndexReader {
    pub(crate) async fn location(&self, key: &[u8]) -> Result<Option<RowLocation>> {
        read_tx(&self.tx, &row_key(key)).await
    }

    pub(crate) async fn vector(&self, target: &str) -> Result<Option<VectorState>> {
        read_tx(&self.tx, &vector_key(target)).await
    }
}

fn write_rows_and_vectors(
    tx: &DbTransaction,
    rows: &[(Vec<u8>, RowLocation)],
    vectors: &[VectorState],
) -> Result<()> {
    for (key, location) in rows {
        tx.put(row_key(key), serde_json::to_vec(location)?)?;
    }

    for vector in vectors {
        tx.put(
            vector_key(&vector.metadata.target_file),
            serde_json::to_vec(vector)?,
        )?;
    }

    Ok(())
}

fn row_key(key: &[u8]) -> Vec<u8> {
    [b"row/", key].concat()
}

fn delta_key(id: Uuid) -> Vec<u8> {
    [b"delta/".as_slice(), id.as_bytes()].concat()
}

fn rebase_key(id: Uuid) -> Vec<u8> {
    [b"rebase/".as_slice(), id.as_bytes()].concat()
}

fn vector_key(target: &str) -> Vec<u8> {
    [b"vector/".as_slice(), target.as_bytes()].concat()
}

async fn read_tx<T: DeserializeOwned>(tx: &DbTransaction, key: &[u8]) -> Result<Option<T>> {
    tx.get(key)
        .await?
        .map(|value| serde_json::from_slice(&value).map_err(Error::from))
        .transpose()
}

async fn commit(tx: DbTransaction) -> Result<()> {
    if let Some(handle) = tx.commit().await? {
        handle.await_durable().await?;
    }
    Ok(())
}
