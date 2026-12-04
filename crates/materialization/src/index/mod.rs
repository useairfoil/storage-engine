//! Persistent primary-key index for upsert tables backed by SlateDB.
//!
//! - Ordered binary keys with single-byte append-only record type discriminants.
//! - Protobuf (`prost`) binary values with dedicated persistence schemas.
//! - Format version record (`0x00`) verified or initialized on open.

mod keys;
mod pb;
#[cfg(feature = "test-util")]
pub mod testing;
mod values;

use std::{sync::Arc, time::Duration};

use object_store::{ObjectStore, path::Path};
use se_common::clock::SystemClock;
use se_metadata::{
    DeletionVectorMetadata, IndexDelta, IndexRebaseDelta, MaterializationResult, RebaseResult,
};
use se_metadata_client::Heartbeat;
#[cfg(feature = "test-util")]
use serde::Serialize;
use slatedb::{
    Db, DbTransaction, IsolationLevel,
    config::{GarbageCollectorDirectoryOptions, GarbageCollectorOptions, Settings},
};
use tracing::{Span, instrument};
use uuid::Uuid;

use self::{
    keys::{
        epoch_key, format_version_key, prepared_delta_key, prepared_rebase_delta_key, row_key,
        state_key, vector_key,
    },
    values::{EpochValue, FormatVersionValue, IndexStateValue, Value, decode, encode},
};
use crate::{Error, INDEX_FORMAT_VERSION, Result};

pub struct TableIndex {
    db: Db,
    epoch: u64,
}

pub(crate) struct IndexReader {
    tx: DbTransaction,
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "test-util", derive(Serialize))]
pub(crate) struct RowLocation {
    pub(crate) file: String,
    pub(crate) row: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "test-util", derive(Serialize))]
pub(crate) struct VectorState {
    pub(crate) metadata: DeletionVectorMetadata,
    pub(crate) bitmap: Vec<u8>,
}

#[derive(Debug, PartialEq, Eq)]
#[cfg_attr(feature = "test-util", derive(Serialize))]
pub(crate) struct PreparedDelta {
    pub(crate) result: MaterializationResult,
    pub(crate) identifiers: Vec<(i32, String)>,
    pub(crate) rows: Vec<(Vec<u8>, RowLocation)>,
    pub(crate) vectors: Vec<VectorState>,
}

#[derive(Debug, PartialEq, Eq)]
#[cfg_attr(feature = "test-util", derive(Serialize))]
pub(crate) struct PreparedRebaseDelta {
    pub(crate) result: RebaseResult,
    pub(crate) applied_through: u64,
    pub(crate) expected_rebase_seq: u64,
    pub(crate) rows: Vec<(Vec<u8>, RowLocation)>,
    pub(crate) removed_vectors: Vec<String>,
    pub(crate) vectors: Vec<VectorState>,
}

impl TableIndex {
    /// Opens a table's index, verifying its format version and fencing older task epochs.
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

        Self::from_db(db, epoch).await
    }

    /// Takes ownership of a pre-built database after verifying format version and writer epoch.
    #[instrument(name = "TableIndex::from_db", skip_all)]
    pub async fn from_db(db: Db, epoch: u64) -> Result<Self> {
        let index = Self { db, epoch };
        if let Err(error) = index.initialize_and_acquire().await {
            let _ = index.close().await;
            return Err(error);
        }

        Ok(index)
    }

    /// Returns the exclusive WAL cursor durably reflected in the committed index.
    pub async fn applied_through(&self) -> Result<u64> {
        Ok(self.state().await?.applied_through)
    }

    /// Returns the highest external rewrite rebase sequence durably applied to the index.
    pub async fn rebase_seq(&self) -> Result<u64> {
        Ok(self.state().await?.rebase_seq)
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
        let mut state = read_state(&tx).await?;
        if state.applied_through >= accepted.range.end {
            return Ok(());
        }

        let delta: PreparedDelta = read_tx(&tx, &prepared_delta_key(accepted.id))
            .await?
            .ok_or(Error::InvalidIndexState)?;
        if delta.result.index_delta != Some(accepted.id)
            || delta.result.range != accepted.range
            || state.applied_through != accepted.range.start
        {
            return Err(Error::InvalidIndexState);
        }

        write_rows_and_vectors(&tx, &delta.rows, &delta.vectors)?;
        state.identifiers = Some(delta.identifiers);
        state.applied_through = accepted.range.end;
        tx.put(state_key(), encode(&state)?)?;
        commit(tx).await
    }

    /// Atomically applies an accepted external rewrite rebase delta and advances the rebase sequence.
    pub async fn apply_rebase(&self, accepted: &IndexRebaseDelta) -> Result<()> {
        let tx = self.transaction().await?;
        let mut state = read_state(&tx).await?;
        if state.rebase_seq >= accepted.seq {
            return Ok(());
        }

        let delta: PreparedRebaseDelta = read_tx(&tx, &prepared_rebase_delta_key(accepted.id))
            .await?
            .ok_or(Error::InvalidIndexState)?;
        if delta.result.index_delta != accepted.id
            || delta.applied_through != accepted.applied_through
            || state.applied_through != accepted.applied_through
            || delta.expected_rebase_seq != state.rebase_seq
            || state.rebase_seq.checked_add(1) != Some(accepted.seq)
        {
            return Err(Error::InvalidIndexState);
        }

        for target in &delta.removed_vectors {
            tx.delete(vector_key(target))?;
        }
        write_rows_and_vectors(&tx, &delta.rows, &delta.vectors)?;
        state.rebase_seq = accepted.seq;
        tx.put(state_key(), encode(&state)?)?;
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
        let state = self.state().await?;

        if state
            .identifiers
            .is_some_and(|current| current != identifiers)
        {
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
        let delta: Option<PreparedDelta> = self.read(&prepared_delta_key(id)).await?;
        if delta.is_some() {
            self.db.flush().await?;
        }

        Ok(delta.map(|delta| delta.result))
    }

    pub(crate) async fn prepare(&self, delta: PreparedDelta) -> Result<MaterializationResult> {
        let id = delta.result.index_delta.ok_or(Error::InvalidIndexState)?;
        let tx = self.transaction().await?;
        let state = read_state(&tx).await?;
        if state.applied_through != delta.result.range.start {
            return Err(Error::InvalidIndexState);
        }

        let key = prepared_delta_key(id);
        if let Some(previous) = read_tx::<PreparedDelta>(&tx, &key).await? {
            if previous != delta {
                return Err(Error::InvalidIndexState);
            }
            self.db.flush().await?;
            return Ok(previous.result);
        }

        tx.put(key, encode(&delta)?)?;
        commit(tx).await?;
        // TODO: Reclaim rejected deltas and orphan files once metadata proves they cannot commit.
        Ok(delta.result)
    }

    pub(crate) async fn prepared_rebase(&self, id: Uuid) -> Result<Option<RebaseResult>> {
        let delta: Option<PreparedRebaseDelta> =
            self.read(&prepared_rebase_delta_key(id)).await?;
        if delta.is_some() {
            self.db.flush().await?;
        }

        Ok(delta.map(|delta| delta.result))
    }

    pub(crate) async fn prepare_rebase(&self, delta: PreparedRebaseDelta) -> Result<RebaseResult> {
        let id = delta.result.index_delta;
        let tx = self.transaction().await?;
        let state = read_state(&tx).await?;
        if state.applied_through != delta.applied_through
            || state.rebase_seq != delta.expected_rebase_seq
        {
            return Err(Error::InvalidIndexState);
        }

        let key = prepared_rebase_delta_key(id);
        if let Some(previous) = read_tx::<PreparedRebaseDelta>(&tx, &key).await? {
            if previous != delta {
                return Err(Error::InvalidIndexState);
            }
            self.db.flush().await?;
            return Ok(previous.result);
        }

        tx.put(key, encode(&delta)?)?;
        commit(tx).await?;
        Ok(delta.result)
    }

    async fn initialize_and_acquire(&self) -> Result<()> {
        let tx = self.db.begin(IsolationLevel::SerializableSnapshot).await?;
        let version_key = format_version_key();

        if let Some(bytes) = tx.get(&version_key).await? {
            let stored: FormatVersionValue = decode(&bytes)?;
            if stored.version != INDEX_FORMAT_VERSION {
                return Err(Error::UnsupportedFormatVersion {
                    found: stored.version,
                    supported: INDEX_FORMAT_VERSION,
                });
            }
        } else {
            if tx.scan(..).await?.next().await?.is_some() {
                return Err(Error::MissingFormatVersion);
            }

            tx.put(
                version_key,
                encode(&FormatVersionValue {
                    version: INDEX_FORMAT_VERSION,
                })?,
            )?;
        }

        let key = epoch_key();
        let previous = read_tx::<EpochValue>(&tx, &key)
            .await?
            .map_or(0, |value| value.epoch);
        if self.epoch < previous {
            return Err(Error::IndexFenced);
        }

        tx.put(key, encode(&EpochValue { epoch: self.epoch })?)?;
        commit(tx).await
    }

    async fn transaction(&self) -> Result<DbTransaction> {
        let tx = self.db.begin(IsolationLevel::SerializableSnapshot).await?;
        if read_tx::<EpochValue>(&tx, &epoch_key()).await? != Some(EpochValue { epoch: self.epoch })
        {
            return Err(Error::IndexFenced);
        }

        Ok(tx)
    }

    async fn state(&self) -> Result<IndexStateValue> {
        let tx = self.transaction().await?;
        read_state(&tx).await
    }

    async fn read<T: Value>(&self, key: &[u8]) -> Result<Option<T>> {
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
        tx.put(row_key(key), encode(location)?)?;
    }

    for vector in vectors {
        tx.put(vector_key(&vector.metadata.target_file), encode(vector)?)?;
    }

    Ok(())
}

async fn read_state(tx: &DbTransaction) -> Result<IndexStateValue> {
    Ok(read_tx(tx, &state_key()).await?.unwrap_or_default())
}

async fn read_tx<T: Value>(tx: &DbTransaction, key: &[u8]) -> Result<Option<T>> {
    tx.get(key).await?.map(|value| decode(&value)).transpose()
}

async fn commit(tx: DbTransaction) -> Result<()> {
    if let Some(handle) = tx.commit().await? {
        handle.await_durable().await?;
    }
    Ok(())
}
