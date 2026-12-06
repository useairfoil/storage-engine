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

use futures::{StreamExt, TryStreamExt, stream};
use object_store::{ObjectStore, path::Path};
use se_common::{clock::SystemClock, rand::SeRand};
use se_metadata::{
    AcceptedIndexDelta, DeletionVectorMetadata, IndexDelta, IndexRebaseDelta,
    MaterializationResult, RebaseResult,
};
#[cfg(feature = "test-util")]
use serde::Serialize;
use slatedb::{
    Db, DbSnapshot, DbTransaction, IsolationLevel,
    config::{GarbageCollectorDirectoryOptions, GarbageCollectorOptions, Settings},
};
use tracing::{Span, instrument};
use uuid::Uuid;

use self::{
    keys::{
        epoch_key, format_version_key, prepared_delta_chunk_key, prepared_delta_key,
        prepared_rebase_delta_key, row_key, state_key, vector_key,
    },
    values::{EpochValue, FormatVersionValue, IndexStateValue, ProtoValue, decode, encode},
};
use crate::{Error, INDEX_FORMAT_VERSION, Result};

const LOOKUP_CONCURRENCY: usize = 64;
const DELTA_CHUNK_MAX_ROWS: usize = 4_096;
const DELTA_CHUNK_MAX_BYTES: usize = 512 * 1024;

pub struct TableIndex {
    db: Db,
    epoch: u64,
}

pub(crate) struct IndexReader {
    snapshot: Arc<DbSnapshot>,
}

pub(crate) struct DeltaStager<'a> {
    index: &'a TableIndex,
    attempt_id: Uuid,
    chunk_count: u32,
    buffered_bytes: usize,
    chunk: PreparedDeltaChunk,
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
    pub(crate) chunk_count: u32,
}

#[derive(Debug, PartialEq, Eq)]
#[cfg_attr(feature = "test-util", derive(Serialize))]
pub(crate) struct PreparedRebaseDelta {
    pub(crate) result: RebaseResult,
    pub(crate) applied_through: u64,
    pub(crate) expected_rebase_seq: u64,
    pub(crate) removed_vectors: Vec<String>,
    pub(crate) chunk_count: u32,
}

#[derive(Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "test-util", derive(Serialize))]
pub(crate) struct PreparedDeltaChunk {
    pub(crate) rows: Vec<(Vec<u8>, RowLocation)>,
    pub(crate) vectors: Vec<VectorState>,
}

impl TableIndex {
    /// Opens a table's index, verifying its format version and fencing older task epochs.
    #[instrument(name = "TableIndex::open", skip_all, fields(path))]
    pub async fn open(
        path: impl Into<Path>,
        store: Arc<dyn ObjectStore>,
        epoch: u64,
        rng: Arc<SeRand>,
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
            .with_seed(rng.seed())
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

    /// Returns the writer fencing epoch currently owned by this index handle.
    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    /// Advances a warm index handle to `epoch`, failing if fenced by another writer.
    #[instrument(name = "TableIndex::acquire_epoch", skip_all, fields(epoch))]
    pub async fn acquire_epoch(&mut self, epoch: u64) -> Result<()> {
        if epoch < self.epoch {
            return Err(Error::IndexFenced);
        }

        let tx = self.db.begin(IsolationLevel::SerializableSnapshot).await?;
        let key = epoch_key();
        let previous = read_tx::<EpochValue>(&tx, &key)
            .await?
            .map_or(0, |value| value.epoch);
        if epoch < previous {
            return Err(Error::IndexFenced);
        }

        if epoch > previous {
            tx.put(key, encode(&EpochValue { epoch }))?;
            commit(&self.db, tx).await?;
        }
        self.epoch = epoch;
        Ok(())
    }

    /// Returns the exclusive WAL cursor durably reflected in the committed index.
    pub async fn applied_through(&self) -> Result<u64> {
        Ok(self.state().await?.applied_through)
    }

    /// Returns the highest external rewrite rebase sequence durably applied to the index.
    pub async fn rebase_seq(&self) -> Result<u64> {
        Ok(self.state().await?.rebase_seq)
    }

    /// Applies a previously accepted WAL or rebase delta if not yet reflected in the index.
    pub async fn recover(&self, accepted: &AcceptedIndexDelta) -> Result<()> {
        match accepted {
            AcceptedIndexDelta::Materialize(delta) => self.apply(delta).await,
            AcceptedIndexDelta::Rebase(delta) => self.apply_rebase(delta).await,
        }
    }

    /// Atomically applies an accepted delta and advances the durable index cursor.
    pub async fn apply(&self, accepted: &IndexDelta) -> Result<()> {
        let tx = self.transaction().await?;
        let mut state = read_state(&tx).await?;
        if state.applied_through >= accepted.range.end {
            return Ok(());
        }

        let header_key = prepared_delta_key(accepted.id);
        let delta: PreparedDelta = read_tx(&tx, &header_key)
            .await?
            .ok_or(Error::InvalidIndexState)?;
        if delta.result.index_delta != Some(accepted.id)
            || delta.result.range != accepted.range
            || state.applied_through != accepted.range.start
        {
            return Err(Error::InvalidIndexState);
        }

        apply_chunks(&tx, accepted.id, delta.chunk_count).await?;
        tx.delete(header_key)?;
        state.identifiers = Some(delta.identifiers);
        state.applied_through = accepted.range.end;
        tx.put(state_key(), encode(&state))?;
        commit(&self.db, tx).await
    }

    /// Atomically applies an accepted external rewrite rebase delta and advances the rebase sequence.
    pub async fn apply_rebase(&self, accepted: &IndexRebaseDelta) -> Result<()> {
        let tx = self.transaction().await?;
        let mut state = read_state(&tx).await?;
        if state.rebase_seq >= accepted.seq {
            return Ok(());
        }

        let header_key = prepared_rebase_delta_key(accepted.id);
        let delta: PreparedRebaseDelta = read_tx(&tx, &header_key)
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
        apply_chunks(&tx, accepted.id, delta.chunk_count).await?;
        tx.delete(header_key)?;
        state.rebase_seq = accepted.seq;
        tx.put(state_key(), encode(&state))?;
        commit(&self.db, tx).await
    }

    /// Closes the table writer without discarding prepared or accepted state.
    pub async fn close(&self) -> Result<()> {
        self.db.close().await?;
        Ok(())
    }

    /// Fences any remote open index writer before table storage deletion.
    pub async fn fence_for_delete(
        path: impl Into<Path>,
        store: Arc<dyn ObjectStore>,
        rng: Arc<SeRand>,
        clock: Arc<dyn SystemClock>,
    ) {
        let path = path.into();
        let manifest_prefix = path.clone().join("manifest");
        if store
            .list(Some(&manifest_prefix))
            .try_next()
            .await
            .ok()
            .flatten()
            .is_none()
        {
            return;
        }

        if let Ok(db) = Db::builder(path, store)
            .with_seed(rng.seed())
            .with_system_clock(clock)
            .build()
            .await
        {
            let _ = db.close().await;
        }
    }

    pub(crate) async fn reader(&self) -> Result<IndexReader> {
        let snapshot = self.db.snapshot().await?;
        if read_snapshot::<EpochValue>(&snapshot, &epoch_key()).await?
            != Some(EpochValue { epoch: self.epoch })
        {
            return Err(Error::IndexFenced);
        }

        Ok(IndexReader { snapshot })
    }

    pub(crate) fn stage_delta(&self, attempt_id: Uuid) -> DeltaStager<'_> {
        DeltaStager {
            index: self,
            attempt_id,
            chunk_count: 0,
            buffered_bytes: 0,
            chunk: PreparedDeltaChunk::default(),
        }
    }

    pub(crate) async fn prepared(&self, id: Uuid) -> Result<Option<MaterializationResult>> {
        let delta: Option<PreparedDelta> = self.read(&prepared_delta_key(id)).await?;
        if delta.is_some() {
            self.db.flush().await?;
        }

        Ok(delta.map(|delta| delta.result))
    }

    pub(crate) async fn prepared_rebase(&self, id: Uuid) -> Result<Option<RebaseResult>> {
        let delta: Option<PreparedRebaseDelta> = self.read(&prepared_rebase_delta_key(id)).await?;
        if delta.is_some() {
            self.db.flush().await?;
        }

        Ok(delta.map(|delta| delta.result))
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
                }),
            )?;
        }

        let key = epoch_key();
        let previous = read_tx::<EpochValue>(&tx, &key)
            .await?
            .map_or(0, |value| value.epoch);
        if self.epoch < previous {
            return Err(Error::IndexFenced);
        }

        tx.put(key, encode(&EpochValue { epoch: self.epoch }))?;
        commit(&self.db, tx).await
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
        let snapshot = self.reader().await?;
        snapshot.state().await
    }

    async fn read<T: ProtoValue>(&self, key: &[u8]) -> Result<Option<T>> {
        let reader = self.reader().await?;
        read_snapshot(&reader.snapshot, key).await
    }
}

impl IndexReader {
    pub(crate) async fn applied_through(&self) -> Result<u64> {
        Ok(self.state().await?.applied_through)
    }

    pub(crate) async fn rebase_seq(&self) -> Result<u64> {
        Ok(self.state().await?.rebase_seq)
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

    /// Looks up previous row locations in sorted SST key order with bounded concurrency.
    pub(crate) async fn locations<K: AsRef<[u8]>>(
        &self,
        keys: &[K],
    ) -> Result<Vec<Option<RowLocation>>> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }

        let mut order: Vec<usize> = (0..keys.len()).collect();
        order.sort_unstable_by(|&a, &b| keys[a].as_ref().cmp(keys[b].as_ref()));

        let mut unique_keys: Vec<bytes::Bytes> = Vec::with_capacity(keys.len());
        let mut prev_slice: Option<&[u8]> = None;
        let mut key_to_unique = vec![0_usize; keys.len()];
        for &orig_idx in &order {
            let key_bytes = keys[orig_idx].as_ref();
            let unique_idx = match prev_slice {
                Some(prev) if prev == key_bytes => unique_keys.len() - 1,
                _ => {
                    prev_slice = Some(key_bytes);
                    let idx = unique_keys.len();
                    unique_keys.push(row_key(key_bytes));
                    idx
                }
            };
            key_to_unique[orig_idx] = unique_idx;
        }

        let unique_locations: Vec<Option<RowLocation>> = stream::iter(unique_keys)
            .map(|encoded_key| async move { read_snapshot(&self.snapshot, &encoded_key).await })
            .buffered(LOOKUP_CONCURRENCY)
            .try_collect()
            .await?;

        Ok(key_to_unique
            .into_iter()
            .map(|unique_idx| unique_locations[unique_idx].clone())
            .collect())
    }

    pub(crate) async fn vector(&self, target: &str) -> Result<Option<VectorState>> {
        read_snapshot(&self.snapshot, &vector_key(target)).await
    }

    async fn state(&self) -> Result<IndexStateValue> {
        Ok(read_snapshot(&self.snapshot, &state_key())
            .await?
            .unwrap_or_default())
    }
}

impl DeltaStager<'_> {
    pub(crate) async fn push_row(&mut self, key: Vec<u8>, location: RowLocation) -> Result<()> {
        self.buffered_bytes = self
            .buffered_bytes
            .saturating_add(key.len())
            .saturating_add(location.file.len())
            .saturating_add(16);
        self.chunk.rows.push((key, location));

        if self.chunk.rows.len() >= DELTA_CHUNK_MAX_ROWS
            || self.buffered_bytes >= DELTA_CHUNK_MAX_BYTES
        {
            self.flush_chunk().await?;
        }

        Ok(())
    }

    pub(crate) async fn push_vector(&mut self, vector: VectorState) -> Result<()> {
        self.buffered_bytes = self
            .buffered_bytes
            .saturating_add(vector.bitmap.len())
            .saturating_add(vector.metadata.target_file.len())
            .saturating_add(vector.metadata.puffin_path.len())
            .saturating_add(48);
        self.chunk.vectors.push(vector);

        if self.buffered_bytes >= DELTA_CHUNK_MAX_BYTES {
            self.flush_chunk().await?;
        }

        Ok(())
    }

    pub(crate) async fn finish_materialize(
        mut self,
        result: MaterializationResult,
        identifiers: Vec<(i32, String)>,
    ) -> Result<MaterializationResult> {
        let id = result.index_delta.ok_or(Error::InvalidIndexState)?;
        if id != self.attempt_id {
            return Err(Error::InvalidIndexState);
        }

        self.flush_chunk().await?;

        let tx = self.index.transaction().await?;
        let state = read_state(&tx).await?;
        if state.applied_through != result.range.start {
            return Err(Error::InvalidIndexState);
        }

        let header = PreparedDelta {
            result,
            identifiers,
            chunk_count: self.chunk_count,
        };
        let key = prepared_delta_key(id);
        if let Some(previous) = read_tx::<PreparedDelta>(&tx, &key).await? {
            if previous.result != header.result || previous.identifiers != header.identifiers {
                return Err(Error::InvalidIndexState);
            }
            self.index.db.flush().await?;
            return Ok(previous.result);
        }

        tx.put(key, encode(&header))?;
        commit(&self.index.db, tx).await?;
        // TODO: Reclaim rejected deltas and orphan files once metadata proves they cannot commit.
        Ok(header.result)
    }

    pub(crate) async fn finish_rebase(
        mut self,
        result: RebaseResult,
        applied_through: u64,
        expected_rebase_seq: u64,
        removed_vectors: Vec<String>,
    ) -> Result<RebaseResult> {
        let id = result.index_delta;
        if id != self.attempt_id {
            return Err(Error::InvalidIndexState);
        }

        self.flush_chunk().await?;

        let tx = self.index.transaction().await?;
        let state = read_state(&tx).await?;
        if state.applied_through != applied_through || state.rebase_seq != expected_rebase_seq {
            return Err(Error::InvalidIndexState);
        }

        let header = PreparedRebaseDelta {
            result,
            applied_through,
            expected_rebase_seq,
            removed_vectors,
            chunk_count: self.chunk_count,
        };
        let key = prepared_rebase_delta_key(id);
        if let Some(previous) = read_tx::<PreparedRebaseDelta>(&tx, &key).await? {
            if previous.result != header.result
                || previous.applied_through != header.applied_through
                || previous.expected_rebase_seq != header.expected_rebase_seq
                || previous.removed_vectors != header.removed_vectors
            {
                return Err(Error::InvalidIndexState);
            }
            self.index.db.flush().await?;
            return Ok(previous.result);
        }

        tx.put(key, encode(&header))?;
        commit(&self.index.db, tx).await?;
        Ok(header.result)
    }

    async fn flush_chunk(&mut self) -> Result<()> {
        if self.chunk.rows.is_empty() && self.chunk.vectors.is_empty() {
            return Ok(());
        }

        let seq = self.chunk_count;
        self.chunk_count = self
            .chunk_count
            .checked_add(1)
            .ok_or(Error::InvalidIndexState)?;
        let chunk = std::mem::take(&mut self.chunk);
        self.buffered_bytes = 0;

        let tx = self.index.transaction().await?;
        tx.put(
            prepared_delta_chunk_key(self.attempt_id, seq),
            encode(&chunk),
        )?;
        // Durability is awaited once when finish_materialize / finish_rebase commits the header.
        tx.commit().await?;
        Ok(())
    }
}

async fn apply_chunks(tx: &DbTransaction, attempt_id: Uuid, chunk_count: u32) -> Result<()> {
    for seq in 0..chunk_count {
        let key = prepared_delta_chunk_key(attempt_id, seq);
        let chunk: PreparedDeltaChunk = read_tx(tx, &key).await?.ok_or(Error::InvalidIndexState)?;
        write_rows_and_vectors(tx, &chunk.rows, &chunk.vectors)?;
        tx.delete(key)?;
    }

    Ok(())
}

fn write_rows_and_vectors(
    tx: &DbTransaction,
    rows: &[(Vec<u8>, RowLocation)],
    vectors: &[VectorState],
) -> Result<()> {
    for (key, location) in rows {
        tx.put(row_key(key), encode(location))?;
    }

    for vector in vectors {
        tx.put(vector_key(&vector.metadata.target_file), encode(vector))?;
    }

    Ok(())
}

async fn read_state(tx: &DbTransaction) -> Result<IndexStateValue> {
    Ok(read_tx(tx, &state_key()).await?.unwrap_or_default())
}

async fn read_tx<T: ProtoValue>(tx: &DbTransaction, key: &[u8]) -> Result<Option<T>> {
    tx.get(key).await?.map(|value| decode(&value)).transpose()
}

async fn read_snapshot<T: ProtoValue>(snapshot: &DbSnapshot, key: &[u8]) -> Result<Option<T>> {
    snapshot
        .get(key)
        .await?
        .map(|value| decode(&value))
        .transpose()
}

async fn commit(db: &Db, tx: DbTransaction) -> Result<()> {
    if let Some(handle) = tx.commit().await? {
        db.flush().await?;
        handle.await_durable().await?;
    }
    Ok(())
}
