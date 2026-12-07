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

use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    sync::{Arc, RwLock},
    time::Duration,
};

use futures::{StreamExt, TryStreamExt, stream};
use object_store::{ObjectStore, path::Path};
use se_common::{clock::SystemClock, rand::SeRand};
use se_metadata::{
    AcceptedIndexDelta, DeletionVectorMetadata, IndexDelta, IndexRebaseDelta,
    MaterializationResult, RebaseResult,
};
use se_metadata_client::Heartbeat;
#[cfg(feature = "test-util")]
use serde::Serialize;
use slatedb::{
    Db, DbSnapshot, DbTransaction, IsolationLevel,
    config::{GarbageCollectorDirectoryOptions, GarbageCollectorOptions, Settings},
};
use tokio_util::sync::CancellationToken;
use tracing::{Span, instrument};
use uuid::Uuid;

use self::{
    keys::{
        epoch_key, file_entry_key, file_id_key, file_release_key, file_release_range,
        format_version_key, next_file_id_key, parse_file_release_key, parse_prepared_delta_key,
        parse_prepared_rebase_delta_key, prepared_delta_chunk_key, prepared_delta_key,
        prepared_delta_range, prepared_rebase_delta_key, prepared_rebase_delta_range, row_key,
        state_key, vector_key,
    },
    values::{
        EpochValue, FileIdValue, FormatVersionValue, IndexStateValue, NextFileIdValue, ProtoValue,
        decode, encode,
    },
};
use crate::{Error, INDEX_FORMAT_VERSION, Result};

const LOOKUP_CONCURRENCY: usize = 64;
const LOOKUP_HEARTBEAT_INTERVAL: usize = 256;
const DELTA_CHUNK_MAX_ROWS: usize = 4_096;
const DELTA_CHUNK_MAX_BYTES: usize = 512 * 1024;
const FILE_GC_BATCH_LIMIT: usize = 256;

pub struct TableIndex {
    db: Db,
    epoch: u64,
    files: Arc<FileCache>,
}

pub(crate) struct IndexReader {
    snapshot: Arc<DbSnapshot>,
    files: Arc<FileCache>,
}

pub(crate) struct DeltaStager<'a> {
    index: &'a TableIndex,
    attempt_id: Uuid,
    chunk_count: u32,
    buffered_bytes: usize,
    pending_rows: Vec<(Vec<u8>, String, u64)>,
    pending_vectors: Vec<VectorState>,
    staged_file_ids: HashMap<String, u64>,
    added_rows_by_path: BTreeMap<String, u64>,
    removed_rows_by_file_id: BTreeMap<u64, u64>,
    pinned_file_ids: BTreeSet<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RowLocation {
    pub(crate) file: String,
    pub(crate) file_id: u64,
    pub(crate) row: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "test-util", derive(Serialize))]
pub(crate) struct StoredRowLocation {
    pub(crate) file_id: u64,
    pub(crate) row: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "test-util", derive(Serialize))]
pub(crate) struct FileEntry {
    pub(crate) path: String,
    pub(crate) live_rows: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "test-util", derive(Serialize))]
pub(crate) struct FileRowDelta {
    pub(crate) file_id: u64,
    pub(crate) delta: i64,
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
    pub(crate) file_deltas: Vec<FileRowDelta>,
    pub(crate) pinned_file_ids: Vec<u64>,
}

#[derive(Debug, PartialEq, Eq)]
#[cfg_attr(feature = "test-util", derive(Serialize))]
pub(crate) struct PreparedRebaseDelta {
    pub(crate) result: RebaseResult,
    pub(crate) applied_through: u64,
    pub(crate) expected_rebase_seq: u64,
    pub(crate) removed_vectors: Vec<String>,
    pub(crate) chunk_count: u32,
    pub(crate) file_deltas: Vec<FileRowDelta>,
    pub(crate) pinned_file_ids: Vec<u64>,
    pub(crate) removed_file_ids: Vec<u64>,
}

#[derive(Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "test-util", derive(Serialize))]
pub(crate) struct PreparedDeltaChunk {
    pub(crate) rows: Vec<(Vec<u8>, StoredRowLocation)>,
    pub(crate) vectors: Vec<VectorState>,
}

#[derive(Default)]
struct FileCache {
    id_to_path: RwLock<HashMap<u64, Arc<str>>>,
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
        let index = Self {
            db,
            epoch,
            files: Arc::new(FileCache::default()),
        };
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

    /// Atomically applies an accepted delta, updates live-row counts, and sweeps dead file entries.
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
        apply_file_deltas(&tx, &delta.file_deltas).await?;
        tx.delete(header_key)?;
        state.identifiers = Some(delta.identifiers);
        state.applied_through = accepted.range.end;
        tx.put(state_key(), encode(&state))?;

        let reclaimed = sweep_released_files(&tx, &state).await?;
        commit(&self.db, tx).await?;
        self.files.evict(&reclaimed);
        Ok(())
    }

    /// Atomically applies an accepted external rewrite rebase delta and verifies removed files emptied.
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
        apply_file_deltas(&tx, &delta.file_deltas).await?;
        verify_removed_files_empty(&tx, &delta.removed_file_ids).await?;
        tx.delete(header_key)?;
        state.rebase_seq = accepted.seq;
        tx.put(state_key(), encode(&state))?;

        let reclaimed = sweep_released_files(&tx, &state).await?;
        commit(&self.db, tx).await?;
        self.files.evict(&reclaimed);
        Ok(())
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

    /// Returns all active file-dictionary entries mapped from path to live-row count.
    #[cfg(feature = "test-util")]
    pub async fn file_live_rows(&self) -> Result<BTreeMap<String, u64>> {
        let snapshot = self.db.snapshot().await?;
        let mut entries = BTreeMap::new();
        let start = bytes::Bytes::from_static(&[keys::RecordType::FileEntry as u8]);
        let end = bytes::Bytes::from_static(&[keys::RecordType::FileEntry as u8 + 1]);
        let mut iter = snapshot.scan(start..end).await?;

        while let Some(kv) = iter.next().await? {
            let entry: FileEntry = decode(&kv.value)?;
            let expected_id = u64::from_be_bytes(
                kv.key[1..9]
                    .try_into()
                    .map_err(|_| Error::InvalidIndexState)?,
            );
            let forward: Option<FileIdValue> =
                read_snapshot(&snapshot, &file_id_key(&entry.path)).await?;
            if forward.map(|value| value.file_id) != Some(expected_id) {
                return Err(Error::InvalidIndexState);
            }
            entries.insert(entry.path, entry.live_rows);
        }

        Ok(entries)
    }

    pub(crate) async fn reader(&self) -> Result<IndexReader> {
        let snapshot = self.db.snapshot().await?;
        if read_snapshot::<EpochValue>(&snapshot, &epoch_key()).await?
            != Some(EpochValue { epoch: self.epoch })
        {
            return Err(Error::IndexFenced);
        }

        Ok(IndexReader {
            snapshot,
            files: self.files.clone(),
        })
    }

    pub(crate) fn stage_delta(&self, attempt_id: Uuid) -> DeltaStager<'_> {
        DeltaStager {
            index: self,
            attempt_id,
            chunk_count: 0,
            buffered_bytes: 0,
            pending_rows: Vec::new(),
            pending_vectors: Vec::new(),
            staged_file_ids: HashMap::new(),
            added_rows_by_path: BTreeMap::new(),
            removed_rows_by_file_id: BTreeMap::new(),
            pinned_file_ids: BTreeSet::new(),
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
        heartbeat: &Heartbeat,
        ct: &CancellationToken,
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

        let mut stored_locations: Vec<Option<StoredRowLocation>> =
            Vec::with_capacity(unique_keys.len());
        let mut lookups = stream::iter(unique_keys)
            .map(|encoded_key| async move { read_snapshot(&self.snapshot, &encoded_key).await })
            .buffered(LOOKUP_CONCURRENCY);
        while let Some(stored) = ct
            .run_until_cancelled(lookups.next())
            .await
            .ok_or(Error::Cancelled)?
        {
            stored_locations.push(stored?);
            if stored_locations.len().is_multiple_of(LOOKUP_HEARTBEAT_INTERVAL) {
                heartbeat.beat(ct).await?;
            }
        }

        let mut local_paths = HashMap::<u64, Arc<str>>::new();
        let mut unique_locations = Vec::with_capacity(stored_locations.len());
        for stored in stored_locations {
            let resolved = match stored {
                None => None,
                Some(StoredRowLocation { file_id, row }) => {
                    let (path, fetched) = ct
                        .run_until_cancelled(self.resolve_file_path(file_id, &mut local_paths))
                        .await
                        .ok_or(Error::Cancelled)??;
                    if fetched {
                        heartbeat.beat(ct).await?;
                    }
                    Some(RowLocation {
                        file: path.to_string(),
                        file_id,
                        row,
                    })
                }
            };
            unique_locations.push(resolved);
        }

        Ok(key_to_unique
            .into_iter()
            .map(|unique_idx| unique_locations[unique_idx].clone())
            .collect())
    }

    /// Looks up a data file's dictionary ID and live-row entry in the reader snapshot.
    pub(crate) async fn file_entry(&self, path: &str) -> Result<Option<(u64, FileEntry)>> {
        let Some(file_id) =
            read_snapshot::<FileIdValue>(&self.snapshot, &file_id_key(path)).await?
        else {
            return Ok(None);
        };
        let entry = read_snapshot::<FileEntry>(&self.snapshot, &file_entry_key(file_id.file_id))
            .await?
            .ok_or(Error::InvalidIndexState)?;
        if entry.path != path {
            return Err(Error::InvalidIndexState);
        }

        Ok(Some((file_id.file_id, entry)))
    }

    pub(crate) async fn vector(&self, target: &str) -> Result<Option<VectorState>> {
        read_snapshot(&self.snapshot, &vector_key(target)).await
    }

    async fn resolve_file_path(
        &self,
        file_id: u64,
        local_paths: &mut HashMap<u64, Arc<str>>,
    ) -> Result<(Arc<str>, bool)> {
        if let Some(path) = local_paths.get(&file_id) {
            return Ok((path.clone(), false));
        }
        if let Some(path) = self.files.path(file_id) {
            local_paths.insert(file_id, path.clone());
            return Ok((path, false));
        }

        let entry = read_snapshot::<FileEntry>(&self.snapshot, &file_entry_key(file_id))
            .await?
            .ok_or(Error::InvalidIndexState)?;
        let path: Arc<str> = entry.path.into();
        self.files.insert(file_id, path.clone());
        local_paths.insert(file_id, path.clone());
        Ok((path, true))
    }

    async fn state(&self) -> Result<IndexStateValue> {
        Ok(read_snapshot(&self.snapshot, &state_key())
            .await?
            .unwrap_or_default())
    }
}

impl DeltaStager<'_> {
    pub(crate) async fn push_row(&mut self, key: Vec<u8>, file: String, row: u64) -> Result<()> {
        *self.added_rows_by_path.entry(file.clone()).or_insert(0) += 1;
        self.buffered_bytes = self
            .buffered_bytes
            .saturating_add(key.len())
            .saturating_add(24);
        self.pending_rows.push((key, file, row));

        if self.pending_rows.len() >= DELTA_CHUNK_MAX_ROWS
            || self.buffered_bytes >= DELTA_CHUNK_MAX_BYTES
        {
            self.flush_chunk().await?;
        }

        Ok(())
    }

    pub(crate) fn record_removed_row(&mut self, file_id: u64) {
        *self.removed_rows_by_file_id.entry(file_id).or_insert(0) += 1;
        self.pinned_file_ids.insert(file_id);
    }

    pub(crate) async fn push_vector(&mut self, vector: VectorState) -> Result<()> {
        self.buffered_bytes = self
            .buffered_bytes
            .saturating_add(vector.bitmap.len())
            .saturating_add(vector.metadata.target_file.len())
            .saturating_add(vector.metadata.puffin_path.len())
            .saturating_add(48);
        self.pending_vectors.push(vector);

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
        let file_deltas = self.build_file_deltas()?;
        let pinned_file_ids: Vec<u64> = self.pinned_file_ids.iter().copied().collect();

        let tx = self.index.transaction().await?;
        let state = read_state(&tx).await?;
        if state.applied_through != result.range.start {
            return Err(Error::InvalidIndexState);
        }

        let header = PreparedDelta {
            result,
            identifiers,
            chunk_count: self.chunk_count,
            file_deltas,
            pinned_file_ids,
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
        Ok(header.result)
    }

    pub(crate) async fn finish_rebase(
        mut self,
        result: RebaseResult,
        applied_through: u64,
        expected_rebase_seq: u64,
        removed_vectors: Vec<String>,
        removed_file_ids: Vec<u64>,
    ) -> Result<RebaseResult> {
        let id = result.index_delta;
        if id != self.attempt_id {
            return Err(Error::InvalidIndexState);
        }

        self.flush_chunk().await?;
        for &file_id in &removed_file_ids {
            self.pinned_file_ids.insert(file_id);
        }
        let file_deltas = self.build_file_deltas()?;
        let pinned_file_ids: Vec<u64> = self.pinned_file_ids.iter().copied().collect();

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
            file_deltas,
            pinned_file_ids,
            removed_file_ids,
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
        if self.pending_rows.is_empty() && self.pending_vectors.is_empty() {
            return Ok(());
        }

        let seq = self.chunk_count;
        self.chunk_count = self
            .chunk_count
            .checked_add(1)
            .ok_or(Error::InvalidIndexState)?;
        let pending_rows = std::mem::take(&mut self.pending_rows);
        let vectors = std::mem::take(&mut self.pending_vectors);
        self.buffered_bytes = 0;

        let tx = self.index.transaction().await?;
        let mut next_file_id: Option<u64> = None;
        let mut newly_allocated: Vec<(u64, Arc<str>)> = Vec::new();
        let mut rows = Vec::with_capacity(pending_rows.len());

        for (key, file, row) in pending_rows {
            let file_id = if let Some(&id) = self.staged_file_ids.get(&file) {
                id
            } else if let Some(existing) = read_tx::<FileIdValue>(&tx, &file_id_key(&file)).await? {
                self.staged_file_ids.insert(file.clone(), existing.file_id);
                newly_allocated.push((existing.file_id, file.into()));
                existing.file_id
            } else {
                let next = match next_file_id {
                    Some(next) => next,
                    None => read_tx::<NextFileIdValue>(&tx, &next_file_id_key())
                        .await?
                        .map_or(1, |value| value.next_file_id),
                };
                let id = next;
                let updated_next = next.checked_add(1).ok_or(Error::InvalidIndexState)?;
                next_file_id = Some(updated_next);

                tx.put(file_id_key(&file), encode(&FileIdValue { file_id: id }))?;
                tx.put(
                    file_entry_key(id),
                    encode(&FileEntry {
                        path: file.clone(),
                        live_rows: 0,
                    }),
                )?;
                // Mark newly allocated files as GC candidates so abandoned attempts are swept.
                tx.put(file_release_key(id), [])?;

                self.staged_file_ids.insert(file.clone(), id);
                newly_allocated.push((id, file.into()));
                id
            };

            self.pinned_file_ids.insert(file_id);
            rows.push((key, StoredRowLocation { file_id, row }));
        }

        if let Some(next_file_id) = next_file_id {
            tx.put(
                next_file_id_key(),
                encode(&NextFileIdValue { next_file_id }),
            )?;
        }

        let chunk = PreparedDeltaChunk { rows, vectors };
        tx.put(
            prepared_delta_chunk_key(self.attempt_id, seq),
            encode(&chunk),
        )?;
        // Durability is awaited once when finish_materialize / finish_rebase commits the header.
        tx.commit().await?;

        for (file_id, path) in newly_allocated {
            self.index.files.insert(file_id, path);
        }

        Ok(())
    }

    fn build_file_deltas(&self) -> Result<Vec<FileRowDelta>> {
        let mut combined = BTreeMap::<u64, i64>::new();

        for (path, &added) in &self.added_rows_by_path {
            let file_id = *self
                .staged_file_ids
                .get(path)
                .ok_or(Error::InvalidIndexState)?;
            let delta = i64::try_from(added).map_err(|_| Error::InvalidIndexState)?;
            let entry = combined.entry(file_id).or_insert(0);
            *entry = entry.checked_add(delta).ok_or(Error::InvalidIndexState)?;
        }

        for (&file_id, &removed) in &self.removed_rows_by_file_id {
            let delta = i64::try_from(removed).map_err(|_| Error::InvalidIndexState)?;
            let entry = combined.entry(file_id).or_insert(0);
            *entry = entry.checked_sub(delta).ok_or(Error::InvalidIndexState)?;
        }

        Ok(combined
            .into_iter()
            .filter(|(_, delta)| *delta != 0)
            .map(|(file_id, delta)| FileRowDelta { file_id, delta })
            .collect())
    }
}

impl FileCache {
    fn path(&self, file_id: u64) -> Option<Arc<str>> {
        // PANIC: id_to_path RwLock only guards HashMap lookups and updates.
        self.id_to_path
            .read()
            .expect("file cache lock")
            .get(&file_id)
            .cloned()
    }

    fn insert(&self, file_id: u64, path: Arc<str>) {
        // PANIC: id_to_path RwLock only guards HashMap lookups and updates.
        self.id_to_path
            .write()
            .expect("file cache lock")
            .insert(file_id, path);
    }

    fn evict(&self, file_ids: &[u64]) {
        if file_ids.is_empty() {
            return;
        }
        // PANIC: id_to_path RwLock only guards HashMap lookups and updates.
        let mut guard = self.id_to_path.write().expect("file cache lock");
        for file_id in file_ids {
            guard.remove(file_id);
        }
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

async fn apply_file_deltas(tx: &DbTransaction, deltas: &[FileRowDelta]) -> Result<()> {
    for delta in deltas {
        let key = file_entry_key(delta.file_id);
        let mut entry: FileEntry = read_tx(tx, &key).await?.ok_or(Error::InvalidIndexState)?;
        entry.live_rows = entry
            .live_rows
            .checked_add_signed(delta.delta)
            .ok_or(Error::InvalidIndexState)?;
        tx.put(key, encode(&entry))?;

        if entry.live_rows == 0 {
            tx.put(file_release_key(delta.file_id), [])?;
        }
    }

    Ok(())
}

async fn verify_removed_files_empty(tx: &DbTransaction, removed_file_ids: &[u64]) -> Result<()> {
    for &file_id in removed_file_ids {
        if let Some(entry) = read_tx::<FileEntry>(tx, &file_entry_key(file_id)).await?
            && entry.live_rows != 0
        {
            return Err(Error::InvalidIndexState);
        }
    }

    Ok(())
}

async fn sweep_released_files(tx: &DbTransaction, state: &IndexStateValue) -> Result<Vec<u64>> {
    let mut pinned = HashSet::<u64>::new();

    let mut delta_iter = tx.scan(prepared_delta_range()).await?;
    while let Some(kv) = delta_iter.next().await? {
        let attempt_id = parse_prepared_delta_key(&kv.key).ok_or(Error::InvalidIndexState)?;
        let prepared: PreparedDelta = decode(&kv.value)?;
        if prepared.result.range.start < state.applied_through {
            delete_prepared_chunks(tx, attempt_id, prepared.chunk_count)?;
            tx.delete(kv.key)?;
        } else {
            pinned.extend(prepared.pinned_file_ids);
        }
    }

    let mut rebase_iter = tx.scan(prepared_rebase_delta_range()).await?;
    while let Some(kv) = rebase_iter.next().await? {
        let attempt_id =
            parse_prepared_rebase_delta_key(&kv.key).ok_or(Error::InvalidIndexState)?;
        let prepared: PreparedRebaseDelta = decode(&kv.value)?;
        if prepared.expected_rebase_seq < state.rebase_seq {
            delete_prepared_chunks(tx, attempt_id, prepared.chunk_count)?;
            tx.delete(kv.key)?;
        } else {
            pinned.extend(prepared.pinned_file_ids);
        }
    }

    let mut candidates = Vec::new();
    let mut release_iter = tx.scan(file_release_range()).await?;
    while let Some(kv) = release_iter.next().await? {
        let file_id = parse_file_release_key(&kv.key).ok_or(Error::InvalidIndexState)?;
        if pinned.contains(&file_id) {
            continue;
        }
        candidates.push((kv.key, file_id));
        if candidates.len() >= FILE_GC_BATCH_LIMIT {
            break;
        }
    }

    let mut reclaimed = Vec::new();
    for (release_key, file_id) in candidates {
        tx.delete(release_key)?;
        let entry_key = file_entry_key(file_id);
        let Some(entry) = read_tx::<FileEntry>(tx, &entry_key).await? else {
            continue;
        };
        if entry.live_rows != 0 {
            continue;
        }

        tx.delete(entry_key)?;
        tx.delete(file_id_key(&entry.path))?;
        reclaimed.push(file_id);
    }

    Ok(reclaimed)
}

fn delete_prepared_chunks(tx: &DbTransaction, attempt_id: Uuid, chunk_count: u32) -> Result<()> {
    for seq in 0..chunk_count {
        tx.delete(prepared_delta_chunk_key(attempt_id, seq))?;
    }

    Ok(())
}

fn write_rows_and_vectors(
    tx: &DbTransaction,
    rows: &[(Vec<u8>, StoredRowLocation)],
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
