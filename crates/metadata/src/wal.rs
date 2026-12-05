use bytesize::ByteSize;
use chrono::{DateTime, Utc};
use iceberg::TableIdent;
use serde::{Deserialize, Serialize};
use slatedb::{DbTransaction, IsolationLevel};
use tracing::{info, instrument};
use uuid::Uuid;

use crate::{
    CatalogId, Error, Metadata, Result, commit_tx,
    encoding::{TableKey, TableRecordType, WalStateValue, decode, encode},
    state::TableStateMachine,
};

pub const MAX_MATERIALIZATION_BATCHES: u64 = 256;
pub const MAX_MATERIALIZATION_BYTES: u64 = 256 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct WalRange {
    pub start: u64,
    /// Exclusive upper bound.
    pub end: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BatchMetadata {
    pub schema_id: i32,
    pub location: String,
    pub timestamp: DateTime<Utc>,
    #[serde(default)]
    pub wal_size_bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BatchDescriptor {
    pub sequence: u64,
    pub metadata: BatchMetadata,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WalDeletion {
    pub sequence: u64,
    pub metadata: BatchMetadata,
    pub queued_at: DateTime<Utc>,
}

pub(crate) struct RetiredWalRange {
    pub(crate) next_sequence: u64,
    pub(crate) capped: bool,
}

impl Metadata {
    /// Returns retained WAL descriptors in sequence order without claiming or acknowledging them.
    #[instrument(name = "metadata.wal_read_after", skip_all, fields(catalog.id = %catalog_id, table.uuid = %table_uuid, args.sequence = ?sequence, args.max = max))]
    pub async fn wal_read_after(
        &self,
        catalog_id: &CatalogId,
        table_uuid: Uuid,
        sequence: Option<u64>,
        max: usize,
    ) -> Result<Vec<BatchDescriptor>> {
        info!(catalog.id = %catalog_id, table.uuid = %table_uuid, args.sequence = ?sequence, args.max = max, "reading wal batches");

        if max == 0 || sequence == Some(u64::MAX) {
            return Ok(Vec::new());
        }

        let table = TableKey {
            catalog_id,
            table_uuid,
        };
        let scan = table.wal_batches(sequence.map_or(0, |sequence| sequence + 1)..);
        let mut scan = self.db.scan_prefix(scan.prefix, scan.suffix).await?;
        let mut batches = Vec::new();

        while batches.len() < max {
            let Some(entry) = scan.next().await? else {
                break;
            };
            batches.push(BatchDescriptor {
                sequence: table.wal_sequence(&entry.key)?,
                metadata: decode(&entry.value)?,
            });
        }

        Ok(batches)
    }

    /// Atomically appends an uploaded WAL file and queues materialization after the checkpoint interval.
    #[instrument(
        name = "metadata.wal_append",
        skip_all,
        fields(
            catalog.id = %catalog_id,
            table.uuid = %table_uuid,
            table.ident = %table_ident,
            args.schema_id = schema_id,
            args.wal_size_bytes = wal_size_bytes,
        )
    )]
    #[allow(clippy::too_many_arguments)]
    pub async fn wal_append(
        &self,
        catalog_id: &CatalogId,
        table_uuid: Uuid,
        table_ident: &TableIdent,
        schema_id: i32,
        location: &str,
        timestamp: DateTime<Utc>,
        wal_size_bytes: u64,
    ) -> Result<()> {
        info!(
            catalog.id = %catalog_id,
            table.uuid = %table_uuid,
            table.ident = %table_ident,
            args.schema_id = schema_id,
            args.wal_size = %ByteSize::b(wal_size_bytes),
            "appending wal batch"
        );

        let table = TableKey {
            catalog_id,
            table_uuid,
        };
        let state_key = table.record(TableRecordType::WalState);
        let batch = encode(&BatchMetadata {
            schema_id,
            location: location.into(),
            timestamp,
            wal_size_bytes,
        })?;

        loop {
            let tx = self.db.begin(IsolationLevel::SerializableSnapshot).await?;
            let now = self.clock.now();
            let mut state: WalStateValue = tx
                .get(&state_key)
                .await?
                .map(|bytes| decode(&bytes))
                .transpose()?
                .unwrap_or_default();
            let sequence = state.next_sequence;
            state.next_sequence = sequence.checked_add(1).ok_or(Error::WalSequenceExhausted)?;
            state.pending_batches = state.pending_batches.saturating_add(1);
            state.pending_bytes = state.pending_bytes.saturating_add(wal_size_bytes);

            let sticky_worker = state.last_worker_id;
            tx.put(table.wal_batch(sequence), batch.clone())?;
            tx.put(state_key.clone(), encode(&state)?)?;

            let mut machine = TableStateMachine::load(&tx, table).await?;
            machine.on_wal_append(table_ident, now)?;
            let scheduled = machine.save(&tx).await?;

            if commit_tx(tx).await? {
                self.notify_work_scheduled_with_affinity(scheduled, now, sticky_worker);
                return Ok(());
            }
        }
    }
}

/// Reads the next WAL sequence number for a table, defaulting to `0` if no WAL batches exist yet.
pub(crate) async fn read_next_sequence(tx: &DbTransaction, table: &TableKey<'_>) -> Result<u64> {
    let state: WalStateValue = tx
        .get(table.record(TableRecordType::WalState))
        .await?
        .map(|bytes| decode(&bytes))
        .transpose()?
        .unwrap_or_default();

    Ok(state.next_sequence)
}

/// Reads the last worker assigned a materializer epoch for a table, if any.
pub(crate) async fn last_materializer_worker(
    tx: &DbTransaction,
    table: &TableKey<'_>,
) -> Result<Option<Uuid>> {
    let state: WalStateValue = tx
        .get(table.record(TableRecordType::WalState))
        .await?
        .map(|bytes| decode(&bytes))
        .transpose()?
        .unwrap_or_default();

    Ok(state.last_worker_id)
}

/// Updates the sticky materializer worker recorded for a table's primary-key index.
pub(crate) async fn set_last_materializer_worker(
    tx: &DbTransaction,
    table: &TableKey<'_>,
    worker_id: Option<Uuid>,
) -> Result<()> {
    let state_key = table.record(TableRecordType::WalState);
    let mut state: WalStateValue = tx
        .get(&state_key)
        .await?
        .map(|bytes| decode(&bytes))
        .transpose()?
        .unwrap_or_default();
    if state.last_worker_id != worker_id {
        state.last_worker_id = worker_id;
        tx.put(state_key, encode(&state)?)?;
    }

    Ok(())
}

/// Allocates and persists the next materializer fencing epoch for a table.
pub(crate) async fn next_materializer_epoch(
    tx: &DbTransaction,
    table: &TableKey<'_>,
    clear_sticky_worker: bool,
) -> Result<u64> {
    let state_key = table.record(TableRecordType::WalState);
    let mut state: WalStateValue = tx
        .get(&state_key)
        .await?
        .map(|bytes| decode(&bytes))
        .transpose()?
        .unwrap_or_default();
    state.materializer_epoch = state
        .materializer_epoch
        .checked_add(1)
        .ok_or(Error::WalEpochExhausted)?;
    if clear_sticky_worker {
        state.last_worker_id = None;
    }
    tx.put(state_key, encode(&state)?)?;

    Ok(state.materializer_epoch)
}

/// Scans contiguous pending WAL batches starting at `start` up to schema, batch, and byte limits.
pub(crate) async fn next_materialization_range(
    tx: &DbTransaction,
    table: &TableKey<'_>,
    start: u64,
) -> Result<(WalRange, i32)> {
    let scan = table.wal_batches(start..);
    let mut batches = tx.scan_prefix(scan.prefix, scan.suffix).await?;
    let mut schema_id = None;
    let mut end = start;
    let mut count = 0_u64;
    let mut total_bytes = 0_u64;

    while let Some(batch) = batches.next().await? {
        let descriptor: BatchMetadata = decode(&batch.value)?;
        if schema_id.is_some_and(|id| id != descriptor.schema_id) {
            break;
        }
        if count > 0
            && (count >= MAX_MATERIALIZATION_BATCHES
                || total_bytes.saturating_add(descriptor.wal_size_bytes)
                    > MAX_MATERIALIZATION_BYTES)
        {
            break;
        }
        schema_id = Some(descriptor.schema_id);
        end = end.checked_add(1).ok_or(Error::WalSequenceExhausted)?;
        count += 1;
        total_bytes = total_bytes.saturating_add(descriptor.wal_size_bytes);
    }

    Ok((
        WalRange { start, end },
        schema_id.ok_or(Error::InvalidTaskState)?,
    ))
}

/// Moves materialized WAL batch records in `range` into the deletion queue and reports cap splits.
pub(crate) async fn retire_wal_range(
    tx: &DbTransaction,
    table: &TableKey<'_>,
    range: WalRange,
    schema_id: i32,
    sticky_worker: Option<Uuid>,
    queued_at: DateTime<Utc>,
) -> Result<RetiredWalRange> {
    let state_key = table.record(TableRecordType::WalState);
    let mut state: WalStateValue =
        decode(&tx.get(&state_key).await?.ok_or(Error::InvalidTaskState)?)?;
    let scan = table.wal_batches(range.start..range.end);
    let mut batches = tx.scan_prefix(scan.prefix, scan.suffix).await?;
    let mut retired_batches = 0_u64;
    let mut retired_bytes = 0_u64;

    while let Some(batch) = batches.next().await? {
        let sequence = table.wal_sequence(&batch.key)?;
        let metadata: BatchMetadata = decode(&batch.value)?;
        retired_batches = retired_batches.saturating_add(1);
        retired_bytes = retired_bytes.saturating_add(metadata.wal_size_bytes);
        tx.put(
            table.wal_deletion(sequence),
            encode(&WalDeletion {
                sequence,
                metadata,
                queued_at,
            })?,
        )?;
        tx.delete(batch.key)?;
    }

    let capped = if range.end < state.next_sequence {
        if retired_batches >= MAX_MATERIALIZATION_BATCHES {
            true
        } else if let Some(next_bytes) = tx.get(table.wal_batch(range.end)).await? {
            let next: BatchMetadata = decode(&next_bytes)?;
            next.schema_id == schema_id
                && retired_bytes.saturating_add(next.wal_size_bytes) > MAX_MATERIALIZATION_BYTES
        } else {
            false
        }
    } else {
        false
    };

    state.pending_batches = state.pending_batches.saturating_sub(retired_batches);
    state.pending_bytes = state.pending_bytes.saturating_sub(retired_bytes);
    state.pending_deletion_batches = state
        .pending_deletion_batches
        .saturating_add(retired_batches);
    state.pending_deletion_bytes = state.pending_deletion_bytes.saturating_add(retired_bytes);
    if sticky_worker.is_some() {
        state.last_worker_id = sticky_worker;
    }
    tx.put(state_key, encode(&state)?)?;

    Ok(RetiredWalRange {
        next_sequence: state.next_sequence,
        capped,
    })
}

/// Reads up to `limit` queued WAL deletion entries for garbage collection.
pub(crate) async fn read_wal_deletions(
    tx: &DbTransaction,
    table: &TableKey<'_>,
    limit: usize,
) -> Result<Vec<WalDeletion>> {
    let scan = table.scan(TableRecordType::WalDeletion);
    let mut scan = tx.scan_prefix(scan.prefix, scan.suffix).await?;
    let mut batches = Vec::new();

    while batches.len() < limit {
        let Some(entry) = scan.next().await? else {
            break;
        };
        batches.push(decode(&entry.value)?);
    }

    Ok(batches)
}

/// Deletes completed WAL cleanup entries and returns whether any queued deletions remain.
pub(crate) async fn remove_wal_deletions(
    tx: &DbTransaction,
    table: &TableKey<'_>,
    batches: &[WalDeletion],
) -> Result<bool> {
    let state_key = table.record(TableRecordType::WalState);
    let mut state: WalStateValue =
        decode(&tx.get(&state_key).await?.ok_or(Error::InvalidTaskState)?)?;
    let mut removed_batches = 0_u64;
    let mut removed_bytes = 0_u64;

    for batch in batches {
        tx.delete(table.wal_deletion(batch.sequence))?;
        removed_batches = removed_batches.saturating_add(1);
        removed_bytes = removed_bytes.saturating_add(batch.metadata.wal_size_bytes);
    }

    state.pending_deletion_batches = state
        .pending_deletion_batches
        .saturating_sub(removed_batches);
    state.pending_deletion_bytes = state.pending_deletion_bytes.saturating_sub(removed_bytes);
    tx.put(state_key, encode(&state)?)?;

    Ok(state.pending_deletion_batches > 0)
}
