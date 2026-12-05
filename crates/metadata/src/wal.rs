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

            tx.put(table.wal_batch(sequence), batch.clone())?;
            tx.put(state_key.clone(), encode(&state)?)?;

            let mut machine = TableStateMachine::load(&tx, table).await?;
            machine.on_wal_append(table_ident, now)?;
            let scheduled = machine.save(&tx).await?;

            if commit_tx(tx).await? {
                self.notify_work_scheduled(scheduled, now);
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

/// Allocates and persists the next materializer fencing epoch for a table.
pub(crate) async fn next_materializer_epoch(
    tx: &DbTransaction,
    table: &TableKey<'_>,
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
    tx.put(state_key, encode(&state)?)?;

    Ok(state.materializer_epoch)
}

/// Scans contiguous pending WAL batches starting at `start` that share the same schema ID.
pub(crate) async fn next_materialization_range(
    tx: &DbTransaction,
    table: &TableKey<'_>,
    start: u64,
) -> Result<(WalRange, i32)> {
    let scan = table.wal_batches(start..);
    let mut batches = tx.scan_prefix(scan.prefix, scan.suffix).await?;
    let mut schema_id = None;
    let mut end = start;

    while let Some(batch) = batches.next().await? {
        let descriptor: BatchMetadata = decode(&batch.value)?;
        if schema_id.is_some_and(|id| id != descriptor.schema_id) {
            break;
        }
        schema_id = Some(descriptor.schema_id);
        end = end.checked_add(1).ok_or(Error::WalSequenceExhausted)?;
    }

    Ok((
        WalRange { start, end },
        schema_id.ok_or(Error::InvalidTaskState)?,
    ))
}

/// Moves materialized WAL batch records in `range` into the WAL deletion queue and returns `next_sequence`.
pub(crate) async fn retire_wal_range(
    tx: &DbTransaction,
    table: &TableKey<'_>,
    range: WalRange,
    queued_at: DateTime<Utc>,
) -> Result<u64> {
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

    state.pending_batches = state.pending_batches.saturating_sub(retired_batches);
    state.pending_bytes = state.pending_bytes.saturating_sub(retired_bytes);
    state.pending_deletion_batches = state
        .pending_deletion_batches
        .saturating_add(retired_batches);
    state.pending_deletion_bytes = state.pending_deletion_bytes.saturating_add(retired_bytes);
    tx.put(state_key, encode(&state)?)?;

    Ok(state.next_sequence)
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
