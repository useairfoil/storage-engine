//! Test utilities for driving and constructing table reconciliation inputs.

use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use iceberg::{spec::DataFile, table::Table};
use se_common::{clock::SystemClock, rand::SeRand};
use se_metadata::{
    DataFileMetadata, DeletionVectorMetadata, ReconciliationInput, ReconciliationOutcome,
};
use se_metadata_client::Heartbeat;
use tokio_util::sync::CancellationToken;

use crate::{
    Error, Result, extract_data_file_metadata, extract_deletion_vector_metadata,
    prepare_reconciliation, resolve_external_snapshots,
};

/// Executes a single reconciliation step against `table` with a no-op heartbeat.
pub async fn reconcile_once(
    table: &Table,
    input: &ReconciliationInput,
    rng: Arc<SeRand>,
    clock: Arc<dyn SystemClock>,
    ct: CancellationToken,
) -> Result<ReconciliationOutcome> {
    let heartbeat = noop_heartbeat();

    if let Some(commit) = &input.prepared {
        return Ok(ReconciliationOutcome::Commit(commit.clone()));
    }

    if table.metadata().current_snapshot_id() != input.plan.base_snapshot_id {
        return resolve_external_snapshots(table, &input.plan, None, &heartbeat, ct).await;
    }

    let commit = prepare_reconciliation(
        table,
        &input.plan,
        &input.files,
        &input.added_vectors,
        &input.removed_vectors,
        &heartbeat,
        rng,
        clock,
        ct,
    )
    .await?;

    Ok(ReconciliationOutcome::Commit(commit))
}

/// Creates a no-op progress heartbeat for tests.
pub fn noop_heartbeat() -> Heartbeat {
    Heartbeat::new(|| async { Ok(()) })
}

/// Creates a progress heartbeat paired with an atomic counter of recorded beats.
pub fn recording_heartbeat() -> (Heartbeat, Arc<AtomicUsize>) {
    let beats = Arc::new(AtomicUsize::new(0));
    let recorded = beats.clone();
    let heartbeat = Heartbeat::new(move || {
        let recorded = recorded.clone();
        async move {
            recorded.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }
    });

    (heartbeat, beats)
}

/// Extracts Airfoil `DataFileMetadata` from an Iceberg `DataFile` for test inputs.
pub fn data_file_metadata(
    table: &Table,
    schema_id: i32,
    partition_spec_id: i32,
    file: &DataFile,
) -> Result<DataFileMetadata> {
    let metadata = table.metadata();
    let schema = metadata
        .schema_by_id(schema_id)
        .ok_or_else(|| Error::InvalidInput(format!("schema {schema_id} not found")))?;

    extract_data_file_metadata(metadata, schema, partition_spec_id, file)
}

/// Extracts Airfoil `DeletionVectorMetadata` from an Iceberg Puffin delete `DataFile` for test inputs.
pub fn deletion_vector_metadata(file: &DataFile) -> Result<DeletionVectorMetadata> {
    extract_deletion_vector_metadata(file)
}
