use std::sync::Arc;

use futures::StreamExt;
use iceberg::table::Table;
use object_store::ObjectStore;
use se_common::rand::SeRand;
use se_iceberg::schema::{SchemaExt, TableMode};
use se_metadata::{MaterializationResult, WalRange};
use se_metadata_client::Heartbeat;
use se_wal::BatchRead;
use tokio_util::sync::CancellationToken;
use tracing::{Instrument, info_span};

use crate::{
    Error, Result, read::read_batch_stream, sort::plan_append_stream, write::DataFileStreamWriter,
};

/// Writes an assigned WAL range to data files without committing or acknowledging it.
#[allow(clippy::too_many_arguments)]
pub async fn run(
    table: &Table,
    wal: Arc<dyn BatchRead>,
    object_store: Arc<dyn ObjectStore>,
    range: WalRange,
    schema_id: i32,
    heartbeat: Heartbeat,
    rng: Arc<SeRand>,
    ct: CancellationToken,
) -> Result<MaterializationResult> {
    if ct.is_cancelled() {
        return Err(Error::Cancelled);
    }

    if range.start >= range.end {
        return Err(Error::InvalidWalRange);
    }

    let schema = table
        .metadata()
        .schema_by_id(schema_id)
        .ok_or(Error::SchemaMissing(schema_id))?;

    if schema.table_mode() == TableMode::Upsert {
        return Err(Error::UpsertIndexRequired);
    }

    if !table.metadata().default_partition_spec().is_unpartitioned() {
        return Err(Error::PartitionedTableUnsupported);
    }

    let wal_stream = read_batch_stream(
        table,
        wal,
        object_store,
        range,
        schema_id,
        heartbeat.clone(),
        ct.clone(),
    )?;
    let (mut stream, error_slot) = plan_append_stream(
        wal_stream,
        schema,
        table.metadata().default_sort_order(),
        heartbeat.clone(),
        ct.clone(),
    )?;

    let mut writer = ct
        .run_until_cancelled(DataFileStreamWriter::new(table, schema, &rng))
        .await
        .ok_or(Error::Cancelled)??;
    while let Some(batch) = heartbeat
        .run_with(
            stream.next().instrument(info_span!("materialize.stream_next")),
            &ct,
        )
        .await?
    {
        let batch = batch.map_err(|err| error_slot.unwrap_err(err))?;
        let batch_rows = batch.num_rows();
        if batch_rows > 0 {
            heartbeat
                .run_with(
                    writer
                        .write(batch)
                        .instrument(info_span!("materialize.write_data_file", batch.rows = batch_rows)),
                    &ct,
                )
                .await??;
            heartbeat.beat(&ct).await?;
        }
    }
    let data_files = heartbeat
        .run_with(
            writer
                .close()
                .instrument(info_span!("materialize.close_data_files")),
            &ct,
        )
        .await??;
    heartbeat.beat(&ct).await?;

    Ok(MaterializationResult {
        range,
        schema_id,
        data_files,
        deletion_vectors: Vec::new(),
        index_delta: None,
    })
}
