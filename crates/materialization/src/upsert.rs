use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::Arc,
};

use datafusion::arrow::array::{Array, BinaryArray, RecordBatch};
use futures::StreamExt;
use iceberg::{
    puffin::{Blob, CompressionCodec, DELETION_VECTOR_V1, PuffinWriter},
    spec::FormatVersion,
    table::Table,
};
use object_store::ObjectStore;
use roaring::RoaringTreemap;
use se_common::{id::IdGenerator, rand::SeRand};
use se_iceberg::schema::{SchemaExt, TableMode};
use se_metadata::{
    DeletionVectorMetadata, DeletionVectorReplacement, MaterializationResult, TaskToken, WalRange,
};
use se_metadata_client::Heartbeat;
use se_wal::BatchRead;
use tokio_util::sync::CancellationToken;
use tracing::{Instrument, info_span, instrument};

pub(crate) use crate::sort::row_keys_from_columns;
use crate::{
    Error, Result, TableIndex,
    iceberg::SchemaExt as _,
    index::{DeltaStager, IndexReader, VectorState},
    read::read_batch_stream,
    sort::plan_upsert_stream,
    write::DataFileStreamWriter,
};

const STAGE_HEARTBEAT_INTERVAL: usize = 1024;

/// Prepares last-write-wins rows and cumulative deletion vectors without advancing the index.
#[allow(clippy::too_many_arguments)]
pub async fn run(
    table: &Table,
    wal: Arc<dyn BatchRead>,
    object_store: Arc<dyn ObjectStore>,
    token: &TaskToken,
    range: WalRange,
    schema_id: i32,
    index: &TableIndex,
    heartbeat: &Heartbeat,
    rng: Arc<SeRand>,
    ct: CancellationToken,
) -> Result<MaterializationResult> {
    if ct.is_cancelled() {
        return Err(Error::Cancelled);
    }

    let schema = table
        .metadata()
        .schema_by_id(schema_id)
        .ok_or(Error::SchemaMissing(schema_id))?;

    let reader = ct
        .run_until_cancelled(index.reader())
        .await
        .ok_or(Error::Cancelled)??;
    if schema.table_mode() != TableMode::Upsert || reader.applied_through().await? != range.start {
        return Err(Error::InvalidIndexState);
    }

    if table.metadata().format_version() != FormatVersion::V3
        || (range.start == 0 && table.metadata().current_snapshot_id().is_some())
    {
        return Err(Error::UnsupportedUpsertTable);
    }

    if !table.metadata().default_partition_spec().is_unpartitioned() {
        return Err(Error::PartitionedTableUnsupported);
    }

    let identifiers = schema.stable_identifiers()?;
    let ids = identifiers.iter().map(|(id, _)| *id).collect::<Vec<_>>();

    reader.check_identifiers(&identifiers).await?;

    // Maybe recover prepared result from the previous run.
    if let Some(result) = ct
        .run_until_cancelled(index.prepared(token.attempt_id))
        .await
        .ok_or(Error::Cancelled)??
    {
        if result.range != range || result.schema_id != schema_id {
            return Err(Error::InvalidIndexState);
        }

        heartbeat.beat(&ct).await?;

        return Ok(result);
    }

    heartbeat.beat(&ct).await?;

    let wal_stream = read_batch_stream(
        table,
        wal,
        object_store,
        range,
        schema_id,
        heartbeat.clone(),
        ct.clone(),
    )?;
    let arrow_schema = wal_stream.arrow_schema.clone();
    let num_table_cols = arrow_schema.fields().len();
    let (mut stream, error_slot) = plan_upsert_stream(
        wal_stream,
        schema,
        &ids,
        table.metadata().default_sort_order(),
        heartbeat.clone(),
        ct.clone(),
    )?;

    let mut writer = ct
        .run_until_cancelled(DataFileStreamWriter::new(table, schema, &rng))
        .await
        .ok_or(Error::Cancelled)??;
    let mut stager = index.stage_delta(token.attempt_id);
    let mut deleted = BTreeMap::<String, RoaringTreemap>::new();

    while let Some(batch) = heartbeat
        .run_with(
            stream.next().instrument(info_span!("materialize.stream_next")),
            &ct,
        )
        .await?
    {
        let batch = batch.map_err(|err| error_slot.unwrap_err(err))?;
        if batch.num_rows() == 0 {
            continue;
        }

        let pk_col = batch
            .column(num_table_cols)
            .as_any()
            .downcast_ref::<BinaryArray>()
            .ok_or(Error::InvalidIndexState)?;
        let data_batch = RecordBatch::try_new(
            arrow_schema.clone(),
            batch.columns()[..num_table_cols].to_vec(),
        )?;
        let batch_rows = data_batch.num_rows();

        let (file_path, start_row) = heartbeat
            .run_with(
                writer
                    .write(data_batch)
                    .instrument(info_span!("materialize.write_data_file", batch.rows = batch_rows)),
                &ct,
            )
            .await??;
        heartbeat.beat(&ct).await?;
        let key_slices: Vec<&[u8]> = (0..pk_col.len()).map(|row| pk_col.value(row)).collect();
        let previous_locations = reader
            .locations(&key_slices, heartbeat, &ct)
            .instrument(info_span!(
                "materialize.index_lookup",
                keys.count = key_slices.len()
            ))
            .await?;

        async {
            for (offset, (&key, previous)) in key_slices.iter().zip(previous_locations).enumerate()
            {
                if let Some(previous) = previous {
                    stager.record_removed_row(previous.file_id);
                    deleted
                        .entry(previous.file)
                        .or_default()
                        .insert(previous.row);
                }
                ct.run_until_cancelled(stager.push_row(
                    key.to_vec(),
                    file_path.clone(),
                    start_row + offset as u64,
                ))
                .await
                .ok_or(Error::Cancelled)??;
                if (offset + 1).is_multiple_of(STAGE_HEARTBEAT_INTERVAL) {
                    heartbeat.beat(&ct).await?;
                }
            }
            Ok::<_, Error>(())
        }
        .instrument(info_span!(
            "materialize.index_stage_rows",
            rows.count = key_slices.len()
        ))
        .await?;

        heartbeat.beat(&ct).await?;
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

    let deletion_vectors = heartbeat
        .run_with(
            write_deletion_vectors(table, deleted, &reader, &mut stager, heartbeat, &rng, &ct)
                .instrument(info_span!("materialize.write_deletion_vectors")),
            &ct,
        )
        .await??;
    drop(reader);

    let result = heartbeat
        .run_with(
            stager
                .finish_materialize(
                    MaterializationResult {
                        range,
                        schema_id,
                        data_files,
                        deletion_vectors,
                        index_delta: Some(token.attempt_id),
                    },
                    identifiers,
                )
                .instrument(info_span!("materialize.finish_index")),
            &ct,
        )
        .await??;

    heartbeat.beat(&ct).await?;

    Ok(result)
}

/// Serializes deletion vectors into a single Iceberg V3 multi-blob Puffin file.
pub(crate) async fn write_vectors(
    table: &Table,
    vectors: &[(&str, &RoaringTreemap)],
    rng: &SeRand,
) -> Result<Vec<DeletionVectorMetadata>> {
    if vectors.is_empty() {
        return Ok(Vec::new());
    }

    let mut targets = HashSet::with_capacity(vectors.len());
    for &(target, _) in vectors {
        if !targets.insert(target) {
            return Err(Error::InvalidIndexState);
        }
    }

    let file_id = rng.rng().gen_uuid();
    let path = format!(
        "{}/data/{file_id}.puffin",
        table.metadata().location().trim_end_matches('/'),
    );

    let output = table.file_io().new_output(&path)?;
    let mut writer = PuffinWriter::new(&output, HashMap::new(), false).await?;
    let mut entries = Vec::with_capacity(vectors.len());
    let mut offset = 4_u64;

    for &(target, positions) in vectors {
        let mut bitmap = Vec::new();
        bitmap.extend_from_slice(&[0xd1, 0xd3, 0x39, 0x64]);
        positions.serialize_into(&mut bitmap)?;

        let length = u32::try_from(bitmap.len()).map_err(|_| Error::InvalidIndexState)?;
        let checksum = crc32fast::hash(&bitmap);

        let mut data = length.to_be_bytes().to_vec();
        data.extend_from_slice(&bitmap);
        data.extend_from_slice(&checksum.to_be_bytes());

        let blob_length = data.len() as u64;
        writer
            .add(
                Blob::builder()
                    .r#type(DELETION_VECTOR_V1.into())
                    .fields(Vec::new())
                    .snapshot_id(-1)
                    .sequence_number(-1)
                    .data(data)
                    .properties(HashMap::from([
                        ("referenced-data-file".into(), target.into()),
                        ("cardinality".into(), positions.len().to_string()),
                    ]))
                    .build(),
                CompressionCodec::None,
            )
            .await?;

        entries.push((target.to_owned(), positions.len(), offset, blob_length));
        offset = offset
            .checked_add(blob_length)
            .ok_or(Error::InvalidIndexState)?;
    }

    writer.close().await?;

    let file_size = table.file_io().new_input(&path)?.metadata().await?.size;

    Ok(entries
        .into_iter()
        .map(
            |(target_file, cardinality, offset, length)| DeletionVectorMetadata {
                puffin_path: path.clone(),
                target_file,
                cardinality,
                file_size,
                offset,
                length,
            },
        )
        .collect())
}

/// Writes cumulative deletion vectors into a single Puffin file and stages their updated index state.
#[instrument(skip_all)]
async fn write_deletion_vectors(
    table: &Table,
    deleted: BTreeMap<String, RoaringTreemap>,
    reader: &IndexReader,
    stager: &mut DeltaStager<'_>,
    heartbeat: &Heartbeat,
    rng: &SeRand,
    ct: &CancellationToken,
) -> Result<Vec<DeletionVectorReplacement>> {
    if deleted.is_empty() {
        return Ok(Vec::new());
    }

    let mut merged = Vec::with_capacity(deleted.len());

    for (target, mut positions) in deleted {
        if ct.is_cancelled() {
            return Err(Error::Cancelled);
        }

        let previous = ct
            .run_until_cancelled(reader.vector(&target))
            .await
            .ok_or(Error::Cancelled)??;
        heartbeat.beat(ct).await?;
        if let Some(previous) = &previous {
            positions |= RoaringTreemap::deserialize_from(previous.bitmap.as_slice())?;
        }

        merged.push((
            target,
            previous.map(|previous| previous.metadata),
            positions,
        ));
    }

    let inputs: Vec<(&str, &RoaringTreemap)> = merged
        .iter()
        .map(|(target, _, positions)| (target.as_str(), positions))
        .collect();
    let written = ct
        .run_until_cancelled(write_vectors(table, &inputs, rng))
        .await
        .ok_or(Error::Cancelled)??;
    heartbeat.beat(ct).await?;

    let mut deletion_vectors = Vec::with_capacity(written.len());
    for ((_, previous, positions), metadata) in merged.into_iter().zip(written) {
        deletion_vectors.push(DeletionVectorReplacement {
            previous,
            current: metadata.clone(),
        });

        let mut bitmap = Vec::new();
        positions.serialize_into(&mut bitmap)?;

        ct.run_until_cancelled(stager.push_vector(VectorState { metadata, bitmap }))
            .await
            .ok_or(Error::Cancelled)??;
        heartbeat.beat(ct).await?;
    }

    Ok(deletion_vectors)
}
