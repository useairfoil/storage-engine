use std::{
    collections::{BTreeMap, HashMap},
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
use se_common::id::IdGenerator;
use se_iceberg::schema::{SchemaExt, TableMode};
use se_metadata::{
    DeletionVectorMetadata, DeletionVectorReplacement, MaterializationResult, TaskToken, WalRange,
};
use se_metadata_client::Heartbeat;
use se_wal::BatchRead;
use tracing::instrument;

pub(crate) use crate::sort::row_keys_from_columns;
use crate::{
    Error, Result, TableIndex,
    iceberg::SchemaExt as _,
    index::{DeltaStager, IndexReader, RowLocation, VectorState},
    read::read_batch_stream,
    sort::plan_upsert_stream,
    write::DataFileStreamWriter,
};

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
) -> Result<MaterializationResult> {
    let schema = table
        .metadata()
        .schema_by_id(schema_id)
        .ok_or(Error::SchemaMissing(schema_id))?;

    let reader = index.reader().await?;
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
    if let Some(result) = index.prepared(token.attempt_id).await? {
        if result.range != range || result.schema_id != schema_id {
            return Err(Error::InvalidIndexState);
        }

        heartbeat.beat().await?;

        return Ok(result);
    }

    heartbeat.beat().await?;

    let wal_stream = read_batch_stream(
        table,
        wal,
        object_store,
        range,
        schema_id,
        heartbeat.clone(),
    )?;
    let arrow_schema = wal_stream.arrow_schema.clone();
    let num_table_cols = arrow_schema.fields().len();
    let (mut stream, error_slot) = plan_upsert_stream(
        wal_stream,
        schema,
        &ids,
        table.metadata().default_sort_order(),
    )?;

    let mut writer = DataFileStreamWriter::new(table, schema).await?;
    let mut stager = index.stage_delta(token.attempt_id);
    let mut deleted = BTreeMap::<String, RoaringTreemap>::new();

    while let Some(batch) = stream.next().await {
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

        let (file_path, start_row) = writer.write(data_batch).await?;
        let key_slices: Vec<&[u8]> = (0..pk_col.len()).map(|row| pk_col.value(row)).collect();
        let previous_locations = reader.locations(&key_slices).await?;

        for (offset, (&key, previous)) in key_slices.iter().zip(previous_locations).enumerate() {
            if let Some(previous) = previous {
                deleted
                    .entry(previous.file)
                    .or_default()
                    .insert(previous.row);
            }
            stager
                .push_row(
                    key.to_vec(),
                    RowLocation {
                        file: file_path.clone(),
                        row: start_row + offset as u64,
                    },
                )
                .await?;
        }

        heartbeat.beat().await?;
    }

    let data_files = writer.close().await?;
    heartbeat.beat().await?;

    let deletion_vectors =
        write_deletion_vectors(table, deleted, &reader, &mut stager, heartbeat).await?;
    drop(reader);

    let result = stager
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
        .await?;

    heartbeat.beat().await?;

    Ok(result)
}

/// Serializes a RoaringTreemap into an Iceberg V3 Puffin deletion-vector file.
pub(crate) async fn write_vector(
    table: &Table,
    target: &str,
    positions: &RoaringTreemap,
) -> Result<DeletionVectorMetadata> {
    let mut bitmap = Vec::new();

    bitmap.extend_from_slice(&[0xd1, 0xd3, 0x39, 0x64]);
    positions.serialize_into(&mut bitmap)?;

    let length = u32::try_from(bitmap.len()).map_err(|_| Error::InvalidIndexState)?;
    let checksum = crc32fast::hash(&bitmap);

    let mut data = length.to_be_bytes().to_vec();
    data.extend_from_slice(&bitmap);
    data.extend_from_slice(&checksum.to_be_bytes());

    let blob_length = data.len() as u64;
    let path = format!(
        "{}/data/{}.puffin",
        table.metadata().location().trim_end_matches('/'),
        rand::rng().gen_uuid()
    );

    let output = table.file_io().new_output(&path)?;
    let mut writer = PuffinWriter::new(&output, HashMap::new(), false).await?;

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

    writer.close().await?;

    Ok(DeletionVectorMetadata {
        puffin_path: path.clone(),
        target_file: target.into(),
        cardinality: positions.len(),
        file_size: table.file_io().new_input(&path)?.metadata().await?.size,
        offset: 4,
        length: blob_length,
    })
}

/// Writes cumulative deletion vectors and stages their updated index state.
#[instrument(skip_all)]
async fn write_deletion_vectors(
    table: &Table,
    deleted: BTreeMap<String, RoaringTreemap>,
    reader: &IndexReader,
    stager: &mut DeltaStager<'_>,
    heartbeat: &Heartbeat,
) -> Result<Vec<DeletionVectorReplacement>> {
    let mut deletion_vectors = Vec::new();

    for (target, mut positions) in deleted {
        let previous = reader.vector(&target).await?;
        if let Some(previous) = &previous {
            positions |= RoaringTreemap::deserialize_from(previous.bitmap.as_slice())?;
        }

        let metadata = write_vector(table, &target, &positions).await?;

        deletion_vectors.push(DeletionVectorReplacement {
            previous: previous.map(|previous| previous.metadata),
            current: metadata.clone(),
        });

        let mut bitmap = Vec::new();
        positions.serialize_into(&mut bitmap)?;

        stager.push_vector(VectorState { metadata, bitmap }).await?;
        heartbeat.beat().await?;
    }

    Ok(deletion_vectors)
}
