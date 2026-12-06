use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::Arc,
};

use datafusion::arrow::{
    array::{ArrayRef, RecordBatch, RecordBatchReader, StructArray},
    compute::cast,
    datatypes::{DataType, Field, Fields, Schema as ArrowSchema},
};
use iceberg::{
    arrow::schema_to_arrow_schema,
    puffin::{DELETION_VECTOR_V1, PuffinReader},
    spec::{FormatVersion, Schema},
    table::Table,
};
use parquet::arrow::{
    PARQUET_FIELD_ID_META_KEY, ProjectionMask, arrow_reader::ParquetRecordBatchReaderBuilder,
};
use roaring::RoaringTreemap;
use se_common::rand::SeRand;
use se_iceberg::schema::{SchemaExt, TableMode};
use se_metadata::{
    DeletionVectorMetadata, DeletionVectorReplacement, ExternalDataFile, PendingRebase,
    RebaseResult, TaskToken,
};
use se_metadata_client::Heartbeat;
use tokio_util::sync::CancellationToken;
use tracing::instrument;

use crate::{
    Error, Result, TableIndex,
    iceberg::SchemaExt as _,
    index::{DeltaStager, IndexReader, VectorState},
    upsert::{row_keys_from_columns, write_vectors},
};

const DV_MAGIC: [u8; 4] = [0xd1, 0xd3, 0x39, 0x64];
const DV_LENGTH_LEN: usize = 4;
const DV_CRC_LEN: usize = 4;
const DV_MIN_BLOB_LEN: usize = DV_LENGTH_LEN + DV_MAGIC.len() + DV_CRC_LEN;

struct ExternalVector<'a> {
    metadata: &'a DeletionVectorMetadata,
    bitmap: RoaringTreemap,
}

struct PendingReplacement {
    previous: Option<DeletionVectorMetadata>,
    bitmap: RoaringTreemap,
}

struct RebaseStaging<'a> {
    stager: DeltaStager<'a>,
    pending_replacements: BTreeMap<String, PendingReplacement>,
    remapped_positions: HashMap<u64, RoaringTreemap>,
}

struct CompactionContext<'a> {
    ids: &'a [i32],
    expected_types: &'a [DataType],
    removed_files: &'a HashSet<&'a str>,
    reader: &'a IndexReader,
}

struct IdentifierProjector {
    paths: Vec<Vec<usize>>,
    expected_types: Vec<DataType>,
}

/// Remaps index pointers and builds rebased deletion vectors for an external Iceberg rewrite.
#[allow(clippy::too_many_arguments)]
#[instrument(skip_all)]
pub async fn run(
    table: &Table,
    token: &TaskToken,
    rebase: &PendingRebase,
    applied_through: u64,
    index: &TableIndex,
    heartbeat: &Heartbeat,
    rng: Arc<SeRand>,
    ct: CancellationToken,
) -> Result<RebaseResult> {
    if ct.is_cancelled() {
        return Err(Error::Cancelled);
    }

    let reader = ct
        .run_until_cancelled(index.reader())
        .await
        .ok_or(Error::Cancelled)??;
    let (schema, ids) = validate_rebase_table(table, rebase, applied_through, &reader).await?;

    // Recover an already-prepared rebase payload on exact attempt retry.
    if let Some(result) = ct
        .run_until_cancelled(index.prepared_rebase(token.attempt_id))
        .await
        .ok_or(Error::Cancelled)??
    {
        if result.rebase_id != rebase.id {
            return Err(Error::InvalidIndexState);
        }

        ct.run_until_cancelled(heartbeat.beat())
            .await
            .ok_or(Error::Cancelled)??;
        return Ok(result);
    }

    let expected_rebase_seq = reader.rebase_seq().await?;
    ct.run_until_cancelled(heartbeat.beat())
        .await
        .ok_or(Error::Cancelled)??;

    let external_dvs =
        load_external_vectors(table, &rebase.added_delete_files, heartbeat, &ct).await?;
    let expected_types = expected_identifier_types(schema, &ids)?;
    let removed_files: HashSet<&str> = rebase
        .removed_data_files
        .iter()
        .map(String::as_str)
        .collect();
    let added_files: HashSet<&str> = rebase
        .added_data_files
        .iter()
        .map(|file| file.metadata.path.as_str())
        .collect();

    let mut expected_removed = HashMap::new();
    let mut removed_file_ids = Vec::new();
    for path in &rebase.removed_data_files {
        if let Some((file_id, entry)) = ct
            .run_until_cancelled(reader.file_entry(path))
            .await
            .ok_or(Error::Cancelled)??
        {
            expected_removed.insert(file_id, entry.live_rows);
            removed_file_ids.push(file_id);
        }
    }

    let ctx = CompactionContext {
        ids: &ids,
        expected_types: &expected_types,
        removed_files: &removed_files,
        reader: &reader,
    };
    let mut staging = RebaseStaging {
        stager: index.stage_delta(token.attempt_id),
        pending_replacements: BTreeMap::new(),
        remapped_positions: HashMap::new(),
    };

    for added in &rebase.added_data_files {
        remap_compacted_file(
            table,
            added,
            &ctx,
            external_dvs.get(added.metadata.path.as_str()),
            &mut staging,
            heartbeat,
            &ct,
        )
        .await?;
    }

    for (file_id, expected_live_rows) in expected_removed {
        let remapped = staging
            .remapped_positions
            .get(&file_id)
            .map_or(0, RoaringTreemap::len);
        if remapped != expected_live_rows {
            return Err(Error::InvalidIndexState);
        }
    }

    reconcile_untouched_vectors(
        &external_dvs,
        &added_files,
        &reader,
        &mut staging,
        heartbeat,
        &ct,
    )
    .await?;

    let deletion_vectors = staging
        .flush_replacements(table, heartbeat, &rng, &ct)
        .await?;

    drop(reader);

    let result = ct
        .run_until_cancelled(staging.stager.finish_rebase(
            RebaseResult {
                rebase_id: rebase.id,
                index_delta: token.attempt_id,
                deletion_vectors,
            },
            applied_through,
            expected_rebase_seq,
            rebase.removed_data_files.clone(),
            removed_file_ids,
        ))
        .await
        .ok_or(Error::Cancelled)??;

    ct.run_until_cancelled(heartbeat.beat())
        .await
        .ok_or(Error::Cancelled)??;
    Ok(result)
}

impl RebaseStaging<'_> {
    fn stage_replacement_vector(
        &mut self,
        target: String,
        previous: Option<DeletionVectorMetadata>,
        bitmap: RoaringTreemap,
    ) -> Result<()> {
        if self
            .pending_replacements
            .insert(target, PendingReplacement { previous, bitmap })
            .is_some()
        {
            return Err(Error::InvalidIndexState);
        }

        Ok(())
    }

    async fn flush_replacements(
        &mut self,
        table: &Table,
        heartbeat: &Heartbeat,
        rng: &SeRand,
        ct: &CancellationToken,
    ) -> Result<Vec<DeletionVectorReplacement>> {
        let pending = std::mem::take(&mut self.pending_replacements);
        if pending.is_empty() {
            return Ok(Vec::new());
        }

        let inputs: Vec<(&str, &RoaringTreemap)> = pending
            .iter()
            .map(|(target, entry)| (target.as_str(), &entry.bitmap))
            .collect();
        let written = ct
            .run_until_cancelled(write_vectors(table, &inputs, rng))
            .await
            .ok_or(Error::Cancelled)??;
        ct.run_until_cancelled(heartbeat.beat())
            .await
            .ok_or(Error::Cancelled)??;

        let mut deletion_vectors = Vec::with_capacity(written.len());
        for ((_, entry), metadata) in pending.into_iter().zip(written) {
            deletion_vectors.push(DeletionVectorReplacement {
                previous: entry.previous,
                current: metadata.clone(),
            });
            ct.run_until_cancelled(self.record_vector(metadata, &entry.bitmap))
                .await
                .ok_or(Error::Cancelled)??;
            ct.run_until_cancelled(heartbeat.beat())
                .await
                .ok_or(Error::Cancelled)??;
        }

        Ok(deletion_vectors)
    }

    async fn record_vector(
        &mut self,
        metadata: DeletionVectorMetadata,
        bitmap: &RoaringTreemap,
    ) -> Result<()> {
        self.stager
            .push_vector(VectorState {
                metadata,
                bitmap: serialize_bitmap(bitmap)?,
            })
            .await
    }
}

impl IdentifierProjector {
    fn new(schema: &ArrowSchema, ids: &[i32], expected_types: &[DataType]) -> Result<Self> {
        let mut paths = Vec::with_capacity(ids.len());
        for &id in ids {
            let mut path = Vec::new();
            find_field_by_id(schema.fields(), id, &mut path).ok_or(Error::InvalidIndexState)?;
            paths.push(path);
        }

        Ok(Self {
            paths,
            expected_types: expected_types.to_vec(),
        })
    }

    fn project(&self, batch: &RecordBatch) -> Result<Vec<ArrayRef>> {
        let mut columns = Vec::with_capacity(self.paths.len());

        for (path, expected_type) in self.paths.iter().zip(&self.expected_types) {
            let mut array = batch.column(path[0]).clone();
            for &child_idx in &path[1..] {
                let struct_array = array
                    .as_any()
                    .downcast_ref::<StructArray>()
                    .ok_or(Error::InvalidIndexState)?;
                array = struct_array.column(child_idx).clone();
            }

            if array.data_type() != expected_type {
                array = cast(&array, expected_type)?;
            }
            columns.push(array);
        }

        Ok(columns)
    }
}

async fn validate_rebase_table<'a>(
    table: &'a Table,
    rebase: &PendingRebase,
    applied_through: u64,
    reader: &IndexReader,
) -> Result<(&'a Schema, Vec<i32>)> {
    let schema = table
        .metadata()
        .schema_by_id(rebase.target_schema_id)
        .ok_or(Error::SchemaMissing(rebase.target_schema_id))?;

    if schema.table_mode() != TableMode::Upsert
        || reader.applied_through().await? != applied_through
    {
        return Err(Error::InvalidIndexState);
    }

    if table.metadata().format_version() != FormatVersion::V3 {
        return Err(Error::UnsupportedUpsertTable);
    }

    if !table.metadata().default_partition_spec().is_unpartitioned() {
        return Err(Error::PartitionedTableUnsupported);
    }

    let identifiers = schema.stable_identifiers()?;
    reader.check_identifiers(&identifiers).await?;

    let ids = identifiers.iter().map(|(id, _)| *id).collect();
    Ok((schema, ids))
}

async fn load_external_vectors<'a>(
    table: &Table,
    vectors: &'a [DeletionVectorMetadata],
    heartbeat: &Heartbeat,
    ct: &CancellationToken,
) -> Result<HashMap<&'a str, ExternalVector<'a>>> {
    let mut loaded = HashMap::with_capacity(vectors.len());

    for metadata in vectors {
        let bitmap = ct
            .run_until_cancelled(read_vector(table, metadata))
            .await
            .ok_or(Error::Cancelled)??;
        if loaded
            .insert(
                metadata.target_file.as_str(),
                ExternalVector { metadata, bitmap },
            )
            .is_some()
        {
            return Err(Error::InvalidIndexState);
        }
        ct.run_until_cancelled(heartbeat.beat())
            .await
            .ok_or(Error::Cancelled)??;
    }

    Ok(loaded)
}

#[allow(clippy::too_many_arguments)]
async fn remap_compacted_file(
    table: &Table,
    added: &ExternalDataFile,
    ctx: &CompactionContext<'_>,
    ext_dv: Option<&ExternalVector<'_>>,
    staging: &mut RebaseStaging<'_>,
    heartbeat: &Heartbeat,
    ct: &CancellationToken,
) -> Result<()> {
    let path = added.metadata.path.as_str();
    let batches =
        read_identifier_batches(table, path, ctx.ids, ctx.expected_types, heartbeat, ct).await?;

    let mut new_deleted = RoaringTreemap::new();
    let mut row_idx = 0_u64;

    for columns in batches {
        if ct.is_cancelled() {
            return Err(Error::Cancelled);
        }

        let keys = row_keys_from_columns(&columns)?;
        let mut live_rows = Vec::with_capacity(keys.len());
        for key in keys {
            let pos = row_idx;
            row_idx += 1;

            if !ext_dv.is_some_and(|dv| dv.bitmap.contains(pos)) {
                live_rows.push((pos, key));
            }
        }

        let lookup_keys: Vec<&[u8]> = live_rows.iter().map(|(_, key)| key.as_slice()).collect();
        let locations = ct
            .run_until_cancelled(ctx.reader.locations(&lookup_keys))
            .await
            .ok_or(Error::Cancelled)??;

        for ((pos, key), location) in live_rows.into_iter().zip(locations) {
            match location {
                Some(previous) if ctx.removed_files.contains(previous.file.as_str()) => {
                    if !staging
                        .remapped_positions
                        .entry(previous.file_id)
                        .or_default()
                        .insert(previous.row)
                    {
                        return Err(Error::InvalidIndexState);
                    }
                    staging.stager.record_removed_row(previous.file_id);
                    ct.run_until_cancelled(staging.stager.push_row(
                        key,
                        added.metadata.path.clone(),
                        pos,
                    ))
                    .await
                    .ok_or(Error::Cancelled)??;
                }
                _ => {
                    // Overwritten or deleted by unreconciled revisions after base_snapshot_id.
                    new_deleted.insert(pos);
                }
            }
        }

        ct.run_until_cancelled(heartbeat.beat())
            .await
            .ok_or(Error::Cancelled)??;
    }

    if row_idx != added.metadata.num_rows {
        return Err(Error::InvalidIndexState);
    }

    if !new_deleted.is_empty() {
        let previous = ext_dv.map(|dv| {
            new_deleted |= &dv.bitmap;
            dv.metadata.clone()
        });
        staging.stage_replacement_vector(path.to_owned(), previous, new_deleted)?;
    } else if let Some(dv) = ext_dv {
        ct.run_until_cancelled(staging.record_vector(dv.metadata.clone(), &dv.bitmap))
            .await
            .ok_or(Error::Cancelled)??;
    }

    Ok(())
}

async fn reconcile_untouched_vectors(
    external_dvs: &HashMap<&str, ExternalVector<'_>>,
    added_files: &HashSet<&str>,
    reader: &IndexReader,
    staging: &mut RebaseStaging<'_>,
    heartbeat: &Heartbeat,
    ct: &CancellationToken,
) -> Result<()> {
    for (&target, ext) in external_dvs {
        if added_files.contains(target) {
            continue;
        }
        if ct.is_cancelled() {
            return Err(Error::Cancelled);
        }

        if let Some(local) = ct
            .run_until_cancelled(reader.vector(target))
            .await
            .ok_or(Error::Cancelled)??
        {
            let local_bitmap = RoaringTreemap::deserialize_from(local.bitmap.as_slice())?;
            if local_bitmap != ext.bitmap {
                let merged = &ext.bitmap | &local_bitmap;
                staging.stage_replacement_vector(
                    target.to_owned(),
                    Some(ext.metadata.clone()),
                    merged,
                )?;
                ct.run_until_cancelled(heartbeat.beat())
                    .await
                    .ok_or(Error::Cancelled)??;
                continue;
            }
        }

        ct.run_until_cancelled(staging.record_vector(ext.metadata.clone(), &ext.bitmap))
            .await
            .ok_or(Error::Cancelled)??;
        ct.run_until_cancelled(heartbeat.beat())
            .await
            .ok_or(Error::Cancelled)??;
    }

    Ok(())
}

fn expected_identifier_types(schema: &Schema, ids: &[i32]) -> Result<Vec<DataType>> {
    let arrow_schema = Arc::new(schema_to_arrow_schema(schema)?);
    let mut types = Vec::with_capacity(ids.len());

    for &id in ids {
        let mut path = Vec::new();
        let field = find_field_by_id(arrow_schema.fields(), id, &mut path)
            .ok_or(Error::InvalidIndexState)?;
        types.push(field.data_type().clone());
    }

    Ok(types)
}

async fn read_identifier_batches(
    table: &Table,
    path: &str,
    ids: &[i32],
    expected_types: &[DataType],
    heartbeat: &Heartbeat,
    ct: &CancellationToken,
) -> Result<Vec<Vec<ArrayRef>>> {
    let bytes = ct
        .run_until_cancelled(table.file_io().new_input(path)?.read())
        .await
        .ok_or(Error::Cancelled)??;
    ct.run_until_cancelled(heartbeat.beat())
        .await
        .ok_or(Error::Cancelled)??;

    let builder = ParquetRecordBatchReaderBuilder::try_new(bytes)?;
    let parquet_schema = builder.parquet_schema();

    let id_set: HashSet<i32> = ids.iter().copied().collect();
    let leaf_indices: Vec<usize> = parquet_schema
        .columns()
        .iter()
        .enumerate()
        .filter_map(|(idx, col)| {
            let info = col.self_type().get_basic_info();
            (info.has_id() && id_set.contains(&info.id())).then_some(idx)
        })
        .collect();

    if leaf_indices.len() != ids.len() {
        return Err(Error::InvalidIndexState);
    }

    let mask = ProjectionMask::leaves(parquet_schema, leaf_indices);
    let reader = builder.with_projection(mask).build()?;
    let projector = IdentifierProjector::new(&reader.schema(), ids, expected_types)?;

    let mut out = Vec::new();
    for batch in reader {
        let batch = batch?;
        out.push(projector.project(&batch)?);
    }

    Ok(out)
}

fn find_field_by_id<'a>(fields: &'a Fields, id: i32, path: &mut Vec<usize>) -> Option<&'a Field> {
    for (idx, field) in fields.iter().enumerate() {
        path.push(idx);
        if field
            .metadata()
            .get(PARQUET_FIELD_ID_META_KEY)
            .and_then(|value| value.parse::<i32>().ok())
            == Some(id)
        {
            return Some(field.as_ref());
        }
        if let DataType::Struct(children) = field.data_type()
            && let Some(found) = find_field_by_id(children, id, path)
        {
            return Some(found);
        }
        path.pop();
    }

    None
}

async fn read_vector(table: &Table, dv: &DeletionVectorMetadata) -> Result<RoaringTreemap> {
    let input = table.file_io().new_input(&dv.puffin_path)?;
    let reader = PuffinReader::new(input);
    let metadata = reader.file_metadata().await?;

    let blob_meta = metadata
        .blobs()
        .iter()
        .find(|blob| {
            blob.blob_type() == DELETION_VECTOR_V1
                && blob.offset() == dv.offset
                && blob.length() == dv.length
        })
        .ok_or(Error::InvalidIndexState)?;

    let blob = reader.blob(blob_meta).await?;
    decode_vector_blob(blob.data(), dv.cardinality)
}

fn decode_vector_blob(data: &[u8], expected_cardinality: u64) -> Result<RoaringTreemap> {
    if data.len() < DV_MIN_BLOB_LEN {
        return Err(Error::InvalidIndexState);
    }

    let payload_len = u32::from_be_bytes([data[0], data[1], data[2], data[3]]) as usize;
    let crc_offset = DV_LENGTH_LEN + payload_len;
    if payload_len < DV_MAGIC.len() || crc_offset + DV_CRC_LEN != data.len() {
        return Err(Error::InvalidIndexState);
    }

    let payload = &data[DV_LENGTH_LEN..crc_offset];
    if payload[..DV_MAGIC.len()] != DV_MAGIC {
        return Err(Error::InvalidIndexState);
    }

    let expected_crc = u32::from_be_bytes([
        data[crc_offset],
        data[crc_offset + 1],
        data[crc_offset + 2],
        data[crc_offset + 3],
    ]);
    if crc32fast::hash(payload) != expected_crc {
        return Err(Error::InvalidIndexState);
    }

    let bitmap = RoaringTreemap::deserialize_from(&payload[DV_MAGIC.len()..])?;
    if bitmap.len() != expected_cardinality {
        return Err(Error::InvalidIndexState);
    }

    Ok(bitmap)
}

fn serialize_bitmap(bitmap: &RoaringTreemap) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    bitmap.serialize_into(&mut bytes)?;
    Ok(bytes)
}
