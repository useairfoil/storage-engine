use std::collections::{BTreeMap, HashMap};

use iceberg::{
    TableRequirement,
    spec::{
        DataContentType, DataFile, DataFileBuilder, DataFileFormat, Datum, PrimitiveLiteral,
        PrimitiveType, Schema, Struct, TableMetadata,
    },
    table::Table,
    transaction::Transaction,
};
use se_common::id::IdGenerator;
use se_iceberg::{
    publication::prepare_upsert,
    rewrite::ExternalRewrite,
    schema::{SchemaExt, TableMode},
};
use se_metadata_client::{
    DataFileMetadata, DeletionVectorMetadata, ExternalDataFile, Heartbeat, PreparedCommit,
    RECONCILIATION_ID_PROPERTY, REVISION_PROPERTY, RebaseRequest, ReconciliationPlan,
    VersionedDataFile, VersionedDeletionVector,
};

use crate::{Error, Result};

const CONVERSION_BATCH_SIZE: usize = 128;

/// Prepares file changes against the planned base without submitting or rebasing them.
pub async fn prepare_reconciliation(
    table: &Table,
    plan: &ReconciliationPlan,
    files: &[VersionedDataFile],
    added_vectors: &[VersionedDeletionVector],
    removed_vectors: &[VersionedDeletionVector],
    heartbeat: &Heartbeat,
) -> Result<PreparedCommit> {
    let metadata = table.metadata();
    if metadata.current_snapshot_id() != plan.base_snapshot_id {
        return Err(Error::InvalidReconciliation("base snapshot changed".into()));
    }
    if plan.target_revision <= plan.base_revision {
        return Err(Error::InvalidReconciliation("revision must advance".into()));
    }

    let mut data_files = Vec::with_capacity(files.len());
    for chunk in files.chunks(CONVERSION_BATCH_SIZE) {
        for file in chunk {
            if file.added_revision <= plan.base_revision
                || file.added_revision > plan.target_revision
                || file
                    .removed_revision
                    .is_some_and(|revision| revision <= plan.target_revision)
            {
                return Err(Error::InvalidReconciliation(
                    "file is not an append in the planned range".into(),
                ));
            }
            data_files.push(convert_data_file(metadata, file)?);
        }
        heartbeat.beat().await.map_err(Error::Heartbeat)?;
    }

    let properties = HashMap::from([
        (RECONCILIATION_ID_PROPERTY.into(), plan.id.to_string()),
        (REVISION_PROPERTY.into(), plan.target_revision.to_string()),
    ]);
    // Isolate artifacts from concurrent/expired preparations of the same logical plan.
    let artifact_id = rand::rng().gen_uuid();
    let (updates, mut requirements) = if added_vectors.is_empty() && removed_vectors.is_empty() {
        let mut commit = Transaction::new(table)
            .fast_append()
            .set_commit_uuid(artifact_id)
            .set_snapshot_properties(properties)
            .add_data_files(data_files)
            .prepare(table)
            .await?;
        (commit.take_updates(), commit.take_requirements())
    } else {
        let mut vectors = [Vec::new(), Vec::new()];
        for (index, changes) in [added_vectors, removed_vectors].into_iter().enumerate() {
            for chunk in changes.chunks(CONVERSION_BATCH_SIZE) {
                for vector in chunk {
                    let valid = if index == 0 {
                        vector.added_revision > plan.base_revision
                            && vector.added_revision <= plan.target_revision
                            && vector
                                .removed_revision
                                .is_none_or(|revision| revision > plan.target_revision)
                    } else {
                        vector.added_revision <= plan.base_revision
                            && vector.removed_revision.is_some_and(|revision| {
                                revision > plan.base_revision && revision <= plan.target_revision
                            })
                    };
                    if !valid {
                        return Err(Error::InvalidReconciliation(
                            "vector is not a change in the planned range".into(),
                        ));
                    }
                    vectors[index].push(convert_deletion_vector(metadata, vector)?);
                }
                heartbeat.beat().await.map_err(Error::Heartbeat)?;
            }
        }
        let [added, removed] = vectors;
        let commit = prepare_upsert(table, artifact_id, data_files, added, removed, properties)
            .await
            .map_err(|error| Error::InvalidReconciliation(error.to_string()))?;
        (
            commit.updates,
            vec![
                TableRequirement::UuidMatch {
                    uuid: metadata.uuid(),
                },
                TableRequirement::RefSnapshotIdMatch {
                    r#ref: "main".into(),
                    snapshot_id: plan.base_snapshot_id,
                },
            ],
        )
    };
    heartbeat.beat().await.map_err(Error::Heartbeat)?;

    requirements.extend([
        TableRequirement::CurrentSchemaIdMatch {
            current_schema_id: metadata.current_schema_id(),
        },
        TableRequirement::DefaultSpecIdMatch {
            default_spec_id: metadata.default_partition_spec_id(),
        },
    ]);
    Ok(PreparedCommit {
        updates,
        requirements,
    })
}

/// Converts a verified external Iceberg rewrite into a metadata rebase request.
pub fn build_rebase_request(table: &Table, rewrite: ExternalRewrite) -> Result<RebaseRequest> {
    let metadata = table.metadata();
    let schema = metadata
        .schema_by_id(rewrite.target_schema_id)
        .unwrap_or_else(|| metadata.current_schema());

    let requires_index_rebase = schema.table_mode() == TableMode::Upsert
        && (!rewrite.removed_data_files.is_empty()
            || !rewrite.removed_delete_files.is_empty()
            || !rewrite.added_delete_files.is_empty());

    let removed_data_files = rewrite
        .removed_data_files
        .iter()
        .map(|file| file.file_path().to_owned())
        .collect();
    let added_data_files = rewrite
        .added_data_files
        .iter()
        .map(|entry| {
            Ok(ExternalDataFile {
                metadata: extract_data_file_metadata(
                    metadata,
                    schema,
                    entry.partition_spec_id,
                    &entry.file,
                )?,
                schema_id: rewrite.target_schema_id,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let removed_delete_files = rewrite
        .removed_delete_files
        .iter()
        .map(extract_deletion_vector_metadata)
        .collect::<Result<Vec<_>>>()?;
    let added_delete_files = rewrite
        .added_delete_files
        .iter()
        .map(extract_deletion_vector_metadata)
        .collect::<Result<Vec<_>>>()?;

    Ok(RebaseRequest {
        base_snapshot_id: rewrite.base_snapshot_id,
        target_snapshot_id: rewrite.target_snapshot_id,
        target_schema_id: rewrite.target_schema_id,
        requires_index_rebase,
        removed_data_files,
        added_data_files,
        removed_delete_files,
        added_delete_files,
    })
}

fn extract_data_file_metadata(
    metadata: &TableMetadata,
    schema: &Schema,
    partition_spec_id: i32,
    file: &DataFile,
) -> Result<DataFileMetadata> {
    let spec = metadata
        .partition_spec_by_id(partition_spec_id)
        .ok_or_else(|| {
            Error::InvalidReconciliation(format!("partition spec {partition_spec_id} not found"))
        })?;
    let partition_type = spec.partition_type(schema)?;
    let partition = partition_type
        .fields()
        .iter()
        .zip(file.partition().fields().iter())
        .map(|(field, value)| {
            let encoded = value
                .as_ref()
                .map(|literal| {
                    let primitive = field.field_type.as_primitive_type().ok_or_else(|| {
                        Error::InvalidReconciliation("partition type is not primitive".into())
                    })?;
                    let prim_lit = literal.as_primitive_literal().ok_or_else(|| {
                        Error::InvalidReconciliation("partition literal is not primitive".into())
                    })?;
                    encode_primitive_literal(primitive, &prim_lit)
                })
                .transpose()?;
            Ok((field.id, encoded))
        })
        .collect::<Result<BTreeMap<_, _>>>()?;

    Ok(DataFileMetadata {
        path: file.file_path().to_owned(),
        format: file.file_format(),
        size: file.file_size_in_bytes(),
        num_rows: file.record_count(),
        partition_spec_id,
        partition,
        sort_order_id: file.sort_order_id().map(i64::from),
        column_sizes: copy_u64_map(file.column_sizes()),
        value_counts: copy_u64_map(file.value_counts()),
        null_value_counts: copy_u64_map(file.null_value_counts()),
        nan_value_counts: copy_u64_map(file.nan_value_counts()),
        lower_bounds: encode_bounds(file.lower_bounds())?,
        upper_bounds: encode_bounds(file.upper_bounds())?,
    })
}

fn copy_u64_map(map: &HashMap<i32, u64>) -> BTreeMap<i32, u64> {
    map.iter().map(|(&id, &value)| (id, value)).collect()
}

fn encode_bounds(bounds: &HashMap<i32, Datum>) -> Result<BTreeMap<i32, Vec<u8>>> {
    bounds
        .iter()
        .map(|(&id, value)| Ok((id, value.to_bytes()?.into_vec())))
        .collect()
}

fn extract_deletion_vector_metadata(file: &DataFile) -> Result<DeletionVectorMetadata> {
    let target_file = file
        .referenced_data_file()
        .ok_or_else(|| Error::InvalidReconciliation("vector missing referenced data file".into()))?;
    let offset = file
        .content_offset()
        .and_then(|value| u64::try_from(value).ok())
        .ok_or_else(|| Error::InvalidReconciliation("vector missing valid offset".into()))?;
    let length = file
        .content_size_in_bytes()
        .and_then(|value| u64::try_from(value).ok())
        .ok_or_else(|| Error::InvalidReconciliation("vector missing valid length".into()))?;

    Ok(DeletionVectorMetadata {
        puffin_path: file.file_path().to_owned(),
        target_file,
        cardinality: file.record_count(),
        file_size: file.file_size_in_bytes(),
        offset,
        length,
    })
}

fn encode_primitive_literal(
    primitive: &PrimitiveType,
    literal: &PrimitiveLiteral,
) -> Result<Vec<u8>> {
    let bytes = match literal {
        PrimitiveLiteral::Boolean(value) => vec![u8::from(*value)],
        PrimitiveLiteral::Int(value) => value.to_le_bytes().to_vec(),
        PrimitiveLiteral::Long(value) => value.to_le_bytes().to_vec(),
        PrimitiveLiteral::Float(value) => value.0.to_le_bytes().to_vec(),
        PrimitiveLiteral::Double(value) => value.0.to_le_bytes().to_vec(),
        PrimitiveLiteral::String(value) => value.as_bytes().to_vec(),
        PrimitiveLiteral::UInt128(value) => value.to_be_bytes().to_vec(),
        PrimitiveLiteral::Binary(value) => value.clone(),
        PrimitiveLiteral::Int128(value) => {
            Datum::try_from_bytes(&value.to_be_bytes(), primitive.clone())?
                .to_bytes()?
                .into_vec()
        }
        PrimitiveLiteral::AboveMax | PrimitiveLiteral::BelowMin => {
            return Err(Error::InvalidReconciliation(
                "unsupported unbounded partition literal".into(),
            ));
        }
    };
    Ok(bytes)
}

fn convert_deletion_vector(
    metadata: &TableMetadata,
    vector: &VersionedDeletionVector,
) -> Result<DataFile> {
    let vector = &vector.metadata;
    DataFileBuilder::default()
        .content(DataContentType::PositionDeletes)
        .file_path(vector.puffin_path.clone())
        .file_format(DataFileFormat::Puffin)
        .partition(Struct::empty())
        .partition_spec_id(metadata.default_partition_spec_id())
        .record_count(vector.cardinality)
        .file_size_in_bytes(vector.file_size)
        .referenced_data_file(Some(vector.target_file.clone()))
        .content_offset(Some(i64::try_from(vector.offset).map_err(|_| {
            Error::InvalidReconciliation("vector offset exceeds i64".into())
        })?))
        .content_size_in_bytes(Some(i64::try_from(vector.length).map_err(|_| {
            Error::InvalidReconciliation("vector length exceeds i64".into())
        })?))
        .build()
        .map_err(|error| Error::InvalidReconciliation(error.to_string()))
}

fn convert_data_file(metadata: &TableMetadata, file: &VersionedDataFile) -> Result<DataFile> {
    let schema = metadata.schema_by_id(file.schema_id).ok_or_else(|| {
        Error::InvalidReconciliation(format!("schema {} not found", file.schema_id))
    })?;
    let file = &file.metadata;
    let spec = metadata
        .partition_spec_by_id(file.partition_spec_id)
        .ok_or_else(|| {
            Error::InvalidReconciliation(format!(
                "partition spec {} not found",
                file.partition_spec_id
            ))
        })?;
    // Fast append currently writes one manifest using the table's default spec.
    if file.partition_spec_id != metadata.default_partition_spec_id() {
        return Err(Error::InvalidReconciliation(
            "fast append requires the default partition spec".into(),
        ));
    }
    let partition_type = spec.partition_type(schema)?;
    if file.partition.len() != partition_type.fields().len() {
        return Err(Error::InvalidReconciliation(
            "partition fields do not match recorded spec".into(),
        ));
    }
    let partition = partition_type
        .fields()
        .iter()
        .map(|field| {
            let bytes = file.partition.get(&field.id).ok_or_else(|| {
                Error::InvalidReconciliation(format!("partition field {} missing", field.id))
            })?;
            bytes
                .as_ref()
                .map(|bytes| {
                    let primitive = field.field_type.as_primitive_type().ok_or_else(|| {
                        Error::InvalidReconciliation("partition type is not primitive".into())
                    })?;
                    Ok(Datum::try_from_bytes(bytes, primitive.clone())?.into())
                })
                .transpose()
        })
        .collect::<Result<Struct>>()?;

    let mut builder = DataFileBuilder::default();
    builder
        .content(DataContentType::Data)
        .file_path(file.path.clone())
        .file_format(file.format)
        .record_count(file.num_rows)
        .file_size_in_bytes(file.size)
        .partition_spec_id(file.partition_spec_id)
        .partition(partition)
        .column_sizes(
            file.column_sizes
                .iter()
                .map(|(&id, &value)| (id, value))
                .collect(),
        )
        .value_counts(
            file.value_counts
                .iter()
                .map(|(&id, &value)| (id, value))
                .collect(),
        )
        .null_value_counts(
            file.null_value_counts
                .iter()
                .map(|(&id, &value)| (id, value))
                .collect(),
        )
        .nan_value_counts(
            file.nan_value_counts
                .iter()
                .map(|(&id, &value)| (id, value))
                .collect(),
        )
        .lower_bounds(decode_bounds(schema, &file.lower_bounds)?)
        .upper_bounds(decode_bounds(schema, &file.upper_bounds)?);
    if let Some(id) = file.sort_order_id {
        builder.sort_order_id(
            i32::try_from(id)
                .map_err(|_| Error::InvalidReconciliation("sort order ID exceeds i32".into()))?,
        );
    }
    builder
        .build()
        .map_err(|error| Error::InvalidReconciliation(error.to_string()))
}

fn decode_bounds(schema: &Schema, bounds: &BTreeMap<i32, Vec<u8>>) -> Result<HashMap<i32, Datum>> {
    bounds
        .iter()
        .map(|(&id, bytes)| {
            let primitive = schema
                .field_by_id(id)
                .and_then(|field| field.field_type.as_primitive_type())
                .ok_or_else(|| {
                    Error::InvalidReconciliation(format!(
                        "bound field {id} is not primitive in recorded schema"
                    ))
                })?;
            Ok((id, Datum::try_from_bytes(bytes, primitive.clone())?))
        })
        .collect()
}
