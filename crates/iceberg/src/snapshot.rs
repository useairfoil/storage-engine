//! Iceberg snapshot preparation, ancestry inspection, and file diffing.

use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

use futures::future::try_join_all;
use iceberg::{
    Catalog, TableCommit, TableRequirement, TableUpdate,
    spec::{
        DataContentType, DataFile, DataFileFormat, FormatVersion, MAIN_BRANCH, Manifest,
        ManifestContentType, ManifestFile, ManifestListWriter, ManifestWriterBuilder, Operation,
        Snapshot, SnapshotRef, SnapshotReference, SnapshotRetention, Summary, TableMetadata,
    },
    table::Table,
    transaction::Transaction,
};
use se_common::clock::SystemClock;
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

const CONCURRENT_MANIFEST_LOADS: usize = 16;
const SUMMARY_KEYS: [&str; 5] = [
    "total-data-files",
    "total-delete-files",
    "total-records",
    "total-position-deletes",
    "total-files-size",
];

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PreparedSnapshot {
    pub updates: Vec<TableUpdate>,
    pub requirements: Vec<TableRequirement>,
}

#[derive(Debug, Clone)]
pub enum ExternalSnapshotOutcome {
    AlreadyPublished { snapshot_id: i64 },
    PureRewrite(ExternalRewrite),
    Conflict(&'static str),
}

#[derive(Debug, Clone)]
pub struct RewrittenDataFile {
    pub partition_spec_id: i32,
    pub file: DataFile,
}

#[derive(Debug, Clone)]
pub struct ExternalRewrite {
    pub base_snapshot_id: Option<i64>,
    pub target_snapshot_id: i64,
    pub target_schema_id: i32,
    pub removed_data_files: Vec<DataFile>,
    pub added_data_files: Vec<RewrittenDataFile>,
    pub removed_delete_files: Vec<DataFile>,
    pub added_delete_files: Vec<DataFile>,
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("iceberg error: {0}")]
    Iceberg(#[from] iceberg::Error),

    #[error("incompatible table state: {0}")]
    IncompatibleTable(&'static str),

    #[error("snapshot operation cancelled")]
    Cancelled,
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

type DeleteFileKey = (String, Option<i64>);

#[derive(Default)]
struct RemovedVectors<'a> {
    by_path: HashMap<&'a str, HashSet<Option<i64>>>,
}

struct LiveFiles {
    data: HashMap<String, RewrittenDataFile>,
    deletes: HashMap<DeleteFileKey, DataFile>,
}

struct FileDiff {
    removed_data: Vec<DataFile>,
    added_data: Vec<RewrittenDataFile>,
    removed_deletes: Vec<DataFile>,
    added_deletes: Vec<DataFile>,
}

enum AncestryWalk {
    AlreadyPublished(i64),
    PureReplace,
}

enum InspectionError {
    Iceberg(iceberg::Error),
    Conflict(&'static str),
    Cancelled,
}

/// Prepares a fast-append snapshot and guarded base requirements without catalog submission.
pub async fn prepare_append(
    table: &Table,
    commit_id: Uuid,
    data_files: Vec<DataFile>,
    snapshot_properties: HashMap<String, String>,
    clock: Arc<dyn SystemClock>,
    ct: CancellationToken,
) -> Result<PreparedSnapshot> {
    if ct.is_cancelled() {
        return Err(Error::Cancelled);
    }

    let metadata = table.metadata();
    if metadata.table_properties().encryption_key_id()?.is_some() {
        return Err(Error::IncompatibleTable(
            "encrypted writes are not supported",
        ));
    }

    let mut action = ct
        .run_until_cancelled(
            Transaction::new(table)
                .fast_append()
                .set_commit_uuid(commit_id)
                .set_snapshot_properties(snapshot_properties)
                .add_data_files(data_files)
                .prepare(table),
        )
        .await
        .ok_or(Error::Cancelled)??;

    let timestamp_ms = clock.now().timestamp_millis();
    let updates = action
        .take_updates()
        .into_iter()
        .map(|update| match update {
            TableUpdate::AddSnapshot { snapshot } => TableUpdate::AddSnapshot {
                snapshot: rebuild_snapshot_with_timestamp(snapshot, timestamp_ms),
            },
            other => other,
        })
        .collect();

    Ok(PreparedSnapshot {
        updates,
        requirements: base_requirements(metadata),
    })
}

/// Prepares an unpartitioned v3 upsert snapshot replacing cumulative deletion vectors.
#[allow(clippy::too_many_arguments)]
pub async fn prepare_upsert(
    table: &Table,
    commit_id: Uuid,
    data_files: Vec<DataFile>,
    added_vectors: Vec<DataFile>,
    removed_vectors: Vec<DataFile>,
    mut snapshot_properties: HashMap<String, String>,
    clock: Arc<dyn SystemClock>,
    ct: CancellationToken,
) -> Result<PreparedSnapshot> {
    if ct.is_cancelled() {
        return Err(Error::Cancelled);
    }

    let metadata = table.metadata();
    if metadata.format_version() != FormatVersion::V3
        || !metadata.default_partition_spec().is_unpartitioned()
        || metadata.table_properties().encryption_key_id()?.is_some()
    {
        return Err(Error::IncompatibleTable(
            "upserts require unencrypted, unpartitioned v3 tables",
        ));
    }

    let (mut removed, targets) =
        validate_upsert_inputs(&data_files, &added_vectors, &removed_vectors)?;

    let snapshot_id = derive_snapshot_id(metadata, commit_id);
    let sequence = metadata.next_sequence_number();
    let root = format!(
        "{}/metadata/{commit_id}",
        metadata.location().trim_end_matches('/')
    );
    let mut next_manifest_index = 0usize;

    let (mut manifests, mut totals) = match metadata.current_snapshot() {
        None => {
            let new_paths: HashSet<&str> = data_files.iter().map(DataFile::file_path).collect();
            if !removed.is_empty()
                || targets
                    .iter()
                    .any(|target| !new_paths.contains(target.as_str()))
            {
                return Err(Error::IncompatibleTable(
                    "upsert base files no longer exist",
                ));
            }
            (Vec::new(), [0u64; 5])
        }
        Some(snapshot) => {
            prepare_base_manifests(
                table,
                snapshot,
                snapshot_id,
                &root,
                &mut next_manifest_index,
                &mut removed,
                &targets,
                &data_files,
                &ct,
            )
            .await?
        }
    };

    for (files, deletes) in [(&data_files, false), (&added_vectors, true)] {
        if files.is_empty() {
            continue;
        }
        if ct.is_cancelled() {
            return Err(Error::Cancelled);
        }

        let builder = ManifestWriterBuilder::new(
            next_manifest_output(table, &root, &mut next_manifest_index)?,
            Some(snapshot_id),
            metadata.current_schema().clone(),
            metadata.default_partition_spec().as_ref().clone(),
        );
        let mut writer = if deletes {
            builder.build_v3_deletes()
        } else {
            builder.build_v3_data()
        };

        for file in files {
            writer.add_file(file.clone(), sequence)?;
            accumulate_file(&mut totals, file);
        }

        manifests.push(
            ct.run_until_cancelled(writer.write_manifest_file())
                .await
                .ok_or(Error::Cancelled)??,
        );
    }

    let manifest_list = format!("{root}-list.avro");
    let list_output = ct
        .run_until_cancelled(table.file_io().new_output(&manifest_list)?.writer())
        .await
        .ok_or(Error::Cancelled)??;
    let mut writer = ManifestListWriter::v3(
        list_output,
        snapshot_id,
        metadata.current_snapshot_id(),
        sequence,
        Some(metadata.next_row_id()),
    );
    writer.add_manifests(manifests.into_iter())?;
    let assigned_rows = writer
        .next_row_id()
        .ok_or(Error::IncompatibleTable("missing v3 row IDs"))?
        - metadata.next_row_id();
    ct.run_until_cancelled(writer.close())
        .await
        .ok_or(Error::Cancelled)??;

    for (key, value) in SUMMARY_KEYS.into_iter().zip(totals) {
        snapshot_properties.insert(key.to_owned(), value.to_string());
    }

    let snapshot = Snapshot::builder()
        .with_snapshot_id(snapshot_id)
        .with_parent_snapshot_id(metadata.current_snapshot_id())
        .with_sequence_number(sequence)
        .with_schema_id(metadata.current_schema_id())
        .with_manifest_list(manifest_list)
        .with_timestamp_ms(clock.now().timestamp_millis())
        .with_row_range(metadata.next_row_id(), assigned_rows)
        .with_summary(Summary {
            operation: Operation::Overwrite,
            additional_properties: snapshot_properties,
        })
        .build();

    Ok(PreparedSnapshot {
        updates: vec![
            TableUpdate::AddSnapshot { snapshot },
            TableUpdate::SetSnapshotRef {
                ref_name: MAIN_BRANCH.to_owned(),
                reference: SnapshotReference::new(
                    snapshot_id,
                    SnapshotRetention::branch(None, None, None),
                ),
            },
        ],
        requirements: base_requirements(metadata),
    })
}

/// Classifies snapshots between `base_snapshot_id` and head as published, pure rewrite, or conflict.
pub async fn inspect_external_snapshots(
    table: &Table,
    base_snapshot_id: Option<i64>,
    reconciliation_property: (&str, &str),
    revision_property: (&str, &str),
    ct: CancellationToken,
) -> Result<ExternalSnapshotOutcome> {
    if ct.is_cancelled() {
        return Err(Error::Cancelled);
    }

    match inspect_inner(
        table,
        base_snapshot_id,
        reconciliation_property,
        revision_property,
        &ct,
    )
    .await
    {
        Ok(outcome) => Ok(outcome),
        Err(InspectionError::Conflict(reason)) => Ok(ExternalSnapshotOutcome::Conflict(reason)),
        Err(InspectionError::Iceberg(error)) => Err(Error::Iceberg(error)),
        Err(InspectionError::Cancelled) => Err(Error::Cancelled),
    }
}

impl PreparedSnapshot {
    /// Submits the prepared snapshot updates and base requirements to the catalog once.
    pub async fn submit(&self, catalog: &dyn Catalog, table: &Table) -> Result<Table> {
        let commit = TableCommit::builder()
            .ident(table.identifier().clone())
            .requirements(self.requirements.clone())
            .updates(self.updates.clone())
            .build();

        Ok(catalog.update_table(commit).await?)
    }
}

fn base_requirements(metadata: &TableMetadata) -> Vec<TableRequirement> {
    vec![
        TableRequirement::UuidMatch {
            uuid: metadata.uuid(),
        },
        TableRequirement::RefSnapshotIdMatch {
            r#ref: MAIN_BRANCH.to_owned(),
            snapshot_id: metadata.current_snapshot_id(),
        },
        TableRequirement::CurrentSchemaIdMatch {
            current_schema_id: metadata.current_schema_id(),
        },
        TableRequirement::DefaultSpecIdMatch {
            default_spec_id: metadata.default_partition_spec_id(),
        },
    ]
}

fn validate_upsert_inputs<'a>(
    data_files: &[DataFile],
    added_vectors: &[DataFile],
    removed_vectors: &'a [DataFile],
) -> Result<(RemovedVectors<'a>, HashSet<String>)> {
    if data_files
        .iter()
        .any(|file| file.content_type() != DataContentType::Data)
    {
        return Err(Error::IncompatibleTable(
            "data files must have data content type",
        ));
    }

    let mut removed = RemovedVectors::default();
    for file in removed_vectors {
        validate_deletion_vector(file).map_err(Error::IncompatibleTable)?;
        if !removed.insert(file.file_path(), file.content_offset()) {
            return Err(Error::IncompatibleTable(
                "duplicate removed deletion vector",
            ));
        }
    }

    let mut targets = HashSet::with_capacity(added_vectors.len());
    for file in added_vectors {
        let target = validate_deletion_vector(file).map_err(Error::IncompatibleTable)?;
        if !targets.insert(target) {
            return Err(Error::IncompatibleTable(
                "multiple deletion vectors target the same data file",
            ));
        }
    }

    Ok((removed, targets))
}

fn validate_deletion_vector(file: &DataFile) -> std::result::Result<String, &'static str> {
    match file.content_type() {
        DataContentType::PositionDeletes => {}
        DataContentType::EqualityDeletes => {
            return Err("equality delete files are not supported");
        }
        DataContentType::Data => {
            return Err("unsupported delete file format");
        }
    }

    if file.file_format() != DataFileFormat::Puffin {
        return Err("unsupported delete file format");
    }

    if file.content_offset().is_none() || file.content_size_in_bytes().is_none() {
        return Err("deletion vector is missing required metadata");
    }

    file.referenced_data_file()
        .ok_or("deletion vector is missing referenced data file")
}

#[allow(clippy::too_many_arguments)]
async fn prepare_base_manifests(
    table: &Table,
    snapshot: &SnapshotRef,
    snapshot_id: i64,
    root: &str,
    next_manifest_index: &mut usize,
    removed: &mut RemovedVectors<'_>,
    targets: &HashSet<String>,
    data_files: &[DataFile],
    ct: &CancellationToken,
) -> Result<(Vec<ManifestFile>, [u64; 5])> {
    let mut manifests = ct
        .run_until_cancelled(live_manifest_entries(table, snapshot))
        .await
        .ok_or(Error::Cancelled)??;
    let mut removed_totals = [0u64; 5];

    if !removed.is_empty() || !targets.is_empty() {
        let delete_indices: Vec<usize> = (0..manifests.len())
            .rev()
            .filter(|&idx| manifests[idx].content == ManifestContentType::Deletes)
            .collect();

        for chunk in delete_indices.chunks(CONCURRENT_MANIFEST_LOADS) {
            if removed.is_empty() && targets.is_empty() {
                break;
            }

            let loaded = ct
                .run_until_cancelled(try_join_all(
                    chunk
                        .iter()
                        .map(|&idx| table.manifest_reader().read(&manifests[idx])),
                ))
                .await
                .ok_or(Error::Cancelled)??;

            for (&idx, entries) in chunk.iter().zip(&loaded) {
                if inspect_delete_manifest(entries, removed, targets)? {
                    manifests[idx] = ct
                        .run_until_cancelled(rewrite_delete_manifest(
                            table,
                            snapshot_id,
                            root,
                            next_manifest_index,
                            entries,
                            removed,
                            &mut removed_totals,
                        ))
                        .await
                        .ok_or(Error::Cancelled)??;
                }
            }
        }

        if !removed.is_empty() {
            return Err(Error::IncompatibleTable(
                "upsert base files no longer exist",
            ));
        }
    }

    if let Some(totals) =
        parse_summary_totals(snapshot).and_then(|base| checked_sub_totals(base, removed_totals))
    {
        return Ok((manifests, totals));
    }

    let totals = recompute_totals_and_validate(table, &manifests, targets, data_files, ct).await?;
    Ok((manifests, totals))
}

async fn live_manifest_entries(
    table: &Table,
    snapshot: &SnapshotRef,
) -> iceberg::Result<Vec<ManifestFile>> {
    let list = table.manifest_list_reader(snapshot).load().await?;

    Ok(list
        .consume_entries()
        .into_iter()
        .filter(|manifest| manifest.has_added_files() || manifest.has_existing_files())
        .collect())
}

async fn load_manifests_concurrently<'a>(
    table: &Table,
    manifests: &'a [ManifestFile],
    ct: &CancellationToken,
) -> Result<Vec<(&'a ManifestFile, Manifest)>> {
    let mut out = Vec::with_capacity(manifests.len());

    for chunk in manifests.chunks(CONCURRENT_MANIFEST_LOADS) {
        let loaded = ct
            .run_until_cancelled(try_join_all(
                chunk
                    .iter()
                    .map(|manifest| table.manifest_reader().read(manifest)),
            ))
            .await
            .ok_or(Error::Cancelled)??;
        out.extend(chunk.iter().zip(loaded));
    }

    Ok(out)
}

fn inspect_delete_manifest(
    entries: &Manifest,
    removed: &RemovedVectors<'_>,
    targets: &HashSet<String>,
) -> Result<bool> {
    let mut replace = false;

    for entry in entries.entries().iter().filter(|entry| entry.is_alive()) {
        let file = &entry.data_file;
        if removed.contains(file.file_path(), file.content_offset()) {
            replace = true;
            continue;
        }

        let target = validate_deletion_vector(file).map_err(Error::IncompatibleTable)?;
        if targets.contains(&target) {
            return Err(Error::IncompatibleTable(
                "existing vector differs from the materialized base",
            ));
        }
    }

    Ok(replace)
}

async fn rewrite_delete_manifest(
    table: &Table,
    snapshot_id: i64,
    root: &str,
    next_manifest_index: &mut usize,
    entries: &Manifest,
    removed: &mut RemovedVectors<'_>,
    removed_totals: &mut [u64; 5],
) -> Result<ManifestFile> {
    let metadata = table.metadata();
    let mut writer = ManifestWriterBuilder::new(
        next_manifest_output(table, root, next_manifest_index)?,
        Some(snapshot_id),
        metadata.current_schema().clone(),
        metadata.default_partition_spec().as_ref().clone(),
    )
    .build_v3_deletes();

    for entry in entries.entries().iter().filter(|entry| entry.is_alive()) {
        let file = &entry.data_file;
        let data_sequence = entry
            .sequence_number
            .ok_or(Error::IncompatibleTable("missing data sequence"))?;

        if removed.remove(file.file_path(), file.content_offset()) {
            accumulate_file(removed_totals, file);
            writer.add_delete_file(file.clone(), data_sequence, entry.file_sequence_number)?;
        } else {
            writer.add_existing_file(
                file.clone(),
                entry
                    .snapshot_id
                    .ok_or(Error::IncompatibleTable("missing snapshot ID"))?,
                data_sequence,
                entry.file_sequence_number,
            )?;
        }
    }

    Ok(writer.write_manifest_file().await?)
}

async fn recompute_totals_and_validate(
    table: &Table,
    manifests: &[ManifestFile],
    targets: &HashSet<String>,
    data_files: &[DataFile],
    ct: &CancellationToken,
) -> Result<[u64; 5]> {
    let mut totals = [0u64; 5];
    let mut missing_targets: HashSet<&str> = targets.iter().map(String::as_str).collect();
    for file in data_files {
        missing_targets.remove(file.file_path());
    }

    let empty_removed = RemovedVectors::default();
    for (manifest, entries) in load_manifests_concurrently(table, manifests, ct).await? {
        if manifest.content == ManifestContentType::Deletes {
            inspect_delete_manifest(&entries, &empty_removed, targets)?;
        }

        for entry in entries.entries().iter().filter(|entry| entry.is_alive()) {
            let file = &entry.data_file;
            if file.content_type() == DataContentType::Data {
                missing_targets.remove(file.file_path());
            }
            accumulate_file(&mut totals, file);
        }
    }

    if !missing_targets.is_empty() {
        return Err(Error::IncompatibleTable(
            "upsert base files no longer exist",
        ));
    }

    Ok(totals)
}

fn derive_snapshot_id(metadata: &TableMetadata, token: Uuid) -> i64 {
    let (high, low) = token.as_u64_pair();
    let mut id = ((high ^ low) as i64) & i64::MAX;
    if id == 0 {
        id = 1;
    }
    while metadata.snapshot_by_id(id).is_some() {
        id = id.wrapping_add(1) & i64::MAX;
        if id == 0 {
            id = 1;
        }
    }
    id
}

fn next_manifest_output(
    table: &Table,
    root: &str,
    next_manifest_index: &mut usize,
) -> Result<iceberg::io::OutputFile> {
    let index = *next_manifest_index;
    *next_manifest_index += 1;
    Ok(table.file_io().new_output(format!("{root}-{index}.avro"))?)
}

fn parse_summary_totals(snapshot: &Snapshot) -> Option<[u64; 5]> {
    let props = &snapshot.summary().additional_properties;
    let mut totals = [0u64; 5];
    for (slot, key) in totals.iter_mut().zip(SUMMARY_KEYS) {
        *slot = props.get(key)?.parse::<u64>().ok()?;
    }
    Some(totals)
}

fn checked_sub_totals(base: [u64; 5], removed: [u64; 5]) -> Option<[u64; 5]> {
    let mut out = [0u64; 5];
    for ((slot, lhs), rhs) in out.iter_mut().zip(base).zip(removed) {
        *slot = lhs.checked_sub(rhs)?;
    }
    Some(out)
}

fn accumulate_file(totals: &mut [u64; 5], file: &DataFile) {
    let values = if file.content_type() == DataContentType::Data {
        [1, 0, file.record_count(), 0, file.file_size_in_bytes()]
    } else {
        [0, 1, 0, file.record_count(), file.file_size_in_bytes()]
    };
    for (total, value) in totals.iter_mut().zip(values) {
        *total += value;
    }
}

fn rebuild_snapshot_with_timestamp(snapshot: Snapshot, timestamp_ms: i64) -> Snapshot {
    let summary = snapshot.summary().clone();
    let manifest_list = snapshot.manifest_list().to_owned();
    let builder = Snapshot::builder()
        .with_snapshot_id(snapshot.snapshot_id())
        .with_parent_snapshot_id(snapshot.parent_snapshot_id())
        .with_sequence_number(snapshot.sequence_number())
        .schema_id_opt(snapshot.schema_id())
        .with_manifest_list(manifest_list)
        .with_timestamp_ms(timestamp_ms)
        .with_summary(summary);

    match (snapshot.first_row_id(), snapshot.added_rows_count()) {
        (Some(first_row_id), Some(added_rows)) => {
            builder.with_row_range(first_row_id, added_rows).build()
        }
        _ => builder.build(),
    }
}

async fn inspect_inner(
    table: &Table,
    base_snapshot_id: Option<i64>,
    reconciliation_property: (&str, &str),
    revision_property: (&str, &str),
    ct: &CancellationToken,
) -> std::result::Result<ExternalSnapshotOutcome, InspectionError> {
    let metadata = table.metadata();
    let head = metadata
        .current_snapshot()
        .ok_or(InspectionError::Conflict("main snapshot is missing"))?;

    if Some(head.snapshot_id()) == base_snapshot_id {
        return Err(InspectionError::Conflict("main snapshot did not advance"));
    }

    if let AncestryWalk::AlreadyPublished(snapshot_id) = walk_ancestry(
        metadata,
        head.snapshot_id(),
        base_snapshot_id,
        reconciliation_property,
        revision_property,
    )? {
        return Ok(ExternalSnapshotOutcome::AlreadyPublished { snapshot_id });
    }

    let base_files = match base_snapshot_id {
        Some(base_id) => {
            let base = metadata
                .snapshot_by_id(base_id)
                .ok_or(InspectionError::Conflict(
                    "base snapshot metadata is missing",
                ))?;
            load_live_files(table, base, ct).await?
        }
        None => LiveFiles {
            data: HashMap::new(),
            deletes: HashMap::new(),
        },
    };
    let head_files = load_live_files(table, head, ct).await?;

    validate_head_vectors(&head_files)?;

    let diff = diff_live_files(base_files, head_files);
    validate_rewrite_diff(&diff)?;

    Ok(ExternalSnapshotOutcome::PureRewrite(ExternalRewrite {
        base_snapshot_id,
        target_snapshot_id: head.snapshot_id(),
        target_schema_id: head
            .schema_id()
            .unwrap_or_else(|| metadata.current_schema_id()),
        removed_data_files: diff.removed_data,
        added_data_files: diff.added_data,
        removed_delete_files: diff.removed_deletes,
        added_delete_files: diff.added_deletes,
    }))
}

fn walk_ancestry(
    metadata: &TableMetadata,
    head_id: i64,
    base_snapshot_id: Option<i64>,
    reconciliation_property: (&str, &str),
    revision_property: (&str, &str),
) -> std::result::Result<AncestryWalk, InspectionError> {
    let mut seen = HashSet::new();
    let mut current_id = Some(head_id);
    let mut non_replace_seen = false;

    while let Some(id) = current_id {
        if !seen.insert(id) {
            return Err(InspectionError::Conflict(
                "cycle detected in snapshot ancestry",
            ));
        }

        let snapshot = metadata
            .snapshot_by_id(id)
            .ok_or(InspectionError::Conflict("missing snapshot in ancestry"))?;

        if matches_properties(snapshot, reconciliation_property, revision_property) {
            return Ok(AncestryWalk::AlreadyPublished(snapshot.snapshot_id()));
        }

        if snapshot.summary().operation != Operation::Replace {
            non_replace_seen = true;
        }

        let parent = snapshot.parent_snapshot_id();
        if parent == base_snapshot_id {
            if non_replace_seen {
                return Err(InspectionError::Conflict(
                    "external snapshot modified table data",
                ));
            }
            return Ok(AncestryWalk::PureReplace);
        }

        current_id = parent;
    }

    Err(InspectionError::Conflict(
        "base snapshot not found in current ancestry",
    ))
}

fn matches_properties(
    snapshot: &SnapshotRef,
    reconciliation_property: (&str, &str),
    revision_property: (&str, &str),
) -> bool {
    let props = &snapshot.summary().additional_properties;

    props.get(reconciliation_property.0).map(String::as_str) == Some(reconciliation_property.1)
        && props.get(revision_property.0).map(String::as_str) == Some(revision_property.1)
}

async fn load_live_files(
    table: &Table,
    snapshot: &SnapshotRef,
    ct: &CancellationToken,
) -> std::result::Result<LiveFiles, InspectionError> {
    let mut data = HashMap::new();
    let mut deletes = HashMap::new();

    let manifests = ct
        .run_until_cancelled(live_manifest_entries(table, snapshot))
        .await
        .ok_or(InspectionError::Cancelled)??;
    for (manifest, entries) in load_manifests_concurrently(table, &manifests, ct)
        .await
        .map_err(|err| match err {
            Error::Cancelled => InspectionError::Cancelled,
            Error::Iceberg(err) => InspectionError::Iceberg(err),
            Error::IncompatibleTable(reason) => InspectionError::Conflict(reason),
        })?
    {
        for entry in entries.entries().iter().filter(|entry| entry.is_alive()) {
            let file = &entry.data_file;

            match file.content_type() {
                DataContentType::Data => {
                    data.insert(
                        file.file_path().to_owned(),
                        RewrittenDataFile {
                            partition_spec_id: manifest.partition_spec_id,
                            file: file.clone(),
                        },
                    );
                }
                DataContentType::PositionDeletes | DataContentType::EqualityDeletes => {
                    validate_deletion_vector(file).map_err(InspectionError::Conflict)?;
                    deletes.insert(
                        (file.file_path().to_owned(), file.content_offset()),
                        file.clone(),
                    );
                }
            }
        }
    }

    Ok(LiveFiles { data, deletes })
}

fn validate_head_vectors(head: &LiveFiles) -> std::result::Result<(), InspectionError> {
    let mut targets = HashSet::with_capacity(head.deletes.len());

    for file in head.deletes.values() {
        let target = validate_deletion_vector(file).map_err(InspectionError::Conflict)?;

        if !head.data.contains_key(&target) {
            return Err(InspectionError::Conflict(
                "deletion vector references a non-live data file",
            ));
        }

        if !targets.insert(target) {
            return Err(InspectionError::Conflict(
                "multiple deletion vectors target the same data file",
            ));
        }
    }

    Ok(())
}

fn diff_live_files(base: LiveFiles, head: LiveFiles) -> FileDiff {
    let mut removed_data: Vec<DataFile> = base
        .data
        .iter()
        .filter(|(path, _)| !head.data.contains_key(*path))
        .map(|(_, entry)| entry.file.clone())
        .collect();
    removed_data.sort_by(|a, b| a.file_path().cmp(b.file_path()));

    let mut added_data: Vec<RewrittenDataFile> = head
        .data
        .into_iter()
        .filter(|(path, _)| !base.data.contains_key(path))
        .map(|(_, entry)| entry)
        .collect();
    added_data.sort_by(|a, b| a.file.file_path().cmp(b.file.file_path()));

    let mut removed_deletes: Vec<DataFile> = base
        .deletes
        .iter()
        .filter(|(key, _)| !head.deletes.contains_key(*key))
        .map(|(_, file)| file.clone())
        .collect();
    sort_delete_files(&mut removed_deletes);

    let mut added_deletes: Vec<DataFile> = head
        .deletes
        .into_iter()
        .filter(|(key, _)| !base.deletes.contains_key(key))
        .map(|(_, file)| file)
        .collect();
    sort_delete_files(&mut added_deletes);

    FileDiff {
        removed_data,
        added_data,
        removed_deletes,
        added_deletes,
    }
}

fn validate_rewrite_diff(diff: &FileDiff) -> std::result::Result<(), InspectionError> {
    if diff.removed_data.is_empty() && !diff.added_data.is_empty() {
        return Err(InspectionError::Conflict(
            "external replace added data files without removing any",
        ));
    }

    let removed_data_paths: HashSet<&str> =
        diff.removed_data.iter().map(DataFile::file_path).collect();
    let added_delete_targets: HashSet<String> = diff
        .added_deletes
        .iter()
        .filter_map(DataFile::referenced_data_file)
        .collect();

    for dv in &diff.removed_deletes {
        let target = dv.referenced_data_file().ok_or(InspectionError::Conflict(
            "removed deletion vector is missing referenced data file",
        ))?;

        if !removed_data_paths.contains(target.as_str()) && !added_delete_targets.contains(&target)
        {
            return Err(InspectionError::Conflict(
                "external replace removed a deletion vector on an untouched data file",
            ));
        }
    }

    Ok(())
}

fn sort_delete_files(files: &mut [DataFile]) {
    files.sort_by(|a, b| {
        a.file_path()
            .cmp(b.file_path())
            .then_with(|| a.content_offset().cmp(&b.content_offset()))
    });
}

impl<'a> RemovedVectors<'a> {
    fn insert(&mut self, path: &'a str, offset: Option<i64>) -> bool {
        self.by_path.entry(path).or_default().insert(offset)
    }

    fn contains(&self, path: &str, offset: Option<i64>) -> bool {
        self.by_path
            .get(path)
            .is_some_and(|offsets| offsets.contains(&offset))
    }

    fn remove(&mut self, path: &str, offset: Option<i64>) -> bool {
        let Some(offsets) = self.by_path.get_mut(path) else {
            return false;
        };
        let removed = offsets.remove(&offset);
        if offsets.is_empty() {
            self.by_path.remove(path);
        }
        removed
    }

    fn is_empty(&self) -> bool {
        self.by_path.is_empty()
    }
}

impl From<iceberg::Error> for InspectionError {
    fn from(error: iceberg::Error) -> Self {
        Self::Iceberg(error)
    }
}
