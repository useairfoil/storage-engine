//! Inspection and file diffing of external Iceberg snapshot rewrites.

use std::collections::{HashMap, HashSet};

use iceberg::{
    spec::{DataContentType, DataFile, DataFileFormat, Operation, SnapshotRef, TableMetadata},
    table::Table,
};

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

type DeleteFileKey = (String, Option<i64>);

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
}

/// Classifies external snapshots between `base_snapshot_id` and head as published, rewrite, or conflict.
pub async fn inspect_external_snapshots(
    table: &Table,
    base_snapshot_id: Option<i64>,
    reconciliation_property: (&str, &str),
    revision_property: (&str, &str),
) -> iceberg::Result<ExternalSnapshotOutcome> {
    match inspect_inner(table, base_snapshot_id, reconciliation_property, revision_property).await {
        Ok(outcome) => Ok(outcome),
        Err(InspectionError::Conflict(reason)) => Ok(ExternalSnapshotOutcome::Conflict(reason)),
        Err(InspectionError::Iceberg(error)) => Err(error),
    }
}

impl From<iceberg::Error> for InspectionError {
    fn from(error: iceberg::Error) -> Self {
        Self::Iceberg(error)
    }
}

async fn inspect_inner(
    table: &Table,
    base_snapshot_id: Option<i64>,
    reconciliation_property: (&str, &str),
    revision_property: (&str, &str),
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
                .ok_or(InspectionError::Conflict("base snapshot metadata is missing"))?;
            load_live_files(table, base).await?
        }
        None => LiveFiles {
            data: HashMap::new(),
            deletes: HashMap::new(),
        },
    };
    let head_files = load_live_files(table, head).await?;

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
            return Err(InspectionError::Conflict("cycle detected in snapshot ancestry"));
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
                return Err(InspectionError::Conflict("external snapshot modified table data"));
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
) -> std::result::Result<LiveFiles, InspectionError> {
    let mut data = HashMap::new();
    let mut deletes = HashMap::new();

    let list = table.manifest_list_reader(snapshot).load().await?;
    for manifest in list.entries() {
        let entries = manifest.load_manifest(table.file_io()).await?;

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
                DataContentType::PositionDeletes => {
                    if file.file_format() != DataFileFormat::Puffin {
                        return Err(InspectionError::Conflict(
                            "unsupported external delete file format",
                        ));
                    }
                    if file.referenced_data_file().is_none()
                        || file.content_offset().is_none()
                        || file.content_size_in_bytes().is_none()
                    {
                        return Err(InspectionError::Conflict(
                            "external deletion vector is missing required metadata",
                        ));
                    }

                    deletes.insert(
                        (file.file_path().to_owned(), file.content_offset()),
                        file.clone(),
                    );
                }
                DataContentType::EqualityDeletes => {
                    return Err(InspectionError::Conflict(
                        "external equality delete files are not supported",
                    ));
                }
            }
        }
    }

    Ok(LiveFiles { data, deletes })
}

fn validate_head_vectors(head: &LiveFiles) -> std::result::Result<(), InspectionError> {
    let mut targets = HashSet::with_capacity(head.deletes.len());

    for file in head.deletes.values() {
        let target = file.referenced_data_file().ok_or(InspectionError::Conflict(
            "deletion vector is missing referenced data file",
        ))?;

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

    let removed_data_paths: HashSet<&str> = diff
        .removed_data
        .iter()
        .map(|file| file.file_path())
        .collect();
    let added_delete_targets: HashSet<String> = diff
        .added_deletes
        .iter()
        .filter_map(|file| file.referenced_data_file())
        .collect();

    for dv in &diff.removed_deletes {
        let target = dv.referenced_data_file().ok_or(InspectionError::Conflict(
            "removed deletion vector is missing referenced data file",
        ))?;

        if !removed_data_paths.contains(target.as_str()) && !added_delete_targets.contains(&target) {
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
