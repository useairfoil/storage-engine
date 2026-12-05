use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    ops::Bound,
};

use iceberg::spec::DataFileFormat;
use serde::{Deserialize, Serialize};
use slatedb::DbTransaction;

use crate::{
    Error, Result,
    encoding::{DataFileRevisionValue, DeletionVectorRevisionValue, TableKey, decode, encode},
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DataFileMetadata {
    pub path: String,
    pub format: DataFileFormat,
    pub size: u64,
    pub num_rows: u64,
    pub partition_spec_id: i32,
    /// Iceberg-encoded values keyed by partition field ID; None represents null.
    #[serde(deserialize_with = "deserialize_field_map")]
    pub partition: BTreeMap<i32, Option<Vec<u8>>>,
    pub sort_order_id: Option<i64>,
    #[serde(deserialize_with = "deserialize_field_map")]
    pub column_sizes: BTreeMap<i32, u64>,
    #[serde(deserialize_with = "deserialize_field_map")]
    pub value_counts: BTreeMap<i32, u64>,
    #[serde(deserialize_with = "deserialize_field_map")]
    pub null_value_counts: BTreeMap<i32, u64>,
    #[serde(deserialize_with = "deserialize_field_map")]
    pub nan_value_counts: BTreeMap<i32, u64>,
    /// Iceberg single-value binary encodings keyed by schema field ID.
    #[serde(deserialize_with = "deserialize_field_map")]
    pub lower_bounds: BTreeMap<i32, Vec<u8>>,
    #[serde(deserialize_with = "deserialize_field_map")]
    pub upper_bounds: BTreeMap<i32, Vec<u8>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExternalDataFile {
    pub metadata: DataFileMetadata,
    pub schema_id: i32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VersionedDataFile {
    pub metadata: DataFileMetadata,
    pub schema_id: i32,
    pub added_revision: u64,
    pub removed_revision: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeletionVectorMetadata {
    pub puffin_path: String,
    pub target_file: String,
    pub cardinality: u64,
    pub file_size: u64,
    pub offset: u64,
    pub length: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeletionVectorReplacement {
    pub previous: Option<DeletionVectorMetadata>,
    pub current: DeletionVectorMetadata,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VersionedDeletionVector {
    pub metadata: DeletionVectorMetadata,
    pub added_revision: u64,
    pub removed_revision: Option<u64>,
}

pub(crate) struct ReconciliationFileChanges {
    pub(crate) files: Vec<VersionedDataFile>,
    pub(crate) added_vectors: Vec<VersionedDeletionVector>,
    pub(crate) removed_vectors: Vec<VersionedDeletionVector>,
}

pub(crate) struct UpsertRebaseChanges<'a> {
    pub(crate) base_revision: u64,
    pub(crate) dv_revision: u64,
    pub(crate) removed_data_files: &'a [String],
    pub(crate) added_data_files: &'a [ExternalDataFile],
    pub(crate) added_delete_files: &'a [DeletionVectorMetadata],
    pub(crate) replacements: &'a [DeletionVectorReplacement],
}

/// Validates that a deletion vector has non-empty paths and valid byte bounds within its Puffin file.
pub(crate) fn validate_deletion_vector(vector: &DeletionVectorMetadata) -> Result<()> {
    if vector.puffin_path.is_empty()
        || vector.target_file.is_empty()
        || vector.length == 0
        || vector
            .offset
            .checked_add(vector.length)
            .is_none_or(|end| end > vector.file_size)
    {
        return Err(Error::InvalidTaskResult);
    }

    Ok(())
}

/// Validates a batch of deletion vector replacements for unique target files and consistent predecessors.
pub(crate) fn validate_deletion_vector_replacements(
    replacements: &[DeletionVectorReplacement],
) -> Result<()> {
    let mut targets = HashSet::with_capacity(replacements.len());
    for replacement in replacements {
        validate_deletion_vector(&replacement.current)?;
        if !targets.insert(replacement.current.target_file.as_str()) {
            return Err(Error::InvalidTaskResult);
        }

        if let Some(previous) = &replacement.previous {
            validate_deletion_vector(previous)?;
            if previous.target_file != replacement.current.target_file {
                return Err(Error::InvalidTaskResult);
            }
        }
    }

    Ok(())
}

/// Persists desired file and deletion-vector changes for a completed materialization range.
pub(crate) async fn apply_materialization(
    tx: &DbTransaction,
    table: &TableKey<'_>,
    schema_id: i32,
    data_files: &[DataFileMetadata],
    deletion_vectors: &[DeletionVectorReplacement],
    revision: u64,
) -> Result<()> {
    for metadata in data_files {
        let key = table.data_file(&metadata.path);
        if tx.get(&key).await?.is_some() {
            return Err(Error::InvalidTaskResult);
        }
        let file = VersionedDataFile {
            metadata: metadata.clone(),
            schema_id,
            added_revision: revision,
            removed_revision: None,
        };
        tx.put(key, encode(&file)?)?;
        put_data_file_revision(tx, table, revision, &metadata.path)?;
    }

    for replacement in deletion_vectors {
        let target = &replacement.current.target_file;
        let file: VersionedDataFile = decode(
            &tx.get(table.data_file(target))
                .await?
                .ok_or(Error::InvalidTaskResult)?,
        )?;
        if file.removed_revision.is_some()
            || replacement.current.cardinality > file.metadata.num_rows
        {
            return Err(Error::InvalidTaskResult);
        }

        let current_key = table.current_deletion_vector(target);
        let previous: Option<VersionedDeletionVector> = tx
            .get(&current_key)
            .await?
            .map(|bytes| decode(&bytes))
            .transpose()?;
        if previous.as_ref().map(|vector| &vector.metadata) != replacement.previous.as_ref() {
            return Err(Error::InvalidTaskResult);
        }
        if let Some(mut previous) = previous {
            if replacement.current.cardinality < previous.metadata.cardinality {
                return Err(Error::InvalidTaskResult);
            }
            previous.removed_revision = Some(revision);
            tx.put(
                table.deletion_vector(target, previous.added_revision),
                encode(&previous)?,
            )?;
            put_deletion_vector_revision(tx, table, revision, target, previous.added_revision)?;
        }

        put_versioned_vector(tx, table, &replacement.current, revision, None, true)?;
    }

    Ok(())
}

/// Applies external data file additions and removals at `base_revision` for a direct append rebase.
pub(crate) async fn apply_baseline_data_files(
    tx: &DbTransaction,
    table: &TableKey<'_>,
    base_revision: u64,
    removed_data_files: &[String],
    added_data_files: &[ExternalDataFile],
) -> Result<()> {
    for path in removed_data_files {
        let key = table.data_file(path);
        if let Some(bytes) = tx.get(&key).await? {
            let mut file: VersionedDataFile = decode(&bytes)?;
            if file.removed_revision.is_none() {
                file.removed_revision = Some(base_revision);
                tx.put(key, encode(&file)?)?;
                put_data_file_revision(tx, table, base_revision, path)?;
            }
        }
    }

    for added in added_data_files {
        let key = table.data_file(&added.metadata.path);
        if tx.get(&key).await?.is_none() {
            let file = VersionedDataFile {
                metadata: added.metadata.clone(),
                schema_id: added.schema_id,
                added_revision: base_revision,
                removed_revision: None,
            };
            tx.put(key, encode(&file)?)?;
        }
    }

    prune_reconciled_history(tx, table, base_revision).await
}

/// Applies external file rewrites and rebased deletion vectors for an upsert index rebase.
pub(crate) async fn apply_upsert_rebase(
    tx: &DbTransaction,
    table: &TableKey<'_>,
    changes: UpsertRebaseChanges<'_>,
) -> Result<()> {
    let base_rev = changes.base_revision;
    let dv_rev = changes.dv_revision;

    retire_removed_data_files(tx, table, base_rev, changes.removed_data_files).await?;
    let added_data = register_added_data_files(tx, table, base_rev, changes.added_data_files)?;

    let external_added_dvs: HashMap<&str, &DeletionVectorMetadata> = changes
        .added_delete_files
        .iter()
        .map(|dv| (dv.target_file.as_str(), dv))
        .collect();
    let new_dvs: HashMap<&str, &DeletionVectorReplacement> = changes
        .replacements
        .iter()
        .map(|rep| (rep.current.target_file.as_str(), rep))
        .collect();

    reconcile_external_delete_files(
        tx,
        table,
        base_rev,
        dv_rev,
        &added_data,
        &external_added_dvs,
        &new_dvs,
    )
    .await?;

    apply_compacted_file_deletes(
        tx,
        table,
        dv_rev,
        &added_data,
        &external_added_dvs,
        changes.replacements,
    )?;

    prune_reconciled_history(tx, table, base_rev).await
}

/// Reads versioned data file and deletion-vector changes indexed between two reconciliation revisions.
pub(crate) async fn read_reconciliation_changes(
    tx: &DbTransaction,
    table: &TableKey<'_>,
    base_revision: u64,
    target_revision: u64,
) -> Result<ReconciliationFileChanges> {
    let mut file_paths = BTreeSet::new();
    if let Some(scan) = table.data_file_revisions((
        Bound::Excluded(base_revision),
        Bound::Included(target_revision),
    )) {
        let mut entries = tx.scan_prefix(scan.prefix, scan.suffix).await?;
        while let Some(entry) = entries.next().await? {
            let indexed: DataFileRevisionValue = decode(&entry.value)?;
            file_paths.insert(indexed.path);
        }
    }

    let mut files = Vec::with_capacity(file_paths.len());
    for path in file_paths {
        let Some(bytes) = tx.get(table.data_file(&path)).await? else {
            continue;
        };
        let file: VersionedDataFile = decode(&bytes)?;
        if file.added_revision > target_revision {
            continue;
        }
        if file
            .removed_revision
            .is_some_and(|revision| revision > base_revision && revision <= target_revision)
        {
            return Err(Error::UnsupportedReconciliation);
        }
        if file.added_revision > base_revision
            && file
                .removed_revision
                .is_none_or(|revision| revision > target_revision)
        {
            files.push(file);
        }
    }

    let mut vector_keys = BTreeSet::new();
    if let Some(scan) = table.deletion_vector_revisions((
        Bound::Excluded(base_revision),
        Bound::Included(target_revision),
    )) {
        let mut entries = tx.scan_prefix(scan.prefix, scan.suffix).await?;
        while let Some(entry) = entries.next().await? {
            let indexed: DeletionVectorRevisionValue = decode(&entry.value)?;
            vector_keys.insert((indexed.target_file, indexed.added_revision));
        }
    }

    let mut added_vectors = Vec::new();
    let mut removed_vectors = Vec::new();
    for (target, added_revision) in vector_keys {
        let Some(bytes) = tx
            .get(table.deletion_vector(&target, added_revision))
            .await?
        else {
            continue;
        };
        let vector: VersionedDeletionVector = decode(&bytes)?;
        if vector.added_revision > target_revision {
            continue;
        }
        if vector.added_revision > base_revision
            && vector
                .removed_revision
                .is_none_or(|revision| revision > target_revision)
        {
            added_vectors.push(vector);
        } else if vector.added_revision <= base_revision
            && vector
                .removed_revision
                .is_some_and(|revision| revision > base_revision && revision <= target_revision)
        {
            removed_vectors.push(vector);
        }
    }

    Ok(ReconciliationFileChanges {
        files,
        added_vectors,
        removed_vectors,
    })
}

/// Prunes revision-index entries and retired file or deletion-vector records through `reconciled_revision`.
pub(crate) async fn prune_reconciled_history(
    tx: &DbTransaction,
    table: &TableKey<'_>,
    reconciled_revision: u64,
) -> Result<()> {
    let mut touched_files = HashSet::new();
    if let Some(scan) = table.data_file_revisions(..=reconciled_revision) {
        let mut entries = tx.scan_prefix(scan.prefix, scan.suffix).await?;
        while let Some(entry) = entries.next().await? {
            let indexed: DataFileRevisionValue = decode(&entry.value)?;
            touched_files.insert(indexed.path);
            tx.delete(entry.key)?;
        }
    }

    for path in touched_files {
        let key = table.data_file(&path);
        if let Some(bytes) = tx.get(&key).await? {
            let file: VersionedDataFile = decode(&bytes)?;
            if file
                .removed_revision
                .is_some_and(|revision| revision <= reconciled_revision)
            {
                tx.delete(key)?;
            }
        }
    }

    let mut touched_vectors = HashSet::new();
    if let Some(scan) = table.deletion_vector_revisions(..=reconciled_revision) {
        let mut entries = tx.scan_prefix(scan.prefix, scan.suffix).await?;
        while let Some(entry) = entries.next().await? {
            let indexed: DeletionVectorRevisionValue = decode(&entry.value)?;
            touched_vectors.insert((indexed.target_file, indexed.added_revision));
            tx.delete(entry.key)?;
        }
    }

    for (target, added_revision) in touched_vectors {
        let key = table.deletion_vector(&target, added_revision);
        if let Some(bytes) = tx.get(&key).await? {
            let vector: VersionedDeletionVector = decode(&bytes)?;
            if vector
                .removed_revision
                .is_some_and(|revision| revision <= reconciled_revision)
            {
                tx.delete(key)?;
            }
        }
    }

    Ok(())
}

async fn retire_removed_data_files(
    tx: &DbTransaction,
    table: &TableKey<'_>,
    base_rev: u64,
    removed_data_files: &[String],
) -> Result<()> {
    for path in removed_data_files {
        let key = table.data_file(path);
        if let Some(bytes) = tx.get(&key).await? {
            let mut file: VersionedDataFile = decode(&bytes)?;
            file.removed_revision = Some(base_rev);
            tx.put(key, encode(&file)?)?;
            put_data_file_revision(tx, table, base_rev, path)?;
        }

        tx.delete(table.current_deletion_vector(path))?;

        let scan = table.deletion_vectors_for_target(path);
        let mut scan = tx.scan_prefix(scan.prefix, scan.suffix).await?;
        while let Some(entry) = scan.next().await? {
            let existing: VersionedDeletionVector = decode(&entry.value)?;
            delete_deletion_vector_revisions(tx, table, path, &existing)?;
            tx.delete(entry.key)?;
        }
    }

    Ok(())
}

fn register_added_data_files<'a>(
    tx: &DbTransaction,
    table: &TableKey<'_>,
    base_rev: u64,
    added_data_files: &'a [ExternalDataFile],
) -> Result<HashMap<&'a str, &'a DataFileMetadata>> {
    let mut added_map = HashMap::with_capacity(added_data_files.len());

    for added in added_data_files {
        let file = VersionedDataFile {
            metadata: added.metadata.clone(),
            schema_id: added.schema_id,
            added_revision: base_rev,
            removed_revision: None,
        };
        tx.put(table.data_file(&added.metadata.path), encode(&file)?)?;
        added_map.insert(added.metadata.path.as_str(), &added.metadata);
    }

    Ok(added_map)
}

async fn reconcile_external_delete_files(
    tx: &DbTransaction,
    table: &TableKey<'_>,
    base_rev: u64,
    dv_revision: u64,
    added_data: &HashMap<&str, &DataFileMetadata>,
    external_added_dvs: &HashMap<&str, &DeletionVectorMetadata>,
    new_dvs: &HashMap<&str, &DeletionVectorReplacement>,
) -> Result<()> {
    for (&target, &dv_ext) in external_added_dvs {
        let file: VersionedDataFile = decode(
            &tx.get(table.data_file(target))
                .await?
                .ok_or(Error::InvalidTaskResult)?,
        )?;
        if file.removed_revision.is_some() || dv_ext.cardinality > file.metadata.num_rows {
            return Err(Error::InvalidTaskResult);
        }

        let had_unreconciled_live_dv = if added_data.contains_key(target) {
            false
        } else {
            supersede_untouched_file_vectors(tx, table, target, base_rev, dv_revision).await?
        };

        if let Some(&replacement) = new_dvs.get(target) {
            if replacement.previous.as_ref() != Some(dv_ext)
                || replacement.current.cardinality < dv_ext.cardinality
                || replacement.current.cardinality > file.metadata.num_rows
            {
                return Err(Error::InvalidTaskResult);
            }

            put_versioned_vector(tx, table, dv_ext, base_rev, Some(dv_revision), false)?;
            put_versioned_vector(tx, table, &replacement.current, dv_revision, None, true)?;
        } else {
            if had_unreconciled_live_dv {
                return Err(Error::InvalidTaskResult);
            }

            put_versioned_vector(tx, table, dv_ext, base_rev, None, true)?;
        }
    }

    Ok(())
}

async fn supersede_untouched_file_vectors(
    tx: &DbTransaction,
    table: &TableKey<'_>,
    target: &str,
    base_rev: u64,
    dv_revision: u64,
) -> Result<bool> {
    let mut had_unreconciled_live_dv = false;
    let scan = table.deletion_vectors_for_target(target);
    let mut scan = tx.scan_prefix(scan.prefix, scan.suffix).await?;

    while let Some(entry) = scan.next().await? {
        let mut existing: VersionedDeletionVector = decode(&entry.value)?;
        if existing.added_revision <= base_rev {
            delete_deletion_vector_revisions(tx, table, target, &existing)?;
            tx.delete(entry.key)?;
        } else if existing.removed_revision.is_none() {
            had_unreconciled_live_dv = true;
            existing.removed_revision = Some(dv_revision);
            tx.put(entry.key, encode(&existing)?)?;
            put_deletion_vector_revision(tx, table, dv_revision, target, existing.added_revision)?;
        }
    }

    Ok(had_unreconciled_live_dv)
}

fn apply_compacted_file_deletes(
    tx: &DbTransaction,
    table: &TableKey<'_>,
    dv_revision: u64,
    added_data: &HashMap<&str, &DataFileMetadata>,
    external_added_dvs: &HashMap<&str, &DeletionVectorMetadata>,
    replacements: &[DeletionVectorReplacement],
) -> Result<()> {
    for replacement in replacements {
        let target = replacement.current.target_file.as_str();
        if external_added_dvs.contains_key(target) {
            continue;
        }

        let Some(added) = added_data.get(target) else {
            return Err(Error::InvalidTaskResult);
        };
        if replacement.previous.is_some() || replacement.current.cardinality > added.num_rows {
            return Err(Error::InvalidTaskResult);
        }

        put_versioned_vector(tx, table, &replacement.current, dv_revision, None, true)?;
    }

    Ok(())
}

fn put_versioned_vector(
    tx: &DbTransaction,
    table: &TableKey<'_>,
    metadata: &DeletionVectorMetadata,
    added_revision: u64,
    removed_revision: Option<u64>,
    set_current: bool,
) -> Result<()> {
    let encoded = encode(&VersionedDeletionVector {
        metadata: metadata.clone(),
        added_revision,
        removed_revision,
    })?;

    tx.put(
        table.deletion_vector(&metadata.target_file, added_revision),
        encoded.clone(),
    )?;
    put_deletion_vector_revision(
        tx,
        table,
        added_revision,
        &metadata.target_file,
        added_revision,
    )?;
    if let Some(removed) = removed_revision {
        put_deletion_vector_revision(tx, table, removed, &metadata.target_file, added_revision)?;
    }
    if set_current {
        tx.put(
            table.current_deletion_vector(&metadata.target_file),
            encoded,
        )?;
    }

    Ok(())
}

fn put_data_file_revision(
    tx: &DbTransaction,
    table: &TableKey<'_>,
    revision: u64,
    path: &str,
) -> Result<()> {
    tx.put(
        table.data_file_revision(revision, path),
        encode(&DataFileRevisionValue { path: path.into() })?,
    )?;

    Ok(())
}

fn put_deletion_vector_revision(
    tx: &DbTransaction,
    table: &TableKey<'_>,
    revision: u64,
    target_file: &str,
    added_revision: u64,
) -> Result<()> {
    tx.put(
        table.deletion_vector_revision(revision, target_file, added_revision),
        encode(&DeletionVectorRevisionValue {
            target_file: target_file.into(),
            added_revision,
        })?,
    )?;

    Ok(())
}

fn delete_deletion_vector_revisions(
    tx: &DbTransaction,
    table: &TableKey<'_>,
    target_file: &str,
    vector: &VersionedDeletionVector,
) -> Result<()> {
    tx.delete(table.deletion_vector_revision(
        vector.added_revision,
        target_file,
        vector.added_revision,
    ))?;
    if let Some(removed) = vector.removed_revision {
        tx.delete(table.deletion_vector_revision(removed, target_file, vector.added_revision))?;
    }

    Ok(())
}

// Flattened and tagged serde wrappers buffer JSON objects, losing numeric map-key conversion.
fn deserialize_field_map<'de, D, T>(
    deserializer: D,
) -> std::result::Result<BTreeMap<i32, T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    BTreeMap::<String, T>::deserialize(deserializer)?
        .into_iter()
        .map(|(field, value)| Ok((field.parse().map_err(serde::de::Error::custom)?, value)))
        .collect()
}
