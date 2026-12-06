use std::{
    collections::{BTreeMap, HashMap},
    sync::Arc,
};

use iceberg::{
    CatalogBuilder, TableIdent,
    spec::{
        DataContentType, DataFile, DataFileBuilder, DataFileFormat, FormatVersion,
        ManifestContentType, NestedField, PrimitiveType, Schema, SortOrder, Struct, Type,
    },
    table::Table,
};
use iceberg_catalog_rest::{REST_CATALOG_PROP_URI, RestCatalog, RestCatalogBuilder};
use se_common::{
    clock::{MockSystemClock, SystemClock},
    id::IdGenerator,
    rand::SeRand,
};
use se_iceberg::{
    snapshot::{
        ExternalSnapshotOutcome, inspect_external_snapshots, prepare_append, prepare_upsert,
    },
    testing::{
        MockRestCatalog, SharedMemoryStorageFactory, commit_external_replace,
        test_table_with_schema,
    },
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

const RECON_PROP: &str = "airfoil.reconciliation-id";
const REV_PROP: &str = "airfoil.revision";
const SUMMARY_KEYS: [&str; 5] = [
    "total-data-files",
    "total-delete-files",
    "total-records",
    "total-position-deletes",
    "total-files-size",
];

#[tokio::test]
async fn skips_untouched_manifests_and_prunes_emptied_delete_manifests()
-> Result<(), Box<dyn std::error::Error>> {
    let (server, catalog, ident) = setup_table("upsert_fast_path", Uuid::from_u128(10)).await?;

    // Seed 18 data files in one data manifest.
    let mut current = server.table(&ident).ok_or("missing table")?;
    let initial_files = (0..18)
        .map(|i| {
            data_file(
                &format!("memory://upsert_fast_path/data/f{i}.parquet"),
                10,
                100,
            )
        })
        .collect::<Result<Vec<_>, _>>()?;
    let clock: Arc<dyn SystemClock> = Arc::new(MockSystemClock::with_time(1_000));
    let ct = CancellationToken::new();
    let append = prepare_append(
        &current,
        Uuid::from_u128(100),
        initial_files,
        HashMap::new(),
        clock.clone(),
        ct.clone(),
    )
    .await?;
    append.submit(&catalog, &current).await?;
    current = server.table(&ident).ok_or("missing table")?;

    // Add 18 separate delete manifests (oldest 0..17, newest 17).
    let mut dvs = Vec::with_capacity(18);
    for i in 0..18u128 {
        let dv = dv_file(
            &format!("memory://upsert_fast_path/data/dv{i}.puffin"),
            &format!("memory://upsert_fast_path/data/f{i}.parquet"),
            1,
            64,
            4,
        )?;
        let prepared = prepare_upsert(
            &current,
            Uuid::from_u128(200 + i),
            vec![],
            vec![dv.clone()],
            vec![],
            HashMap::new(),
            clock.clone(),
            ct.clone(),
        )
        .await?;
        prepared.submit(&catalog, &current).await?;
        current = server.table(&ident).ok_or("missing table")?;
        dvs.push(dv);
    }

    // Delete the underlying Avro files for the data manifest and the 2 oldest delete manifests
    // (outside the newest 16-manifest batch) to prove `prepare_upsert` never reads them.
    let snap = current
        .metadata()
        .current_snapshot()
        .ok_or("missing snapshot")?;
    let base_list = current.manifest_list_reader(snap).load().await?;
    let data_manifest_paths: Vec<String> = base_list
        .entries()
        .iter()
        .filter(|m| m.content == ManifestContentType::Data)
        .map(|m| m.manifest_path.clone())
        .collect();
    let delete_manifest_paths: Vec<String> = base_list
        .entries()
        .iter()
        .filter(|m| m.content == ManifestContentType::Deletes)
        .map(|m| m.manifest_path.clone())
        .collect();
    for path in data_manifest_paths
        .iter()
        .chain(delete_manifest_paths.iter().take(2))
    {
        current.file_io().delete(path).await?;
    }

    // Replace newest DV (index 17): its prior single-entry delete manifest becomes delete-only.
    let replacement_dv = dv_file(
        "memory://upsert_fast_path/data/dv17-v2.puffin",
        "memory://upsert_fast_path/data/f17.parquet",
        3,
        96,
        4,
    )?;
    let s_replace = prepare_upsert(
        &current,
        Uuid::from_u128(500),
        vec![],
        vec![replacement_dv],
        vec![dvs[17].clone()],
        HashMap::new(),
        clock.clone(),
        ct.clone(),
    )
    .await?;
    s_replace.submit(&catalog, &current).await?;
    current = server.table(&ident).ok_or("missing table")?;

    let after_replace_counts = manifest_counts(&current).await?;
    let after_replace_totals = summary_totals(&current)?;

    // Next upsert with no removals: reads 0 manifests and prunes the delete-only manifest.
    let extra_data = data_file("memory://upsert_fast_path/data/f18.parquet", 5, 200)?;
    let s_next = prepare_upsert(
        &current,
        Uuid::from_u128(501),
        vec![extra_data],
        vec![],
        vec![],
        HashMap::new(),
        clock,
        ct,
    )
    .await?;
    s_next.submit(&catalog, &current).await?;
    current = server.table(&ident).ok_or("missing table")?;

    let after_prune_counts = manifest_counts(&current).await?;
    let after_prune_totals = summary_totals(&current)?;

    insta::assert_yaml_snapshot!(
        (
            after_replace_counts,
            after_replace_totals,
            after_prune_counts,
            after_prune_totals,
        ),
        @r#"
    - data_manifests: 1
      dead_delete_manifests: 1
      live_delete_manifests: 18
    - total-data-files: "18"
      total-delete-files: "18"
      total-files-size: "2984"
      total-position-deletes: "20"
      total-records: "180"
    - data_manifests: 2
      dead_delete_manifests: 0
      live_delete_manifests: 18
    - total-data-files: "19"
      total-delete-files: "18"
      total-files-size: "3184"
      total-position-deletes: "20"
      total-records: "185"
    "#
    );

    Ok(())
}

#[tokio::test]
async fn recomputes_summary_totals_after_summaryless_external_replace()
-> Result<(), Box<dyn std::error::Error>> {
    let (server, catalog, ident) = setup_table("upsert_fallback", Uuid::from_u128(11)).await?;

    let current = server.table(&ident).ok_or("missing table")?;
    let f1 = data_file("memory://upsert_fallback/data/f1.parquet", 10, 250)?;
    let f2 = data_file("memory://upsert_fallback/data/f2.parquet", 20, 500)?;
    let dv1 = dv_file(
        "memory://upsert_fallback/data/dv1.puffin",
        "memory://upsert_fallback/data/f1.parquet",
        2,
        64,
        4,
    )?;

    let rng = Arc::new(SeRand::new(42));
    let clock: Arc<dyn SystemClock> = Arc::new(MockSystemClock::with_time(1_000));
    commit_external_replace(&catalog, &current, vec![f1, f2], vec![dv1.clone()], rng).await?;
    let replaced = server.table(&ident).ok_or("missing replaced table")?;
    assert!(
        replaced
            .metadata()
            .current_snapshot()
            .ok_or("missing snapshot")?
            .summary()
            .additional_properties
            .is_empty()
    );

    let dv1_v2 = dv_file(
        "memory://upsert_fallback/data/dv1-v2.puffin",
        "memory://upsert_fallback/data/f1.parquet",
        4,
        80,
        4,
    )?;
    let f3 = data_file("memory://upsert_fallback/data/f3.parquet", 5, 100)?;
    let prepared = prepare_upsert(
        &replaced,
        Uuid::from_u128(600),
        vec![f3],
        vec![dv1_v2],
        vec![dv1],
        HashMap::new(),
        clock,
        CancellationToken::new(),
    )
    .await?;
    prepared.submit(&catalog, &replaced).await?;
    let healed = server.table(&ident).ok_or("missing healed table")?;

    insta::assert_yaml_snapshot!(summary_totals(&healed)?, @r#"
    total-data-files: "3"
    total-delete-files: "1"
    total-files-size: "930"
    total-position-deletes: "4"
    total-records: "35"
    "#);

    Ok(())
}

#[tokio::test]
async fn rejects_invalid_and_stale_upsert_plans() -> Result<(), Box<dyn std::error::Error>> {
    let (server, catalog, ident) = setup_table("upsert_errors", Uuid::from_u128(12)).await?;

    let empty = server.table(&ident).ok_or("missing table")?;
    let orphan_dv = dv_file(
        "memory://upsert_errors/data/orphan.puffin",
        "memory://upsert_errors/data/missing.parquet",
        1,
        64,
        4,
    )?;
    let clock: Arc<dyn SystemClock> = Arc::new(MockSystemClock::with_time(1_000));
    let ct = CancellationToken::new();
    let empty_orphan_err = prepare_upsert(
        &empty,
        Uuid::from_u128(700),
        vec![],
        vec![orphan_dv.clone()],
        vec![],
        HashMap::new(),
        clock.clone(),
        ct.clone(),
    )
    .await
    .unwrap_err()
    .to_string();

    let f1 = data_file("memory://upsert_errors/data/f1.parquet", 10, 100)?;
    let f2 = data_file("memory://upsert_errors/data/f2.parquet", 10, 100)?;
    let dv1 = dv_file(
        "memory://upsert_errors/data/dv.puffin",
        "memory://upsert_errors/data/f1.parquet",
        1,
        64,
        4,
    )?;
    let dv2 = dv_file(
        "memory://upsert_errors/data/dv.puffin",
        "memory://upsert_errors/data/f2.parquet",
        1,
        64,
        40,
    )?;
    let seeded = prepare_upsert(
        &empty,
        Uuid::from_u128(701),
        vec![f1, f2],
        vec![dv1.clone(), dv2.clone()],
        vec![],
        HashMap::new(),
        clock.clone(),
        ct.clone(),
    )
    .await?;
    seeded.submit(&catalog, &empty).await?;
    let current = server.table(&ident).ok_or("missing table")?;

    let missing_remove_err = prepare_upsert(
        &current,
        Uuid::from_u128(702),
        vec![],
        vec![],
        vec![orphan_dv],
        HashMap::new(),
        clock.clone(),
        ct.clone(),
    )
    .await
    .unwrap_err()
    .to_string();

    let conflict_dv1 = dv_file(
        "memory://upsert_errors/data/dv-v2.puffin",
        "memory://upsert_errors/data/f1.parquet",
        2,
        64,
        4,
    )?;
    let conflict_err = prepare_upsert(
        &current,
        Uuid::from_u128(703),
        vec![],
        vec![conflict_dv1],
        vec![dv2],
        HashMap::new(),
        clock,
        ct,
    )
    .await
    .unwrap_err()
    .to_string();

    insta::assert_yaml_snapshot!(
        [empty_orphan_err, missing_remove_err, conflict_err],
        @r#"
    - "incompatible table state: upsert base files no longer exist"
    - "incompatible table state: upsert base files no longer exist"
    - "incompatible table state: existing vector differs from the materialized base"
    "#
    );

    Ok(())
}

#[tokio::test]
async fn classifies_pure_replace_compaction_and_chained_rewrites()
-> Result<(), Box<dyn std::error::Error>> {
    let (server, catalog, ident) = setup_table("upsert", Uuid::from_u128(1)).await?;

    let t0 = server.table(&ident).ok_or("missing table")?;
    let f1 = data_file("memory://upsert/data/f1.parquet", 3, 128)?;
    let f2 = data_file("memory://upsert/data/f2.parquet", 2, 128)?;
    let t1 = append_files(
        &catalog,
        &server,
        &t0,
        vec![f1.clone(), f2.clone()],
        HashMap::new(),
    )
    .await?;

    let dv1 = dv_file(
        "memory://upsert/data/dv1.puffin",
        "memory://upsert/data/f1.parquet",
        1,
        128,
        4,
    )?;
    let t2 = upsert_commit(
        &catalog,
        &server,
        &t1,
        vec![],
        vec![dv1.clone()],
        vec![],
        HashMap::new(),
    )
    .await?;
    let base_snap = t2.metadata().current_snapshot_id();

    let f_c1 = data_file("memory://upsert/data/compacted-1.parquet", 2, 128)?;
    let t3 = replace_commit(
        &catalog,
        &server,
        &t2,
        vec![f_c1.clone(), f2.clone()],
        vec![],
    )
    .await?;

    let f_c2 = data_file("memory://upsert/data/compacted-2.parquet", 4, 128)?;
    let t4 = replace_commit(&catalog, &server, &t3, vec![f_c2.clone()], vec![]).await?;

    let outcome = inspect_external_snapshots(
        &t4,
        base_snap,
        (RECON_PROP, "plan-99"),
        (REV_PROP, "5"),
        CancellationToken::new(),
    )
    .await?;

    let ExternalSnapshotOutcome::PureRewrite(rewrite) = outcome else {
        panic!("expected pure rewrite, got {outcome:?}");
    };

    let summary = (
        rewrite.base_snapshot_id == base_snap,
        Some(rewrite.target_snapshot_id) == t4.metadata().current_snapshot_id(),
        rewrite
            .removed_data_files
            .iter()
            .map(DataFile::file_path)
            .collect::<Vec<_>>(),
        rewrite
            .added_data_files
            .iter()
            .map(|f| f.file.file_path())
            .collect::<Vec<_>>(),
        rewrite
            .removed_delete_files
            .iter()
            .map(DataFile::file_path)
            .collect::<Vec<_>>(),
        rewrite
            .added_delete_files
            .iter()
            .map(DataFile::file_path)
            .collect::<Vec<_>>(),
    );

    insta::assert_yaml_snapshot!(summary, @r#"
    - true
    - true
    - - "memory://upsert/data/f1.parquet"
      - "memory://upsert/data/f2.parquet"
    - - "memory://upsert/data/compacted-2.parquet"
    - - "memory://upsert/data/dv1.puffin"
    - []
    "#);

    Ok(())
}

#[tokio::test]
async fn detects_already_published_commit_even_after_subsequent_compaction()
-> Result<(), Box<dyn std::error::Error>> {
    let (server, catalog, ident) = setup_table("events", Uuid::from_u128(2)).await?;

    let t0 = server.table(&ident).ok_or("missing table")?;
    let f1 = data_file("memory://events/data/f1.parquet", 2, 128)?;
    let t1 = append_files(&catalog, &server, &t0, vec![f1.clone()], HashMap::new()).await?;
    let base_snap = t1.metadata().current_snapshot_id();

    let f2 = data_file("memory://events/data/f2.parquet", 3, 128)?;
    let t2 = append_files(
        &catalog,
        &server,
        &t1,
        vec![f2],
        HashMap::from([
            (RECON_PROP.into(), "plan-abc".into()),
            (REV_PROP.into(), "2".into()),
        ]),
    )
    .await?;
    let published_snap = t2.metadata().current_snapshot_id().ok_or("missing s2")?;

    let f_comp = data_file("memory://events/data/comp.parquet", 5, 128)?;
    let t3 = replace_commit(&catalog, &server, &t2, vec![f_comp], vec![]).await?;

    let outcome = inspect_external_snapshots(
        &t3,
        base_snap,
        (RECON_PROP, "plan-abc"),
        (REV_PROP, "2"),
        CancellationToken::new(),
    )
    .await?;

    assert!(matches!(
        outcome,
        ExternalSnapshotOutcome::AlreadyPublished { snapshot_id } if snapshot_id == published_snap
    ));

    Ok(())
}

#[tokio::test]
async fn rejects_external_data_modifications_and_unsafe_replace_snapshots()
-> Result<(), Box<dyn std::error::Error>> {
    let (server, catalog, ident) = setup_table("conflicts", Uuid::from_u128(3)).await?;

    let t0 = server.table(&ident).ok_or("missing table")?;
    let f1 = data_file("memory://conflicts/data/f1.parquet", 3, 128)?;
    let t1 = append_files(&catalog, &server, &t0, vec![f1.clone()], HashMap::new()).await?;
    let dv1 = dv_file(
        "memory://conflicts/data/dv1.puffin",
        "memory://conflicts/data/f1.parquet",
        1,
        128,
        4,
    )?;
    let t2 = upsert_commit(
        &catalog,
        &server,
        &t1,
        vec![],
        vec![dv1],
        vec![],
        HashMap::new(),
    )
    .await?;
    let base_snap = t2.metadata().current_snapshot_id();

    // Case 1: external Append modifies data -> Conflict.
    let f_ext = data_file("memory://conflicts/data/external.parquet", 1, 128)?;
    let t_append = append_files(&catalog, &server, &t2, vec![f_ext], HashMap::new()).await?;
    let append_outcome = inspect_external_snapshots(
        &t_append,
        base_snap,
        (RECON_PROP, "p1"),
        (REV_PROP, "2"),
        CancellationToken::new(),
    )
    .await?;

    // Reset mock server back to t2 for Case 2.
    server.put_table(t2.clone());

    // Case 2: external Replace drops DV on untouched F1 without replacing it -> Conflict.
    let t_drop_dv = replace_commit(&catalog, &server, &t2, vec![f1.clone()], vec![]).await?;
    let drop_dv_outcome = inspect_external_snapshots(
        &t_drop_dv,
        base_snap,
        (RECON_PROP, "p1"),
        (REV_PROP, "2"),
        CancellationToken::new(),
    )
    .await?;

    // Reset mock server back to t1 for Case 3.
    server.put_table(t1.clone());

    // Case 3: external Replace adds data file without removing any -> Conflict.
    let f_extra = data_file("memory://conflicts/data/extra.parquet", 1, 128)?;
    let t_add_only =
        replace_commit(&catalog, &server, &t1, vec![f1.clone(), f_extra], vec![]).await?;
    let add_only_outcome = inspect_external_snapshots(
        &t_add_only,
        t1.metadata().current_snapshot_id(),
        (RECON_PROP, "p1"),
        (REV_PROP, "2"),
        CancellationToken::new(),
    )
    .await?;

    let reasons = [append_outcome, drop_dv_outcome, add_only_outcome]
        .into_iter()
        .map(|outcome| match outcome {
            ExternalSnapshotOutcome::Conflict(reason) => reason,
            other => panic!("expected conflict, got {other:?}"),
        })
        .collect::<Vec<_>>();

    insta::assert_yaml_snapshot!(reasons, @r#"
    - external snapshot modified table data
    - external replace removed a deletion vector on an untouched data file
    - external replace added data files without removing any
    "#);

    Ok(())
}

async fn setup_table(
    name: &str,
    uuid: Uuid,
) -> Result<(MockRestCatalog, RestCatalog, TableIdent), Box<dyn std::error::Error>> {
    let storage = SharedMemoryStorageFactory::new()?;
    let server = MockRestCatalog::start().await?;
    let ident = TableIdent::from_strs(["test", name])?;
    let schema = Schema::builder()
        .with_fields(vec![Arc::new(NestedField::required(
            1,
            "value",
            Type::Primitive(PrimitiveType::String),
        ))])
        .build()?;
    let table = test_table_with_schema(
        ident.clone(),
        uuid,
        schema,
        SortOrder::unsorted_order(),
        FormatVersion::V3,
        HashMap::new(),
        storage.file_io(),
    )?;
    server.put_table(table);
    let catalog = RestCatalogBuilder::default()
        .with_storage_factory(storage)
        .load(
            "test",
            HashMap::from([(REST_CATALOG_PROP_URI.into(), server.uri())]),
        )
        .await?;

    Ok((server, catalog, ident))
}

fn data_file(path: &str, rows: u64, size: u64) -> Result<DataFile, Box<dyn std::error::Error>> {
    Ok(DataFileBuilder::default()
        .content(DataContentType::Data)
        .file_path(path.into())
        .file_format(DataFileFormat::Parquet)
        .partition(Struct::empty())
        .partition_spec_id(0)
        .record_count(rows)
        .file_size_in_bytes(size)
        .build()?)
}

fn dv_file(
    path: &str,
    target: &str,
    rows: u64,
    size: u64,
    offset: i64,
) -> Result<DataFile, Box<dyn std::error::Error>> {
    Ok(DataFileBuilder::default()
        .content(DataContentType::PositionDeletes)
        .file_path(path.into())
        .file_format(DataFileFormat::Puffin)
        .partition(Struct::empty())
        .partition_spec_id(0)
        .record_count(rows)
        .file_size_in_bytes(size)
        .referenced_data_file(Some(target.into()))
        .content_offset(Some(offset))
        .content_size_in_bytes(Some(32))
        .build()?)
}

async fn append_files(
    catalog: &RestCatalog,
    server: &MockRestCatalog,
    table: &Table,
    files: Vec<DataFile>,
    properties: HashMap<String, String>,
) -> Result<Table, Box<dyn std::error::Error>> {
    let rng = SeRand::new(table.metadata().next_sequence_number() as u64);
    let commit_id = rng.rng().gen_uuid();
    let clock: Arc<dyn SystemClock> = Arc::new(MockSystemClock::with_time(
        table.metadata().last_updated_ms() + 1,
    ));
    let prepared = prepare_append(
        table,
        commit_id,
        files,
        properties,
        clock,
        CancellationToken::new(),
    )
    .await?;
    prepared.submit(catalog, table).await?;
    Ok(server
        .table(table.identifier())
        .ok_or("missing updated table")?)
}

async fn upsert_commit(
    catalog: &RestCatalog,
    server: &MockRestCatalog,
    table: &Table,
    data_files: Vec<DataFile>,
    added_vectors: Vec<DataFile>,
    removed_vectors: Vec<DataFile>,
    properties: HashMap<String, String>,
) -> Result<Table, Box<dyn std::error::Error>> {
    let rng = SeRand::new(table.metadata().next_sequence_number() as u64 + 1_000);
    let commit_id = rng.rng().gen_uuid();
    let clock: Arc<dyn SystemClock> = Arc::new(MockSystemClock::with_time(
        table.metadata().last_updated_ms() + 1,
    ));
    let prepared = prepare_upsert(
        table,
        commit_id,
        data_files,
        added_vectors,
        removed_vectors,
        properties,
        clock,
        CancellationToken::new(),
    )
    .await?;
    prepared.submit(catalog, table).await?;
    Ok(server
        .table(table.identifier())
        .ok_or("missing updated table")?)
}

async fn replace_commit(
    catalog: &RestCatalog,
    server: &MockRestCatalog,
    table: &Table,
    live_data: Vec<DataFile>,
    live_deletes: Vec<DataFile>,
) -> Result<Table, Box<dyn std::error::Error>> {
    let rng = Arc::new(SeRand::new(
        table.metadata().next_sequence_number() as u64 + 2_000,
    ));
    commit_external_replace(catalog, table, live_data, live_deletes, rng).await?;
    Ok(server
        .table(table.identifier())
        .ok_or("missing updated table")?)
}

async fn manifest_counts(
    table: &Table,
) -> Result<BTreeMap<&'static str, usize>, Box<dyn std::error::Error>> {
    let snapshot = table
        .metadata()
        .current_snapshot()
        .ok_or("missing snapshot")?;
    let list = table.manifest_list_reader(snapshot).load().await?;
    let mut data_manifests = 0usize;
    let mut live_delete_manifests = 0usize;
    let mut dead_delete_manifests = 0usize;

    for entry in list.entries() {
        match entry.content {
            ManifestContentType::Data => data_manifests += 1,
            ManifestContentType::Deletes => {
                if entry.has_added_files() || entry.has_existing_files() {
                    live_delete_manifests += 1;
                } else {
                    dead_delete_manifests += 1;
                }
            }
        }
    }

    Ok(BTreeMap::from([
        ("data_manifests", data_manifests),
        ("live_delete_manifests", live_delete_manifests),
        ("dead_delete_manifests", dead_delete_manifests),
    ]))
}

fn summary_totals(table: &Table) -> Result<BTreeMap<String, String>, Box<dyn std::error::Error>> {
    let props = &table
        .metadata()
        .current_snapshot()
        .ok_or("missing snapshot")?
        .summary()
        .additional_properties;

    Ok(SUMMARY_KEYS
        .into_iter()
        .filter_map(|key| props.get(key).map(|value| (key.to_owned(), value.clone())))
        .collect())
}
