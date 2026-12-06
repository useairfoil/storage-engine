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
async fn recomputes_summary_totals_and_prunes_dead_delete_manifests()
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
    let ct = CancellationToken::new();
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
        clock.clone(),
        ct.clone(),
    )
    .await?;
    prepared.submit(&catalog, &replaced).await?;
    let healed = server.table(&ident).ok_or("missing healed table")?;
    let healed_counts = manifest_counts(&healed).await?;
    let healed_totals = summary_totals(&healed)?;

    let f4 = data_file("memory://upsert_fallback/data/f4.parquet", 5, 100)?;
    let next = prepare_upsert(
        &healed,
        Uuid::from_u128(601),
        vec![f4],
        vec![],
        vec![],
        HashMap::new(),
        clock,
        ct,
    )
    .await?;
    next.submit(&catalog, &healed).await?;
    let pruned = server.table(&ident).ok_or("missing pruned table")?;
    let pruned_counts = manifest_counts(&pruned).await?;
    let pruned_totals = summary_totals(&pruned)?;

    insta::assert_yaml_snapshot!(
        (healed_counts, healed_totals, pruned_counts, pruned_totals),
        @r#"
    - data_manifests: 2
      dead_delete_manifests: 1
      live_delete_manifests: 1
    - total-data-files: "3"
      total-delete-files: "1"
      total-files-size: "930"
      total-position-deletes: "4"
      total-records: "35"
    - data_manifests: 3
      dead_delete_manifests: 0
      live_delete_manifests: 1
    - total-data-files: "4"
      total-delete-files: "1"
      total-files-size: "1030"
      total-position-deletes: "4"
      total-records: "40"
    "#
    );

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

#[tokio::test]
async fn rejects_duplicate_deletion_vectors_for_same_data_file()
-> Result<(), Box<dyn std::error::Error>> {
    let (server, catalog, ident) = setup_table("duplicate_dvs", Uuid::from_u128(19)).await?;
    let clock: Arc<dyn SystemClock> = Arc::new(MockSystemClock::with_time(1_000));
    let ct = CancellationToken::new();

    let t0 = server.table(&ident).ok_or("missing table")?;
    let f1 = data_file("memory://duplicate_dvs/data/f1.parquet", 10, 250)?;
    let t1 = append_files(&catalog, &server, &t0, vec![f1], HashMap::new()).await?;

    let dv_a = dv_file(
        "memory://duplicate_dvs/data/dv.puffin",
        "memory://duplicate_dvs/data/f1.parquet",
        1,
        128,
        4,
    )?;
    let dv_b = dv_file(
        "memory://duplicate_dvs/data/dv.puffin",
        "memory://duplicate_dvs/data/f1.parquet",
        2,
        128,
        36,
    )?;

    let duplicate_in_batch = prepare_upsert(
        &t1,
        Uuid::from_u128(700),
        vec![],
        vec![dv_a.clone(), dv_b],
        vec![],
        HashMap::new(),
        clock.clone(),
        ct.clone(),
    )
    .await
    .unwrap_err()
    .to_string();

    let t2 = upsert_commit(
        &catalog,
        &server,
        &t1,
        vec![],
        vec![dv_a],
        vec![],
        HashMap::new(),
    )
    .await?;

    let dv_unreplaced = dv_file(
        "memory://duplicate_dvs/data/dv2.puffin",
        "memory://duplicate_dvs/data/f1.parquet",
        2,
        128,
        4,
    )?;
    let duplicate_across_snapshots = prepare_upsert(
        &t2,
        Uuid::from_u128(701),
        vec![],
        vec![dv_unreplaced],
        vec![],
        HashMap::new(),
        clock,
        ct,
    )
    .await
    .unwrap_err()
    .to_string();

    insta::assert_yaml_snapshot!(
        (duplicate_in_batch, duplicate_across_snapshots),
        @r#"
    - "incompatible table state: multiple deletion vectors target the same data file"
    - "incompatible table state: existing vector differs from the materialized base"
    "#
    );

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
