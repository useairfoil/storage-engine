use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, atomic::Ordering},
};

use iceberg::{
    Catalog, CatalogBuilder, TableCommit, TableIdent,
    io::FileIO,
    spec::{
        DataContentType, DataFile, DataFileBuilder, DataFileFormat, Datum, FormatVersion, Literal,
        NestedField, NullOrder, PrimitiveType, Schema, SortDirection, SortField, SortOrder, Struct,
        TableMetadataBuilder, Transform, Type, UnboundPartitionSpec,
    },
    table::Table,
};
use iceberg_catalog_rest::{REST_CATALOG_PROP_URI, RestCatalog, RestCatalogBuilder};
use se_common::{
    clock::{MockSystemClock, SystemClock},
    rand::SeRand,
};
use se_iceberg::testing::{
    MockRestCatalog, SharedMemoryStorageFactory, commit_external_replace, live_manifest_files,
    with_last_updated_ms,
};
use se_metadata::{
    PreparedCommit, RECONCILIATION_ID_PROPERTY, REVISION_PROPERTY, ReconciliationInput,
    ReconciliationOutcome, ReconciliationPlan, VersionedDataFile, VersionedDeletionVector,
};
use se_metadata_client::Heartbeat;
use se_reconciliation::{
    Error, prepare_reconciliation, resolve_external_snapshots,
    testing::{
        data_file_metadata, deletion_vector_metadata, noop_heartbeat, reconcile_once,
        recording_heartbeat,
    },
};
use serde::Serialize;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

#[derive(Serialize)]
struct ManifestFileSummary {
    path: String,
    rows: u64,
    size: u64,
    partition: Vec<Option<String>>,
    sort_order_id: Option<i32>,
    column_sizes: BTreeMap<i32, u64>,
    value_counts: BTreeMap<i32, u64>,
    null_value_counts: BTreeMap<i32, u64>,
    lower_bounds: BTreeMap<i32, String>,
    upper_bounds: BTreeMap<i32, String>,
}

#[derive(Serialize)]
struct RebaseSummary {
    requires_index_rebase: bool,
    target_schema_id: i32,
    removed_data_files: Vec<String>,
    added_data_files: Vec<(String, i32, usize)>,
    removed_delete_targets: Vec<String>,
    added_delete_targets: Vec<(String, u64)>,
}

#[tokio::test]
async fn prepares_partitioned_append_with_bounds_and_batched_heartbeats()
-> Result<(), Box<dyn std::error::Error>> {
    let (_server, catalog, ident, file_io) = setup_catalog().await?;
    let table = partitioned_append_table(&ident, file_io)?;
    _server.put_table(table.clone());

    let spec_id = table.metadata().default_partition_spec_id();
    let mut files = Vec::with_capacity(130);
    for idx in 0..130usize {
        let raw = build_partitioned_data_file(&table, spec_id, idx)?;
        files.push(VersionedDataFile {
            metadata: data_file_metadata(&table, 0, spec_id, &raw)?,
            schema_id: 0,
            added_revision: 1,
            removed_revision: None,
        });
    }

    let plan = ReconciliationPlan {
        id: Uuid::from_u128(0xa1),
        base_revision: 0,
        target_revision: 2,
        base_snapshot_id: None,
    };
    let (heartbeat, beats) = recording_heartbeat();
    let rng = Arc::new(SeRand::new(42));
    let clock: Arc<dyn SystemClock> = Arc::new(MockSystemClock::with_time(1_000));
    let commit = prepare_reconciliation(
        &table,
        &plan,
        &files,
        &[],
        &[],
        &heartbeat,
        rng,
        clock,
        CancellationToken::new(),
    )
    .await?;

    let published = apply_commit(&catalog, &ident, commit).await?;
    let snapshot = published
        .metadata()
        .current_snapshot()
        .ok_or("missing snapshot")?;
    let props = &snapshot.summary().additional_properties;
    let (live_data, live_deletes) = live_manifest_files(&published).await?;

    assert!(live_deletes.is_empty());
    assert_eq!(live_data.len(), 130);

    let sample: Vec<ManifestFileSummary> = [0usize, 1, 129]
        .into_iter()
        .map(|i| summarize_data_file(&live_data[i]))
        .collect();

    insta::assert_yaml_snapshot!(
        (
            beats.load(Ordering::Relaxed),
            props.get(RECONCILIATION_ID_PROPERTY),
            props.get(REVISION_PROPERTY),
            sample,
        ),
        @r#"
    - 3
    - 00000000-0000-0000-0000-0000000000a1
    - "2"
    - - path: "memory://part/data/part-0000.parquet"
        rows: 10
        size: 512
        partition:
          - "Primitive(String(\"t-0\"))"
          - Primitive(Int(20260))
          - Primitive(Boolean(true))
        sort_order_id: 1
        column_sizes:
          1: 128
          2: 256
        value_counts:
          1: 10
          2: 10
        null_value_counts:
          1: 0
          2: 0
        lower_bounds:
          1: "0"
        upper_bounds:
          1: "9"
      - path: "memory://part/data/part-0001.parquet"
        rows: 10
        size: 513
        partition:
          - ~
          - Primitive(Int(20261))
          - Primitive(Boolean(false))
        sort_order_id: 1
        column_sizes:
          1: 128
          2: 256
        value_counts:
          1: 10
          2: 10
        null_value_counts:
          1: 0
          2: 1
        lower_bounds:
          1: "10"
        upper_bounds:
          1: "19"
      - path: "memory://part/data/part-0129.parquet"
        rows: 10
        size: 641
        partition:
          - ~
          - Primitive(Int(20260))
          - Primitive(Boolean(true))
        sort_order_id: 1
        column_sizes:
          1: 128
          2: 256
        value_counts:
          1: 10
          2: 10
        null_value_counts:
          1: 0
          2: 1
        lower_bounds:
          1: "1290"
        upper_bounds:
          1: "1299"
    "#
    );

    Ok(())
}

#[tokio::test]
async fn resolves_upsert_commits_and_external_rewrites() -> Result<(), Box<dyn std::error::Error>> {
    let (server, catalog, ident, file_io) = setup_catalog().await?;
    let initial = upsert_table(&ident, file_io)?;
    server.put_table(initial.clone());

    let f1 = build_upsert_data_file("memory://upsert/data/f1.parquet", 10, 1, 10)?;
    let f2 = build_upsert_data_file("memory://upsert/data/f2.parquet", 5, 11, 15)?;
    let dv1 = build_dv_file(
        "memory://upsert/data/dv1.puffin",
        "memory://upsert/data/f1.parquet",
        2,
    )?;

    let plan1 = ReconciliationPlan {
        id: Uuid::from_u128(0xb1),
        base_revision: 0,
        target_revision: 1,
        base_snapshot_id: None,
    };
    let input1 = ReconciliationInput {
        plan: plan1.clone(),
        prepared: None,
        files: vec![
            VersionedDataFile {
                metadata: data_file_metadata(&initial, 0, 0, &f1)?,
                schema_id: 0,
                added_revision: 1,
                removed_revision: None,
            },
            VersionedDataFile {
                metadata: data_file_metadata(&initial, 0, 0, &f2)?,
                schema_id: 0,
                added_revision: 1,
                removed_revision: None,
            },
        ],
        added_vectors: vec![VersionedDeletionVector {
            metadata: deletion_vector_metadata(&dv1)?,
            added_revision: 1,
            removed_revision: None,
        }],
        removed_vectors: Vec::new(),
    };

    let rng = Arc::new(SeRand::new(42));
    let clock: Arc<dyn SystemClock> = Arc::new(MockSystemClock::with_time(1_000));
    let ct = CancellationToken::new();
    let ReconciliationOutcome::Commit(commit1) =
        reconcile_once(&initial, &input1, rng.clone(), clock.clone(), ct.clone()).await?
    else {
        return Err("expected Commit outcome".into());
    };
    let s1 = apply_commit(&catalog, &ident, commit1.clone()).await?;

    // AlreadyPublished returns Commit when a prepared commit is supplied and Conflict otherwise.
    let recovered = resolve_external_snapshots(
        &s1,
        &plan1,
        Some(commit1.clone()),
        &noop_heartbeat(),
        ct.clone(),
    )
    .await?;
    assert!(matches!(recovered, ReconciliationOutcome::Commit(c) if c == commit1));
    let missing_prepared =
        resolve_external_snapshots(&s1, &plan1, None, &noop_heartbeat(), ct.clone()).await;
    assert!(matches!(missing_prepared, Err(Error::Conflict(_))));

    // Replace dv1 with dv2 alongside a new data file in revision 2.
    let f3 = build_upsert_data_file("memory://upsert/data/f3.parquet", 3, 20, 22)?;
    let dv2 = build_dv_file(
        "memory://upsert/data/dv2.puffin",
        "memory://upsert/data/f1.parquet",
        4,
    )?;
    let plan2 = ReconciliationPlan {
        id: Uuid::from_u128(0xb2),
        base_revision: 1,
        target_revision: 2,
        base_snapshot_id: s1.metadata().current_snapshot_id(),
    };
    let input2 = ReconciliationInput {
        plan: plan2,
        prepared: None,
        files: vec![VersionedDataFile {
            metadata: data_file_metadata(&s1, 0, 0, &f3)?,
            schema_id: 0,
            added_revision: 2,
            removed_revision: None,
        }],
        added_vectors: vec![VersionedDeletionVector {
            metadata: deletion_vector_metadata(&dv2)?,
            added_revision: 2,
            removed_revision: None,
        }],
        removed_vectors: vec![VersionedDeletionVector {
            metadata: deletion_vector_metadata(&dv1)?,
            added_revision: 1,
            removed_revision: Some(2),
        }],
    };
    let ReconciliationOutcome::Commit(commit2) =
        reconcile_once(&s1, &input2, rng.clone(), clock.clone(), ct.clone()).await?
    else {
        return Err("expected Commit outcome".into());
    };
    let s2 = apply_commit(&catalog, &ident, commit2).await?;

    // External Replace compacts f1 + dv2 into f_compacted while keeping f2 + f3 and adding an external DV on f2.
    let compacted = build_upsert_data_file("memory://upsert/data/compacted.parquet", 6, 1, 10)?;
    let ext_dv = build_dv_file(
        "memory://upsert/data/ext-dv.puffin",
        "memory://upsert/data/f2.parquet",
        1,
    )?;
    commit_external_replace(
        &catalog,
        &s2,
        vec![compacted, f2, f3],
        vec![ext_dv],
        rng.clone(),
    )
    .await?;
    let s3 = catalog.load_table(&ident).await?;

    let stale_input = ReconciliationInput {
        plan: ReconciliationPlan {
            id: Uuid::from_u128(0xb3),
            base_revision: 2,
            target_revision: 3,
            base_snapshot_id: s2.metadata().current_snapshot_id(),
        },
        prepared: None,
        files: Vec::new(),
        added_vectors: Vec::new(),
        removed_vectors: Vec::new(),
    };
    let ReconciliationOutcome::Rebase(rebase) =
        reconcile_once(&s3, &stale_input, rng, clock, ct).await?
    else {
        return Err("expected Rebase outcome".into());
    };

    assert_eq!(rebase.base_snapshot_id, s2.metadata().current_snapshot_id());
    assert_eq!(
        rebase.target_snapshot_id,
        s3.metadata().current_snapshot_id().ok_or("missing s3 id")?
    );

    let summary = RebaseSummary {
        requires_index_rebase: rebase.requires_index_rebase,
        target_schema_id: rebase.target_schema_id,
        removed_data_files: rebase.removed_data_files,
        added_data_files: rebase
            .added_data_files
            .into_iter()
            .map(|f| {
                (
                    f.metadata.path,
                    f.schema_id,
                    f.metadata.lower_bounds.len() + f.metadata.upper_bounds.len(),
                )
            })
            .collect(),
        removed_delete_targets: rebase
            .removed_delete_files
            .into_iter()
            .map(|dv| dv.target_file)
            .collect(),
        added_delete_targets: rebase
            .added_delete_files
            .into_iter()
            .map(|dv| (dv.target_file, dv.cardinality))
            .collect(),
    };

    insta::assert_yaml_snapshot!(summary, @r#"
    requires_index_rebase: true
    target_schema_id: 0
    removed_data_files:
      - "memory://upsert/data/f1.parquet"
    added_data_files:
      - - "memory://upsert/data/compacted.parquet"
        - 0
        - 2
    removed_delete_targets:
      - "memory://upsert/data/f1.parquet"
    added_delete_targets:
      - - "memory://upsert/data/f2.parquet"
        - 1
    "#);

    Ok(())
}

#[tokio::test]
async fn rejects_invalid_inputs_and_propagates_fenced_heartbeat()
-> Result<(), Box<dyn std::error::Error>> {
    let (_server, _catalog, ident, file_io) = setup_catalog().await?;
    let table = partitioned_append_table(&ident, file_io)?;
    let spec_id = table.metadata().default_partition_spec_id();
    let valid_raw = build_partitioned_data_file(&table, spec_id, 0)?;
    let valid_meta = data_file_metadata(&table, 0, spec_id, &valid_raw)?;
    let valid_file = VersionedDataFile {
        metadata: valid_meta.clone(),
        schema_id: 0,
        added_revision: 1,
        removed_revision: None,
    };
    let valid_dv = VersionedDeletionVector {
        metadata: deletion_vector_metadata(&build_dv_file(
            "memory://part/data/dv.puffin",
            &valid_meta.path,
            1,
        )?)?,
        added_revision: 1,
        removed_revision: None,
    };
    let base_plan = ReconciliationPlan {
        id: Uuid::from_u128(0xc1),
        base_revision: 0,
        target_revision: 2,
        base_snapshot_id: None,
    };
    let hb = noop_heartbeat();

    let mut bad_spec = valid_file.clone();
    bad_spec.metadata.partition_spec_id = 99;

    let mut bad_partition = valid_file.clone();
    bad_partition.metadata.partition.clear();

    let mut bad_bounds = valid_file.clone();
    bad_bounds.metadata.lower_bounds.insert(99, vec![1, 2]);

    let fenced_hb = Heartbeat::new(|| async { Err(se_metadata_client::Error::TaskFenced) });
    let rng = Arc::new(SeRand::new(7));
    let clock: Arc<dyn SystemClock> = Arc::new(MockSystemClock::with_time(1_000));
    let ct = CancellationToken::new();

    let outcomes = vec![
        (
            "base_snapshot_changed",
            expect_err(
                prepare_reconciliation(
                    &table,
                    &ReconciliationPlan {
                        base_snapshot_id: Some(42),
                        ..base_plan.clone()
                    },
                    std::slice::from_ref(&valid_file),
                    &[],
                    &[],
                    &hb,
                    rng.clone(),
                    clock.clone(),
                    ct.clone(),
                )
                .await,
            )?,
        ),
        (
            "non_advancing_revision",
            expect_err(
                prepare_reconciliation(
                    &table,
                    &ReconciliationPlan {
                        base_revision: 2,
                        target_revision: 2,
                        ..base_plan.clone()
                    },
                    std::slice::from_ref(&valid_file),
                    &[],
                    &[],
                    &hb,
                    rng.clone(),
                    clock.clone(),
                    ct.clone(),
                )
                .await,
            )?,
        ),
        (
            "file_removed_in_range",
            expect_err(
                prepare_reconciliation(
                    &table,
                    &base_plan,
                    &[VersionedDataFile {
                        removed_revision: Some(2),
                        ..valid_file.clone()
                    }],
                    &[],
                    &[],
                    &hb,
                    rng.clone(),
                    clock.clone(),
                    ct.clone(),
                )
                .await,
            )?,
        ),
        (
            "added_vector_out_of_range",
            expect_err(
                prepare_reconciliation(
                    &table,
                    &base_plan,
                    &[],
                    &[VersionedDeletionVector {
                        added_revision: 3,
                        ..valid_dv.clone()
                    }],
                    &[],
                    &hb,
                    rng.clone(),
                    clock.clone(),
                    ct.clone(),
                )
                .await,
            )?,
        ),
        (
            "removed_vector_out_of_range",
            expect_err(
                prepare_reconciliation(
                    &table,
                    &base_plan,
                    &[],
                    &[],
                    &[valid_dv],
                    &hb,
                    rng.clone(),
                    clock.clone(),
                    ct.clone(),
                )
                .await,
            )?,
        ),
        (
            "missing_schema",
            expect_err(
                prepare_reconciliation(
                    &table,
                    &base_plan,
                    &[VersionedDataFile {
                        schema_id: 99,
                        ..valid_file.clone()
                    }],
                    &[],
                    &[],
                    &hb,
                    rng.clone(),
                    clock.clone(),
                    ct.clone(),
                )
                .await,
            )?,
        ),
        (
            "missing_partition_spec",
            expect_err(
                prepare_reconciliation(
                    &table,
                    &base_plan,
                    &[bad_spec],
                    &[],
                    &[],
                    &hb,
                    rng.clone(),
                    clock.clone(),
                    ct.clone(),
                )
                .await,
            )?,
        ),
        (
            "mismatched_partition_fields",
            expect_err(
                prepare_reconciliation(
                    &table,
                    &base_plan,
                    &[bad_partition],
                    &[],
                    &[],
                    &hb,
                    rng.clone(),
                    clock.clone(),
                    ct.clone(),
                )
                .await,
            )?,
        ),
        (
            "unknown_bound_field",
            expect_err(
                prepare_reconciliation(
                    &table,
                    &base_plan,
                    &[bad_bounds],
                    &[],
                    &[],
                    &hb,
                    rng.clone(),
                    clock.clone(),
                    ct.clone(),
                )
                .await,
            )?,
        ),
        (
            "fenced_heartbeat",
            expect_err(
                prepare_reconciliation(
                    &table,
                    &base_plan,
                    std::slice::from_ref(&valid_file),
                    &[],
                    &[],
                    &fenced_hb,
                    rng,
                    clock,
                    ct,
                )
                .await,
            )?,
        ),
    ];

    insta::assert_yaml_snapshot!(outcomes, @r#"
    - - base_snapshot_changed
      - "invalid reconciliation input: base snapshot changed"
    - - non_advancing_revision
      - "invalid reconciliation input: revision must advance"
    - - file_removed_in_range
      - "invalid reconciliation input: file is not an append in the planned range"
    - - added_vector_out_of_range
      - "invalid reconciliation input: vector is not a change in the planned range"
    - - removed_vector_out_of_range
      - "invalid reconciliation input: vector is not a change in the planned range"
    - - missing_schema
      - "invalid reconciliation input: schema 99 not found"
    - - missing_partition_spec
      - "invalid reconciliation input: partition spec 99 not found"
    - - mismatched_partition_fields
      - "invalid reconciliation input: partition fields do not match recorded spec"
    - - unknown_bound_field
      - "invalid reconciliation input: bound field 99 is not primitive in recorded schema"
    - - fenced_heartbeat
      - "task heartbeat failed: task attempt is no longer active"
    "#);

    Ok(())
}

fn expect_err<T: std::fmt::Debug>(
    result: se_reconciliation::Result<T>,
) -> Result<String, Box<dyn std::error::Error>> {
    match result {
        Ok(value) => Err(format!("expected error, got {value:?}").into()),
        Err(error) => Ok(error.to_string()),
    }
}

async fn setup_catalog()
-> Result<(MockRestCatalog, RestCatalog, TableIdent, FileIO), Box<dyn std::error::Error>> {
    let server = MockRestCatalog::start().await?;
    let storage_factory = SharedMemoryStorageFactory::new()?;
    let catalog = RestCatalogBuilder::default()
        .with_storage_factory(storage_factory.clone())
        .load(
            "test",
            HashMap::from([(REST_CATALOG_PROP_URI.into(), server.uri())]),
        )
        .await?;
    let ident = TableIdent::from_strs(["test", "events"])?;

    Ok((server, catalog, ident, storage_factory.file_io()))
}

fn partitioned_append_table(ident: &TableIdent, file_io: FileIO) -> iceberg::Result<Table> {
    let schema = Schema::builder()
        .with_schema_id(0)
        .with_fields([
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::optional(2, "tenant", Type::Primitive(PrimitiveType::String)).into(),
            NestedField::required(3, "day", Type::Primitive(PrimitiveType::Int)).into(),
            NestedField::required(4, "active", Type::Primitive(PrimitiveType::Boolean)).into(),
        ])
        .build()?;
    let spec = UnboundPartitionSpec::builder()
        .with_spec_id(0)
        .add_partition_field(2, "tenant", Transform::Identity)?
        .add_partition_field(3, "day", Transform::Identity)?
        .add_partition_field(4, "active", Transform::Identity)?
        .build();
    let sort_order = SortOrder::builder()
        .with_order_id(1)
        .with_sort_field(
            SortField::builder()
                .source_id(1)
                .transform(Transform::Identity)
                .direction(SortDirection::Ascending)
                .null_order(NullOrder::Last)
                .build(),
        )
        .build(&schema)?;
    let uuid = Uuid::from_u128(0x5001);
    let location = "memory://part".to_owned();
    let metadata_location = format!("{location}/metadata/00000-{uuid}.metadata.json");
    let metadata = with_last_updated_ms(
        &TableMetadataBuilder::new(
            schema,
            spec,
            sort_order,
            location,
            FormatVersion::V3,
            HashMap::new(),
        )?
        .assign_uuid(uuid)
        .build()?
        .metadata,
        0,
    )?;

    Table::builder()
        .runtime(iceberg::Runtime::try_current()?)
        .identifier(ident.clone())
        .metadata(metadata)
        .metadata_location(metadata_location)
        .file_io(file_io)
        .build()
}

fn upsert_table(ident: &TableIdent, file_io: FileIO) -> iceberg::Result<Table> {
    let schema = Schema::builder()
        .with_schema_id(0)
        .with_fields([
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::optional(2, "value", Type::Primitive(PrimitiveType::String)).into(),
        ])
        .with_identifier_field_ids([1])
        .build()?;
    let uuid = Uuid::from_u128(0x5002);
    let location = "memory://upsert".to_owned();
    let metadata_location = format!("{location}/metadata/00000-{uuid}.metadata.json");
    let metadata = with_last_updated_ms(
        &TableMetadataBuilder::new(
            schema,
            UnboundPartitionSpec::default(),
            SortOrder::unsorted_order(),
            location,
            FormatVersion::V3,
            HashMap::new(),
        )?
        .assign_uuid(uuid)
        .build()?
        .metadata,
        0,
    )?;

    Table::builder()
        .runtime(iceberg::Runtime::try_current()?)
        .identifier(ident.clone())
        .metadata(metadata)
        .metadata_location(metadata_location)
        .file_io(file_io)
        .build()
}

fn build_partitioned_data_file(
    table: &Table,
    spec_id: i32,
    idx: usize,
) -> Result<DataFile, Box<dyn std::error::Error>> {
    let tenant = if idx.is_multiple_of(2) {
        Some(Literal::string(format!("t-{}", idx % 4)))
    } else {
        None
    };
    let partition = Struct::from_iter([
        tenant,
        Some(Literal::int(20260 + (idx % 3) as i32)),
        Some(Literal::bool(idx.is_multiple_of(3))),
    ]);
    let base = (idx * 10) as i64;

    Ok(DataFileBuilder::default()
        .content(DataContentType::Data)
        .file_path(format!(
            "{}/data/part-{idx:04}.parquet",
            table.metadata().location()
        ))
        .file_format(DataFileFormat::Parquet)
        .partition_spec_id(spec_id)
        .partition(partition)
        .record_count(10)
        .file_size_in_bytes(512 + idx as u64)
        .sort_order_id(1)
        .column_sizes(HashMap::from([(1, 128), (2, 256)]))
        .value_counts(HashMap::from([(1, 10), (2, 10)]))
        .null_value_counts(HashMap::from([(1, 0), (2, u64::from(idx % 2 == 1))]))
        .lower_bounds(HashMap::from([(1, Datum::long(base))]))
        .upper_bounds(HashMap::from([(1, Datum::long(base + 9))]))
        .build()?)
}

fn build_upsert_data_file(
    path: &str,
    rows: u64,
    min_id: i64,
    max_id: i64,
) -> Result<DataFile, Box<dyn std::error::Error>> {
    Ok(DataFileBuilder::default()
        .content(DataContentType::Data)
        .file_path(path.into())
        .file_format(DataFileFormat::Parquet)
        .partition_spec_id(0)
        .partition(Struct::empty())
        .record_count(rows)
        .file_size_in_bytes(256)
        .lower_bounds(HashMap::from([(1, Datum::long(min_id))]))
        .upper_bounds(HashMap::from([(1, Datum::long(max_id))]))
        .build()?)
}

fn build_dv_file(
    path: &str,
    target: &str,
    cardinality: u64,
) -> Result<DataFile, Box<dyn std::error::Error>> {
    Ok(DataFileBuilder::default()
        .content(DataContentType::PositionDeletes)
        .file_path(path.into())
        .file_format(DataFileFormat::Puffin)
        .partition_spec_id(0)
        .partition(Struct::empty())
        .record_count(cardinality)
        .file_size_in_bytes(96)
        .referenced_data_file(Some(target.into()))
        .content_offset(Some(4))
        .content_size_in_bytes(Some(32))
        .build()?)
}

async fn apply_commit(
    catalog: &RestCatalog,
    ident: &TableIdent,
    commit: PreparedCommit,
) -> iceberg::Result<Table> {
    catalog
        .update_table(
            TableCommit::builder()
                .ident(ident.clone())
                .requirements(commit.requirements)
                .updates(commit.updates)
                .build(),
        )
        .await
}

fn summarize_data_file(file: &DataFile) -> ManifestFileSummary {
    ManifestFileSummary {
        path: file.file_path().to_owned(),
        rows: file.record_count(),
        size: file.file_size_in_bytes(),
        partition: file
            .partition()
            .fields()
            .iter()
            .map(|value| value.as_ref().map(|lit| format!("{lit:?}")))
            .collect(),
        sort_order_id: file.sort_order_id(),
        column_sizes: file.column_sizes().iter().map(|(&k, &v)| (k, v)).collect(),
        value_counts: file.value_counts().iter().map(|(&k, &v)| (k, v)).collect(),
        null_value_counts: file
            .null_value_counts()
            .iter()
            .map(|(&k, &v)| (k, v))
            .collect(),
        lower_bounds: file
            .lower_bounds()
            .iter()
            .map(|(&k, v)| (k, v.to_string()))
            .collect(),
        upper_bounds: file
            .upper_bounds()
            .iter()
            .map(|(&k, v)| (k, v.to_string()))
            .collect(),
    }
}
