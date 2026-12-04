use std::{collections::HashMap, sync::Arc};

use iceberg::{
    Catalog, CatalogBuilder, TableCommit, TableIdent, TableRequirement, TableUpdate,
    io::MemoryStorageFactory,
    spec::{
        DataContentType, DataFile, DataFileBuilder, DataFileFormat, FormatVersion, MAIN_BRANCH,
        ManifestListWriter, ManifestWriterBuilder, Operation, Snapshot, SnapshotReference,
        SnapshotRetention, Struct, Summary,
    },
    table::Table,
    transaction::Transaction,
};
use iceberg_catalog_rest::{REST_CATALOG_PROP_URI, RestCatalog, RestCatalogBuilder};
use se_iceberg::{
    publication::prepare_upsert,
    rewrite::{ExternalSnapshotOutcome, inspect_external_snapshots},
    testing::{MockRestCatalog, test_table},
};
use uuid::Uuid;

const RECON_PROP: &str = "airfoil.reconciliation-id";
const REV_PROP: &str = "airfoil.revision";

#[tokio::test]
async fn classifies_pure_replace_compaction_and_chained_rewrites()
-> Result<(), Box<dyn std::error::Error>> {
    let server = MockRestCatalog::start().await?;
    let ident = TableIdent::from_strs(["test", "upsert"])?;
    let table = test_table(ident.clone(), Uuid::from_u128(1), FormatVersion::V3, HashMap::new())?;
    server.put_table(table);
    let catalog = rest_catalog(&server.uri()).await?;

    // Snapshot 1: initial data files F1, F2.
    let t0 = server.table(&ident).ok_or("missing table")?;
    let f1 = data_file("memory://table/data/f1.parquet", 3)?;
    let f2 = data_file("memory://table/data/f2.parquet", 2)?;
    let t1 = append_files(&catalog, &server, &t0, vec![f1.clone(), f2.clone()], HashMap::new()).await?;

    // Snapshot 2: add DV1 targeting F1.
    let dv1 = dv_file(
        "memory://table/data/dv1.puffin",
        "memory://table/data/f1.parquet",
        1,
    )?;
    let t2 = upsert_commit(&catalog, &server, &t1, vec![], vec![dv1.clone()], vec![], HashMap::new()).await?;
    let base_snap = t2.metadata().current_snapshot_id();

    // Snapshot 3 (external Replace): compact F1 + DV1 into F_compacted_1 (F2 untouched).
    let f_c1 = data_file("memory://table/data/compacted-1.parquet", 2)?;
    let t3 = replace_commit(&catalog, &server, &t2, vec![f_c1.clone(), f2.clone()], vec![]).await?;

    // Snapshot 4 (second chained external Replace): compact F_compacted_1 + F2 into F_compacted_2.
    let f_c2 = data_file("memory://table/data/compacted-2.parquet", 4)?;
    let t4 = replace_commit(&catalog, &server, &t3, vec![f_c2.clone()], vec![]).await?;

    let outcome = inspect_external_snapshots(
        &t4,
        base_snap,
        (RECON_PROP, "plan-99"),
        (REV_PROP, "5"),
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
            .map(|f| f.file_path())
            .collect::<Vec<_>>(),
        rewrite
            .added_data_files
            .iter()
            .map(|f| f.file.file_path())
            .collect::<Vec<_>>(),
        rewrite
            .removed_delete_files
            .iter()
            .map(|f| f.file_path())
            .collect::<Vec<_>>(),
        rewrite
            .added_delete_files
            .iter()
            .map(|f| f.file_path())
            .collect::<Vec<_>>(),
    );

    insta::assert_yaml_snapshot!(summary, @r#"
    - true
    - true
    - - "memory://table/data/f1.parquet"
      - "memory://table/data/f2.parquet"
    - - "memory://table/data/compacted-2.parquet"
    - - "memory://table/data/dv1.puffin"
    - []
    "#);

    Ok(())
}

#[tokio::test]
async fn detects_already_published_commit_even_after_subsequent_compaction()
-> Result<(), Box<dyn std::error::Error>> {
    let server = MockRestCatalog::start().await?;
    let ident = TableIdent::from_strs(["test", "events"])?;
    let table = test_table(ident.clone(), Uuid::from_u128(2), FormatVersion::V3, HashMap::new())?;
    server.put_table(table);
    let catalog = rest_catalog(&server.uri()).await?;

    let t0 = server.table(&ident).ok_or("missing table")?;
    let f1 = data_file("memory://table/data/f1.parquet", 2)?;
    let t1 = append_files(&catalog, &server, &t0, vec![f1.clone()], HashMap::new()).await?;
    let base_snap = t1.metadata().current_snapshot_id();

    // Our reconciliation commits snapshot S2 with our markers.
    let f2 = data_file("memory://table/data/f2.parquet", 3)?;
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

    // External engine immediately compacts S2 -> S3.
    let f_comp = data_file("memory://table/data/comp.parquet", 5)?;
    let t3 = replace_commit(&catalog, &server, &t2, vec![f_comp], vec![]).await?;

    let outcome = inspect_external_snapshots(
        &t3,
        base_snap,
        (RECON_PROP, "plan-abc"),
        (REV_PROP, "2"),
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
    let server = MockRestCatalog::start().await?;
    let ident = TableIdent::from_strs(["test", "conflicts"])?;
    let table = test_table(ident.clone(), Uuid::from_u128(3), FormatVersion::V3, HashMap::new())?;
    server.put_table(table);
    let catalog = rest_catalog(&server.uri()).await?;

    let t0 = server.table(&ident).ok_or("missing table")?;
    let f1 = data_file("memory://table/data/f1.parquet", 3)?;
    let t1 = append_files(&catalog, &server, &t0, vec![f1.clone()], HashMap::new()).await?;
    let dv1 = dv_file(
        "memory://table/data/dv1.puffin",
        "memory://table/data/f1.parquet",
        1,
    )?;
    let t2 = upsert_commit(&catalog, &server, &t1, vec![], vec![dv1], vec![], HashMap::new()).await?;
    let base_snap = t2.metadata().current_snapshot_id();

    // Case 1: external Append modifies data -> Conflict.
    let f_ext = data_file("memory://table/data/external.parquet", 1)?;
    let t_append = append_files(&catalog, &server, &t2, vec![f_ext], HashMap::new()).await?;
    let append_outcome =
        inspect_external_snapshots(&t_append, base_snap, (RECON_PROP, "p1"), (REV_PROP, "2"))
            .await?;

    // Reset mock server back to t2 for Case 2.
    server.put_table(t2.clone());

    // Case 2: external Replace drops DV on untouched F1 without replacing it -> Conflict.
    let t_drop_dv = replace_commit(&catalog, &server, &t2, vec![f1.clone()], vec![]).await?;
    let drop_dv_outcome =
        inspect_external_snapshots(&t_drop_dv, base_snap, (RECON_PROP, "p1"), (REV_PROP, "2"))
            .await?;

    // Reset mock server back to t1 for Case 3.
    server.put_table(t1.clone());

    // Case 3: external Replace adds data file without removing any -> Conflict.
    let f_extra = data_file("memory://table/data/extra.parquet", 1)?;
    let t_add_only = replace_commit(
        &catalog,
        &server,
        &t1,
        vec![f1.clone(), f_extra],
        vec![],
    )
    .await?;
    let add_only_outcome = inspect_external_snapshots(
        &t_add_only,
        t1.metadata().current_snapshot_id(),
        (RECON_PROP, "p1"),
        (REV_PROP, "2"),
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

async fn rest_catalog(uri: &str) -> iceberg::Result<RestCatalog> {
    RestCatalogBuilder::default()
        .with_storage_factory(Arc::new(MemoryStorageFactory))
        .load("test", HashMap::from([(REST_CATALOG_PROP_URI.into(), uri.into())]))
        .await
}

fn data_file(path: &str, rows: u64) -> Result<DataFile, Box<dyn std::error::Error>> {
    Ok(DataFileBuilder::default()
        .content(DataContentType::Data)
        .file_path(path.into())
        .file_format(DataFileFormat::Parquet)
        .partition(Struct::empty())
        .partition_spec_id(0)
        .record_count(rows)
        .file_size_in_bytes(128)
        .build()?)
}

fn dv_file(path: &str, target: &str, rows: u64) -> Result<DataFile, Box<dyn std::error::Error>> {
    Ok(DataFileBuilder::default()
        .content(DataContentType::PositionDeletes)
        .file_path(path.into())
        .file_format(DataFileFormat::Puffin)
        .partition(Struct::empty())
        .partition_spec_id(0)
        .record_count(rows)
        .file_size_in_bytes(128)
        .referenced_data_file(Some(target.into()))
        .content_offset(Some(4))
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
    let mut action = Transaction::new(table)
        .fast_append()
        .set_commit_uuid(Uuid::new_v4())
        .set_snapshot_properties(properties)
        .add_data_files(files)
        .prepare(table)
        .await?;
    catalog
        .update_table(
            TableCommit::builder()
                .ident(table.identifier().clone())
                .requirements(action.take_requirements())
                .updates(action.take_updates())
                .build(),
        )
        .await?;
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
    let prepared = prepare_upsert(
        table,
        Uuid::new_v4(),
        data_files,
        added_vectors,
        removed_vectors,
        properties,
    )
    .await?;
    catalog
        .update_table(
            TableCommit::builder()
                .ident(table.identifier().clone())
                .requirements(vec![
                    TableRequirement::UuidMatch {
                        uuid: table.metadata().uuid(),
                    },
                    TableRequirement::RefSnapshotIdMatch {
                        r#ref: MAIN_BRANCH.into(),
                        snapshot_id: table.metadata().current_snapshot_id(),
                    },
                ])
                .updates(prepared.updates)
                .build(),
        )
        .await?;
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
    let metadata = table.metadata();
    let token = Uuid::new_v4();
    let snapshot_id = i64::from_be_bytes(token.as_bytes()[..8].try_into()?) & i64::MAX;
    let sequence = metadata.next_sequence_number();
    let root = format!(
        "{}/metadata/{token}",
        metadata.location().trim_end_matches('/')
    );
    let mut manifests = Vec::new();
    for (files, is_deletes) in [(live_data, false), (live_deletes, true)] {
        if files.is_empty() {
            continue;
        }
        let builder = ManifestWriterBuilder::new(
            table
                .file_io()
                .new_output(format!("{root}-{}.avro", manifests.len()))?,
            Some(snapshot_id),
            metadata.current_schema().clone(),
            metadata.default_partition_spec().as_ref().clone(),
        );
        let mut writer = if is_deletes {
            builder.build_v3_deletes()
        } else {
            builder.build_v3_data()
        };
        for file in files {
            writer.add_file(file, sequence)?;
        }
        manifests.push(writer.write_manifest_file().await?);
    }
    let manifest_list = format!("{root}-list.avro");
    let mut writer = ManifestListWriter::v3(
        table.file_io().new_output(&manifest_list)?.writer().await?,
        snapshot_id,
        metadata.current_snapshot_id(),
        sequence,
        Some(metadata.next_row_id()),
    );
    writer.add_manifests(manifests.into_iter())?;
    let assigned_rows = writer.next_row_id().ok_or("missing row ids")? - metadata.next_row_id();
    writer.close().await?;

    let snapshot = Snapshot::builder()
        .with_snapshot_id(snapshot_id)
        .with_parent_snapshot_id(metadata.current_snapshot_id())
        .with_sequence_number(sequence)
        .with_schema_id(metadata.current_schema_id())
        .with_manifest_list(manifest_list)
        .with_timestamp_ms(metadata.last_updated_ms() + 1)
        .with_row_range(metadata.next_row_id(), assigned_rows)
        .with_summary(Summary {
            operation: Operation::Replace,
            additional_properties: HashMap::new(),
        })
        .build();

    catalog
        .update_table(
            TableCommit::builder()
                .ident(table.identifier().clone())
                .requirements(vec![
                    TableRequirement::UuidMatch {
                        uuid: metadata.uuid(),
                    },
                    TableRequirement::RefSnapshotIdMatch {
                        r#ref: MAIN_BRANCH.into(),
                        snapshot_id: metadata.current_snapshot_id(),
                    },
                ])
                .updates(vec![
                    TableUpdate::AddSnapshot { snapshot },
                    TableUpdate::SetSnapshotRef {
                        ref_name: MAIN_BRANCH.into(),
                        reference: SnapshotReference::new(
                            snapshot_id,
                            SnapshotRetention::branch(None, None, None),
                        ),
                    },
                ])
                .build(),
        )
        .await?;
    Ok(server
        .table(table.identifier())
        .ok_or("missing updated table")?)
}
