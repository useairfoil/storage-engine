mod common;

use std::{collections::HashMap, sync::Arc};

use arrow_array::{Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema as ArrowSchema};
use common::{WorkerHarness, write_parquet};
use iceberg::{
    Catalog, TableCommit, TableIdent,
    spec::{
        DataContentType, DataFileBuilder, DataFileFormat, NestedField, PrimitiveType, Schema,
        SortOrder, Struct, Type,
    },
    transaction::Transaction,
};
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;
use se_common::id::IdGenerator;
use se_iceberg::testing::{live_manifest_files, read_and_verify_dv};
use uuid::Uuid;

#[tokio::test]
async fn worker_rebases_upsert_table_across_external_compaction_and_subsequent_upserts()
-> Result<(), Box<dyn std::error::Error>> {
    let mut harness = WorkerHarness::start().await?;
    let ident = TableIdent::from_strs(["test", "users"])?;
    let table_uuid = Uuid::from_u128(101);
    let table = harness
        .create_table(
            ident.clone(),
            table_uuid,
            user_schema(true)?,
            SortOrder::unsorted_order(),
            HashMap::new(),
        )
        .await?;

    // 1. Ingest batch 1 (id=1,2,3) and let worker materialize + reconcile -> S1.
    harness.start_workers(1);
    harness
        .ingest_batch(
            table_uuid,
            &ident,
            user_batch(vec![1, 2, 3], vec!["Alice", "Bob", "Carol"])?,
        )
        .await?;
    harness.wait_for_reconciled(table_uuid, 1).await?;

    // 2. Ingest batch 2 (update id=2 -> "Bob2", insert id=4) -> S2 (F1 + F2 + DV1(F1)).
    harness
        .ingest_batch(
            table_uuid,
            &ident,
            user_batch(vec![2, 4], vec!["Bob2", "Dave"])?,
        )
        .await?;
    harness.wait_for_reconciled(table_uuid, 2).await?;

    let s2_table = harness.server.table(&ident).ok_or("missing S2")?;
    let (s2_data, s2_dvs) = live_manifest_files(&s2_table).await?;
    assert_eq!(s2_data.len(), 2);
    assert_eq!(s2_dvs.len(), 1);
    let f1_path = s2_dvs[0]
        .referenced_data_file()
        .ok_or("missing F1 target")?;
    let f2 = s2_data
        .iter()
        .find(|f| f.file_path() != f1_path)
        .ok_or("missing F2")?
        .clone();

    // Pause worker so rev 3 is materialized BEFORE external compaction runs, then reconciled AFTER.
    harness.stop_workers().await;

    // 3. Ingest batch 3 (update id=1 -> "Alice2", insert id=5) and run Materialize only.
    harness
        .ingest_batch(
            table_uuid,
            &ident,
            user_batch(vec![1, 5], vec!["Alice2", "Eve"])?,
        )
        .await?;
    harness.start_workers(1);
    harness.wait_for_desired(table_uuid, 3).await?;
    harness.stop_workers().await;

    let pre_compaction = harness
        .metadata
        .debug_table(&harness.catalog_id, table_uuid)
        .await?;
    assert_eq!(pre_compaction.state.reconciled_revision, 2);
    assert_eq!(pre_compaction.state.desired_revision, 3);

    // 4. External engine compacts F1 (dropping deleted id=2) into F_compacted with reversed rows.
    let compacted_path = format!(
        "{}/data/s3-tables-compacted.parquet",
        table.metadata().location().trim_end_matches('/')
    );
    let compacted_file = write_parquet(
        &s2_table,
        &compacted_path,
        &compacted_user_batch(vec![3, 1], vec!["Carol", "Alice"])?,
    )
    .await?;
    let s3_table = harness
        .commit_external_replace(&s2_table, vec![compacted_file, f2], vec![])
        .await?;
    let s3_id = s3_table
        .metadata()
        .current_snapshot_id()
        .ok_or("missing S3")?;

    // 5. Restart worker: Reconcile detects S3 -> RebaseIndex remaps pk-index & rewrites DV -> commits on S3.
    harness.start_workers(1);
    harness.wait_for_reconciled(table_uuid, 4).await?;

    let s4_table = harness.server.table(&ident).ok_or("missing S4")?;
    assert_eq!(
        s4_table
            .metadata()
            .current_snapshot()
            .and_then(|s| s.parent_snapshot_id()),
        Some(s3_id)
    );
    let (s4_data, s4_dvs) = live_manifest_files(&s4_table).await?;
    assert_eq!(s4_data.len(), 3);
    assert!(!s4_data.iter().any(|f| f.file_path() == f1_path));
    assert_eq!(s4_dvs.len(), 1);
    assert_eq!(
        s4_dvs[0].referenced_data_file().as_deref(),
        Some(compacted_path.as_str())
    );
    let positions: Vec<u64> = read_and_verify_dv(&s4_table, &s4_dvs[0])
        .await?
        .iter()
        .collect();
    insta::assert_compact_debug_snapshot!(positions, @"[1]");

    // 6. Update id=3 -> "Carol2" (remapped to F_compacted@0); DV must cumulatively delete [0, 1].
    harness
        .ingest_batch(table_uuid, &ident, user_batch(vec![3], vec!["Carol2"])?)
        .await?;
    harness.wait_for_reconciled(table_uuid, 5).await?;

    let s5_table = harness.server.table(&ident).ok_or("missing S5")?;
    let (s5_data, s5_dvs) = live_manifest_files(&s5_table).await?;
    assert_eq!(s5_data.len(), 4);
    assert_eq!(s5_dvs.len(), 1);
    assert_eq!(
        s5_dvs[0].referenced_data_file().as_deref(),
        Some(compacted_path.as_str())
    );
    let positions: Vec<u64> = read_and_verify_dv(&s5_table, &s5_dvs[0])
        .await?
        .iter()
        .collect();
    insta::assert_compact_debug_snapshot!(positions, @"[0, 1]");

    harness.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn worker_halts_table_on_external_non_replace_snapshot_conflict()
-> Result<(), Box<dyn std::error::Error>> {
    let mut harness = WorkerHarness::start().await?;
    let ident = TableIdent::from_strs(["test", "events"])?;
    let table_uuid = Uuid::from_u128(102);
    harness
        .create_table(
            ident.clone(),
            table_uuid,
            user_schema(false)?,
            SortOrder::unsorted_order(),
            HashMap::new(),
        )
        .await?;

    harness.start_workers(1);
    harness
        .ingest_batch(table_uuid, &ident, user_batch(vec![1], vec!["one"])?)
        .await?;
    harness.wait_for_reconciled(table_uuid, 1).await?;
    harness.stop_workers().await;

    // External engine appends data directly (Operation::Append, not Replace).
    let s1 = harness.server.table(&ident).ok_or("missing S1")?;
    let ext_file = DataFileBuilder::default()
        .content(DataContentType::Data)
        .file_path("memory://events/data/external.parquet".into())
        .file_format(DataFileFormat::Parquet)
        .partition(Struct::empty())
        .partition_spec_id(0)
        .record_count(1)
        .file_size_in_bytes(64)
        .build()?;
    let commit_uuid = harness.rng.rng().gen_uuid();
    let mut action = Transaction::new(&s1)
        .fast_append()
        .set_commit_uuid(commit_uuid)
        .add_data_files(vec![ext_file])
        .prepare(&s1)
        .await?;
    harness
        .catalog
        .update_table(
            TableCommit::builder()
                .ident(ident.clone())
                .requirements(action.take_requirements())
                .updates(action.take_updates())
                .build(),
        )
        .await?;

    // Worker must detect the non-Replace conflict and halt the table.
    harness
        .ingest_batch(table_uuid, &ident, user_batch(vec![2], vec!["two"])?)
        .await?;
    harness.start_workers(1);
    harness.wait_for_halted(table_uuid).await?;

    let status = harness
        .metadata
        .table_status(&harness.catalog_id, table_uuid)
        .await?;
    insta::assert_yaml_snapshot!(
        (
            status.health,
            status.ingestion.reconciliation.failure.map(|f| f.code),
        ),
        @"
    - failing
    - reconciliation_conflict
    "
    );

    harness.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn worker_rebases_append_table_directly_across_external_compaction()
-> Result<(), Box<dyn std::error::Error>> {
    let mut harness = WorkerHarness::start().await?;
    let ident = TableIdent::from_strs(["test", "logs"])?;
    let table_uuid = Uuid::from_u128(103);
    let table = harness
        .create_table(
            ident.clone(),
            table_uuid,
            user_schema(false)?,
            SortOrder::unsorted_order(),
            HashMap::new(),
        )
        .await?;

    harness.start_workers(1);
    harness
        .ingest_batch(table_uuid, &ident, user_batch(vec![1, 2], vec!["a", "b"])?)
        .await?;
    harness.wait_for_reconciled(table_uuid, 1).await?;
    harness.stop_workers().await;

    // External engine compacts S1 -> S2 (Operation::Replace).
    let s1_table = harness.server.table(&ident).ok_or("missing S1")?;
    let compacted_path = format!(
        "{}/data/compacted-logs.parquet",
        table.metadata().location().trim_end_matches('/')
    );
    let compacted_file = write_parquet(
        &s1_table,
        &compacted_path,
        &compacted_user_batch(vec![1, 2], vec!["a", "b"])?,
    )
    .await?;
    let s2_table = harness
        .commit_external_replace(&s1_table, vec![compacted_file], vec![])
        .await?;
    let s2_id = s2_table
        .metadata()
        .current_snapshot_id()
        .ok_or("missing S2")?;

    // Worker must detect S2, rebase directly without index rebase, and commit on S2.
    harness
        .ingest_batch(table_uuid, &ident, user_batch(vec![3], vec!["c"])?)
        .await?;
    harness.start_workers(1);
    harness.wait_for_reconciled(table_uuid, 2).await?;

    let s3_table = harness.server.table(&ident).ok_or("missing S3")?;
    assert_eq!(
        s3_table
            .metadata()
            .current_snapshot()
            .and_then(|s| s.parent_snapshot_id()),
        Some(s2_id)
    );
    let (s3_data, s3_dvs) = live_manifest_files(&s3_table).await?;
    assert_eq!(s3_data.len(), 2);
    assert!(s3_dvs.is_empty());

    let debug = harness
        .metadata
        .debug_table(&harness.catalog_id, table_uuid)
        .await?;
    assert_eq!(debug.state.index_rebase_seq, 0);
    assert!(debug.state.last_index_delta.is_none());

    harness.shutdown().await?;
    Ok(())
}

fn user_schema(upsert: bool) -> iceberg::Result<Schema> {
    let mut builder = Schema::builder().with_fields([
        NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
        NestedField::required(2, "name", Type::Primitive(PrimitiveType::String)).into(),
    ]);
    if upsert {
        builder = builder.with_identifier_field_ids([1]);
    }
    builder.build()
}

fn user_batch(ids: Vec<i64>, names: Vec<&str>) -> Result<RecordBatch, Box<dyn std::error::Error>> {
    let schema = Arc::new(ArrowSchema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, false),
    ]));
    Ok(RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(StringArray::from(names)),
        ],
    )?)
}

fn compacted_user_batch(
    ids: Vec<i64>,
    names: Vec<&str>,
) -> Result<RecordBatch, Box<dyn std::error::Error>> {
    let schema = Arc::new(ArrowSchema::new(vec![
        Field::new("name", DataType::Utf8, false).with_metadata(HashMap::from([(
            PARQUET_FIELD_ID_META_KEY.into(),
            "2".into(),
        )])),
        Field::new("id", DataType::Int64, false).with_metadata(HashMap::from([(
            PARQUET_FIELD_ID_META_KEY.into(),
            "1".into(),
        )])),
    ]));
    Ok(RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(names)),
            Arc::new(Int64Array::from(ids)),
        ],
    )?)
}
