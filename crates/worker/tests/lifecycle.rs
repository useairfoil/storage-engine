mod common;

use std::{
    collections::{BTreeMap, HashMap},
    sync::Arc,
    time::Duration,
};

use arrow_array::{Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema as ArrowSchema};
use async_trait::async_trait;
use common::{
    WorkerHarness, assert_long_bounds, assert_map_eq, read_parquet_batches, verify_snapshot_files,
};
use iceberg::{
    TableIdent,
    spec::{FormatVersion, NestedField, PrimitiveType, Schema, SortOrder, Type},
};
use iceberg_catalog_rest::RestCatalog;
use se_common::{clock::SystemClock, id::IdGenerator};
use se_iceberg::testing::{CommitFault, test_table_with_schema};
use se_metadata_client::{
    CatalogConfig, CatalogId, ClaimTaskResponse, Heartbeat, InProcessMetadataClient,
    MetadataClient, TablePatch, TaskCompletion, TaskFailureCode, TaskToken,
};
use se_wal::{BatchDescriptor, BatchMetadata};
use se_worker::{Worker, WorkerOptions};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct EventRow {
    id: i64,
    value: Option<String>,
    region: Option<String>,
}

struct BlockingWalReadClient {
    inner: Arc<InProcessMetadataClient>,
    entered_read: Notify,
    hold_read: Notify,
}

#[tokio::test]
async fn append_v2_recovers_from_uncertain_commits_and_garbage_collects_wal()
-> Result<(), Box<dyn std::error::Error>> {
    let mut harness = WorkerHarness::start().await?;
    let ident = TableIdent::from_strs(["test", "append_v2_faults"])?;
    let table_uuid = Uuid::from_u128(0x2001);
    harness
        .create_table_with_version(
            ident.clone(),
            table_uuid,
            v0_schema(false)?,
            SortOrder::unsorted_order(),
            FormatVersion::V2,
            HashMap::new(),
        )
        .await?;

    let mut oracle = Vec::new();
    let batch1 = vec![
        event(1, Some("a"), None),
        event(1, Some("a"), None),
        event(2, None, None),
    ];
    oracle.extend(batch1.iter().cloned());
    harness
        .ingest_batch(table_uuid, &ident, v0_batch(&batch1, false)?)
        .await?;

    let wal_prefix = harness.table_prefix(table_uuid).join("wal");
    assert!(!harness.list_objects(&wal_prefix).await?.is_empty());

    // Fault 1: HTTP 500 BEFORE catalog applies commit — worker retries cleanly.
    harness
        .server
        .fail_next_commit(CommitFault::FailBeforeApply);
    harness.start_workers(1);
    let rev = harness.wait_for_reconciled(table_uuid, 1).await?;
    assert_append_oracle(&harness.catalog, &ident, &oracle).await?;

    // Fault 2: HTTP 500 AFTER catalog applies commit — worker detects AlreadyPublished without duplicates.
    let batch2 = vec![event(3, Some("c"), None), event(4, Some("d"), None)];
    oracle.extend(batch2.iter().cloned());
    harness
        .ingest_batch(table_uuid, &ident, v0_batch(&batch2, false)?)
        .await?;
    harness.server.fail_next_commit(CommitFault::ApplyThenFail);
    harness.wait_for_reconciled(table_uuid, rev + 1).await?;
    assert_append_oracle(&harness.catalog, &ident, &oracle).await?;

    // Advance past WAL_CLEANUP_DELAY (60s) so GarbageCollectWal deletes published WAL objects.
    harness.advance(Duration::from_secs(65)).await;
    harness.wait_for_wal_gc(table_uuid).await?;
    assert!(
        harness.list_objects(&wal_prefix).await?.is_empty(),
        "expected WAL GC to delete all published WAL objects"
    );
    assert_append_oracle(&harness.catalog, &ident, &oracle).await?;

    harness.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn upsert_recovers_from_uncertain_dv_replacement_commits()
-> Result<(), Box<dyn std::error::Error>> {
    let mut harness = WorkerHarness::start().await?;
    let ident = TableIdent::from_strs(["test", "upsert_commit_faults"])?;
    let table_uuid = Uuid::from_u128(0x2005);
    harness
        .create_table(
            ident.clone(),
            table_uuid,
            v0_schema(true)?,
            SortOrder::unsorted_order(),
            HashMap::new(),
        )
        .await?;

    let mut oracle = BTreeMap::new();
    let batch1 = vec![
        event(1, Some("a1"), None),
        event(2, Some("b1"), None),
        event(3, Some("c1"), None),
    ];
    record_upsert(&mut oracle, &batch1);
    harness
        .ingest_batch(table_uuid, &ident, v0_batch(&batch1, false)?)
        .await?;

    harness.start_workers(1);
    let rev = harness.wait_for_reconciled(table_uuid, 1).await?;
    assert_upsert_oracle(&harness.catalog, &ident, &oracle).await?;

    // Inject BOTH FailBeforeApply and ApplyThenFail on a DV-emitting overwrite commit.
    let batch2 = vec![event(1, Some("a2"), None), event(4, Some("d1"), None)];
    record_upsert(&mut oracle, &batch2);
    harness
        .ingest_batch(table_uuid, &ident, v0_batch(&batch2, false)?)
        .await?;
    harness
        .server
        .fail_next_commit(CommitFault::FailBeforeApply);
    harness.server.fail_next_commit(CommitFault::ApplyThenFail);
    let rev = harness.wait_for_reconciled(table_uuid, rev + 1).await?;
    assert_upsert_oracle(&harness.catalog, &ident, &oracle).await?;

    // Subsequent overwrite targeting the SAME initial file must cumulatively replace the DV.
    let batch3 = vec![event(2, None, None), event(1, Some("a3"), None)];
    record_upsert(&mut oracle, &batch3);
    harness
        .ingest_batch(table_uuid, &ident, v0_batch(&batch3, false)?)
        .await?;
    harness.wait_for_reconciled(table_uuid, rev + 1).await?;
    assert_upsert_oracle(&harness.catalog, &ident, &oracle).await?;

    harness.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn append_table_splits_ranges_across_schema_evolution_and_reordered_columns()
-> Result<(), Box<dyn std::error::Error>> {
    let mut harness = WorkerHarness::start().await?;
    let ident = TableIdent::from_strs(["test", "append_schema_evo"])?;
    let table_uuid = Uuid::from_u128(0x2002);
    harness
        .create_table(
            ident.clone(),
            table_uuid,
            v0_schema(false)?,
            SortOrder::unsorted_order(),
            HashMap::new(),
        )
        .await?;

    let mut oracle = Vec::new();

    // Batch 1 (schema 0, columns reversed vs Iceberg schema).
    let batch1 = vec![event(10, Some("v0-first"), None), event(11, None, None)];
    oracle.extend(batch1.iter().cloned());
    harness
        .ingest_batch_with_schema(table_uuid, &ident, 0, v0_batch(&batch1, true)?)
        .await?;

    harness.evolve_schema(&ident, v1_schema(false)?).await?;

    // Queue both a remaining schema-0 batch and a schema-1 batch before workers wake up.
    let batch2_v0 = vec![event(12, Some("v0-late"), None)];
    oracle.extend(batch2_v0.iter().cloned());
    harness
        .ingest_batch_with_schema(table_uuid, &ident, 0, v0_batch(&batch2_v0, false)?)
        .await?;

    let batch3_v1 = vec![
        event(20, Some("v1-row"), Some("eu-west")),
        event(21, None, None),
        event(22, Some("v1-us"), Some("us-east")),
    ];
    oracle.extend(batch3_v1.iter().cloned());
    harness
        .ingest_batch_with_schema(table_uuid, &ident, 1, v1_batch(&batch3_v1)?)
        .await?;

    harness.start_workers(1);
    harness.wait_for_reconciled(table_uuid, 2).await?;
    assert_append_oracle(&harness.catalog, &ident, &oracle).await?;

    harness.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn upsert_table_evolves_non_identifier_columns_and_rejects_identifier_changes()
-> Result<(), Box<dyn std::error::Error>> {
    let mut harness = WorkerHarness::start().await?;
    let ident = TableIdent::from_strs(["test", "upsert_schema_evo"])?;
    let table_uuid = Uuid::from_u128(0x2006);
    harness
        .create_table(
            ident.clone(),
            table_uuid,
            v0_schema(true)?,
            SortOrder::unsorted_order(),
            HashMap::new(),
        )
        .await?;

    let mut oracle = BTreeMap::new();
    let batch1 = vec![
        event(1, Some("v0-one"), None),
        event(2, Some("v0-two"), None),
    ];
    record_upsert(&mut oracle, &batch1);
    harness
        .ingest_batch_with_schema(table_uuid, &ident, 0, v0_batch(&batch1, true)?)
        .await?;

    harness.start_workers(1);
    let rev = harness.wait_for_reconciled(table_uuid, 1).await?;
    assert_upsert_oracle(&harness.catalog, &ident, &oracle).await?;

    // Evolve schema to v1 (adds optional "region" column; identifier field [1] unchanged).
    harness.evolve_schema(&ident, v1_schema(true)?).await?;

    // Update existing v0 key id=1 and insert new v1 key id=3; v0 key id=2 survives with region=None.
    let batch2 = vec![
        event(1, Some("v1-one"), Some("eu-west")),
        event(3, None, Some("ap-south")),
    ];
    record_upsert(&mut oracle, &batch2);
    harness
        .ingest_batch_with_schema(table_uuid, &ident, 1, v1_batch(&batch2)?)
        .await?;
    harness.wait_for_reconciled(table_uuid, rev + 1).await?;
    assert_upsert_oracle(&harness.catalog, &ident, &oracle).await?;

    // Now evolve to v2 changing the identifier field set ([1] -> [1, 4]); worker must reject & halt.
    let schema_v2 = Schema::builder()
        .with_schema_id(2)
        .with_fields([
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::optional(2, "value", Type::Primitive(PrimitiveType::String)).into(),
            NestedField::optional(3, "region", Type::Primitive(PrimitiveType::String)).into(),
            NestedField::required(4, "extra_pk", Type::Primitive(PrimitiveType::Long)).into(),
        ])
        .with_identifier_field_ids([1, 4])
        .build()?;
    harness.evolve_schema(&ident, schema_v2).await?;

    let v2_batch = RecordBatch::try_new(
        Arc::new(ArrowSchema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("value", DataType::Utf8, true),
            Field::new("region", DataType::Utf8, true),
            Field::new("extra_pk", DataType::Int64, false),
        ])),
        vec![
            Arc::new(Int64Array::from(vec![1])),
            Arc::new(StringArray::from(vec![Some("bad")])),
            Arc::new(StringArray::from(vec![Some("us")])),
            Arc::new(Int64Array::from(vec![99])),
        ],
    )?;
    harness
        .ingest_batch_with_schema(table_uuid, &ident, 2, v2_batch)
        .await?;
    let status = harness.wait_for_materialization_failure(table_uuid).await?;
    insta::assert_yaml_snapshot!(
        (
            status.health,
            status.ingestion.materialization.failure.map(|f| f.code),
        ),
        @"
    - degraded
    - materialization_error
    "
    );

    // Table contents remain untouched at the last valid v1 state.
    assert_upsert_oracle(&harness.catalog, &ident, &oracle).await?;

    harness.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn concurrent_tables_stay_isolated_through_materialization_and_deletion()
-> Result<(), Box<dyn std::error::Error>> {
    let mut harness = WorkerHarness::start().await?;
    let upsert_ident = TableIdent::from_strs(["test", "isolated_upsert"])?;
    let append_ident = TableIdent::from_strs(["test", "isolated_append"])?;
    let upsert_uuid = Uuid::from_u128(0x2003);
    let append_uuid = Uuid::from_u128(0x2007);

    harness
        .create_table(
            upsert_ident.clone(),
            upsert_uuid,
            v0_schema(true)?,
            SortOrder::unsorted_order(),
            HashMap::new(),
        )
        .await?;
    harness
        .create_table(
            append_ident.clone(),
            append_uuid,
            v0_schema(false)?,
            SortOrder::unsorted_order(),
            HashMap::new(),
        )
        .await?;

    let mut upsert_oracle = BTreeMap::new();
    let mut append_oracle = Vec::new();

    // Interleave batches across both tables on the same 2-worker pool.
    let u1 = vec![event(1, Some("u1"), None), event(2, Some("u2"), None)];
    let a1 = vec![event(10, Some("a1"), None), event(10, Some("a1"), None)];
    record_upsert(&mut upsert_oracle, &u1);
    append_oracle.extend(a1.iter().cloned());
    harness
        .ingest_batch(upsert_uuid, &upsert_ident, v0_batch(&u1, false)?)
        .await?;
    harness
        .ingest_batch(append_uuid, &append_ident, v0_batch(&a1, false)?)
        .await?;

    harness.start_workers(2);
    harness.wait_for_reconciled(upsert_uuid, 1).await?;
    let append_rev = harness.wait_for_reconciled(append_uuid, 1).await?;

    assert_upsert_oracle(&harness.catalog, &upsert_ident, &upsert_oracle).await?;
    assert_append_oracle(&harness.catalog, &append_ident, &append_oracle).await?;

    // Stop workers, queue one more WAL batch on upsert so both WAL and pk-index objects exist,
    // then delete ONLY the upsert table.
    harness.stop_workers().await;
    harness
        .ingest_batch(upsert_uuid, &upsert_ident, v0_batch(&u1, false)?)
        .await?;

    let upsert_prefix = harness.table_prefix(upsert_uuid);
    let before = harness.list_objects(&upsert_prefix).await?;
    assert!(before.iter().any(|p| p.as_ref().contains("/wal/")));
    assert!(before.iter().any(|p| p.as_ref().contains("pk-index")));

    harness
        .metadata
        .delete_table(&harness.catalog_id, upsert_uuid)
        .await?;
    harness.start_workers(2);
    harness.wait_for_deleted(upsert_uuid).await?;

    // Upsert table's WAL and pk-index objects are completely gone.
    assert!(harness.list_objects(&upsert_prefix).await?.is_empty());

    // Append table continues ingesting and reconciling without interference.
    let a2 = vec![event(11, Some("a2"), None)];
    append_oracle.extend(a2.iter().cloned());
    harness
        .ingest_batch(append_uuid, &append_ident, v0_batch(&a2, false)?)
        .await?;
    harness
        .wait_for_reconciled(append_uuid, append_rev + 1)
        .await?;
    assert_append_oracle(&harness.catalog, &append_ident, &append_oracle).await?;

    harness.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn worker_halts_on_table_uuid_mismatch() -> Result<(), Box<dyn std::error::Error>> {
    let mut harness = WorkerHarness::start().await?;
    let ident = TableIdent::from_strs(["test", "recreated_table"])?;
    let original_uuid = Uuid::from_u128(0x2004);
    let replaced_uuid = Uuid::from_u128(0x9999);
    let schema = v0_schema(false)?;
    harness
        .create_table(
            ident.clone(),
            original_uuid,
            schema.clone(),
            SortOrder::unsorted_order(),
            HashMap::new(),
        )
        .await?;

    let replacement = test_table_with_schema(
        ident.clone(),
        replaced_uuid,
        schema,
        SortOrder::unsorted_order(),
        FormatVersion::V3,
        HashMap::new(),
        harness.storage_factory.file_io(),
    )?;
    harness.server.put_table(replacement);

    let rows = vec![event(1, Some("must-not-write"), None)];
    harness
        .ingest_batch(original_uuid, &ident, v0_batch(&rows, false)?)
        .await?;

    harness.start_workers(1);
    harness.wait_for_halted(original_uuid).await?;

    let status = harness
        .metadata
        .table_status(&harness.catalog_id, original_uuid)
        .await?;
    insta::assert_yaml_snapshot!(
        (
            status.health,
            status.ingestion.materialization.failure.map(|f| f.code),
        ),
        @"
    - failing
    - table_uuid_mismatch
    "
    );
    assert_eq!(harness.server.commit_count(), 0);

    harness.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn sticky_worker_reuses_warm_index_without_fencing_and_deletes_live_cached_table()
-> Result<(), Box<dyn std::error::Error>> {
    let mut harness = WorkerHarness::start().await?;
    let ident = TableIdent::from_strs(["test", "warm_upsert"])?;
    let table_uuid = Uuid::from_u128(0x2009);
    harness
        .create_table(
            ident.clone(),
            table_uuid,
            v0_schema(true)?,
            SortOrder::unsorted_order(),
            HashMap::new(),
        )
        .await?;

    harness.start_workers(2);

    let mut oracle = BTreeMap::new();
    let wave1 = vec![event(1, Some("v1"), None), event(2, Some("v1"), None)];
    record_upsert(&mut oracle, &wave1);
    harness
        .ingest_batch(table_uuid, &ident, v0_batch(&wave1, false)?)
        .await?;
    let mut rev = harness.wait_for_reconciled(table_uuid, 1).await?;
    for _ in 0..10 {
        tokio::task::yield_now().await;
    }

    let wal_dir = harness.index_path(table_uuid).join("wal");
    let fence_wals_after_open = count_zero_byte_objects(&harness, &wal_dir).await?;

    // Run 3 additional upsert waves on the live 2-worker pool without stopping workers;
    // sticky routing + warm TableIndex cache must reuse the same SlateDB writer without fencing.
    for round in 2..=4 {
        let wave = vec![
            event(1, Some(&format!("v{round}")), None),
            event(round, Some(&format!("new-{round}")), None),
        ];
        record_upsert(&mut oracle, &wave);
        harness
            .ingest_batch(table_uuid, &ident, v0_batch(&wave, false)?)
            .await?;
        rev = harness.wait_for_reconciled(table_uuid, rev + 1).await?;
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
    }
    assert_upsert_oracle(&harness.catalog, &ident, &oracle).await?;

    let fence_wals_after_reuse = count_zero_byte_objects(&harness, &wal_dir).await?;
    assert_eq!(
        fence_wals_after_reuse, fence_wals_after_open,
        "warm TableIndex reuse must not emit cold-open SlateDB fence WALs"
    );

    // Delete the table while workers still hold the warm TableIndex in memory.
    harness
        .metadata
        .delete_table(&harness.catalog_id, table_uuid)
        .await?;
    harness.wait_for_deleted(table_uuid).await?;
    assert!(
        harness
            .list_objects(&harness.table_prefix(table_uuid))
            .await?
            .is_empty(),
        "live deletion must close/fence cached TableIndex and leave zero objects"
    );

    harness.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn cancelling_worker_mid_task_exits_cleanly_without_recording_failure()
-> Result<(), Box<dyn std::error::Error>> {
    let mut harness = WorkerHarness::start().await?;
    let ident = TableIdent::from_strs(["test", "cancelled_upsert"])?;
    let table_uuid = Uuid::from_u128(0x2010);
    harness
        .create_table(
            ident.clone(),
            table_uuid,
            v0_schema(true)?,
            SortOrder::unsorted_order(),
            HashMap::new(),
        )
        .await?;

    let mut oracle = BTreeMap::new();
    let rows = vec![event(1, Some("v1"), None), event(2, Some("v2"), None)];
    record_upsert(&mut oracle, &rows);
    harness
        .ingest_batch(table_uuid, &ident, v0_batch(&rows, false)?)
        .await?;

    let blocking_client = Arc::new(BlockingWalReadClient {
        inner: harness.client.clone(),
        entered_read: Notify::new(),
        hold_read: Notify::new(),
    });
    let entered = blocking_client.entered_read.notified();
    tokio::pin!(entered);
    entered.as_mut().enable();

    let worker_id = harness.rng.rng().gen_uuid();
    let worker_ct = CancellationToken::new();
    let worker = Worker::new(
        worker_id,
        blocking_client.clone(),
        harness.store.clone(),
        harness.storage_factory.clone(),
        WorkerOptions::default(),
        harness.rng.clone(),
        harness.system_clock(),
    );
    let worker_ct_run = worker_ct.clone();
    let handle = tokio::spawn(async move { worker.run(worker_ct_run).await });

    // Wait until `Worker::run_task` has opened `TableIndex` and entered `wal_read_after`.
    entered.await;
    let mid_status = harness
        .metadata
        .table_status(&harness.catalog_id, table_uuid)
        .await?;

    // Cancel the worker token cooperatively and verify `run` exits `Ok(())` without recording failure.
    worker_ct.cancel();
    handle.await??;

    let post_cancel_status = harness
        .metadata
        .table_status(&harness.catalog_id, table_uuid)
        .await?;
    insta::assert_yaml_snapshot!(
        (
            mid_status.ingestion.materialization.state,
            post_cancel_status.health,
            post_cancel_status.ingestion.materialization.failure,
        ),
        @"
    - running
    - healthy
    - ~
    "
    );

    // Advance past the cancelled worker's 30s lease and let a fresh worker finish cleanly.
    harness.advance(Duration::from_secs(31)).await;
    harness.start_workers(1);
    harness.wait_for_reconciled(table_uuid, 1).await?;
    assert_upsert_oracle(&harness.catalog, &ident, &oracle).await?;

    harness.shutdown().await?;
    Ok(())
}

async fn count_zero_byte_objects(
    harness: &WorkerHarness,
    prefix: &object_store::path::Path,
) -> Result<usize, Box<dyn std::error::Error>> {
    use futures::TryStreamExt;
    use object_store::ObjectStore;

    let metas: Vec<_> = harness.store.list(Some(prefix)).try_collect().await?;
    Ok(metas.into_iter().filter(|m| m.size == 0).count())
}

fn event(id: i64, value: Option<&str>, region: Option<&str>) -> EventRow {
    EventRow {
        id,
        value: value.map(str::to_owned),
        region: region.map(str::to_owned),
    }
}

fn record_upsert(oracle: &mut BTreeMap<i64, (Option<String>, Option<String>)>, rows: &[EventRow]) {
    for r in rows {
        oracle.insert(r.id, (r.value.clone(), r.region.clone()));
    }
}

fn v0_schema(upsert: bool) -> iceberg::Result<Schema> {
    let mut builder = Schema::builder().with_schema_id(0).with_fields([
        NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
        NestedField::optional(2, "value", Type::Primitive(PrimitiveType::String)).into(),
    ]);
    if upsert {
        builder = builder.with_identifier_field_ids([1]);
    }
    builder.build()
}

fn v1_schema(upsert: bool) -> iceberg::Result<Schema> {
    let mut builder = Schema::builder().with_schema_id(1).with_fields([
        NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
        NestedField::optional(2, "value", Type::Primitive(PrimitiveType::String)).into(),
        NestedField::optional(3, "region", Type::Primitive(PrimitiveType::String)).into(),
    ]);
    if upsert {
        builder = builder.with_identifier_field_ids([1]);
    }
    builder.build()
}

async fn read_event_rows(
    catalog: &RestCatalog,
    ident: &TableIdent,
    allow_dvs: bool,
) -> Result<Vec<EventRow>, Box<dyn std::error::Error>> {
    let (table, data_by_path, dvs_by_target) = verify_snapshot_files(catalog, ident).await?;
    if !allow_dvs {
        assert!(dvs_by_target.is_empty(), "append table must have zero DVs");
    }

    let mut surviving = Vec::new();
    for (path, file) in &data_by_path {
        let (id_to_col, batches) = read_parquet_batches(&table, file).await?;
        let id_col = *id_to_col.get(&1).ok_or("missing field 1 (id)")?;
        let val_col = *id_to_col.get(&2).ok_or("missing field 2 (value)")?;
        let region_col = id_to_col.get(&3).copied();

        let mut file_rows = Vec::new();
        for batch in batches {
            let ids = batch
                .column(id_col)
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or("id")?;
            let values = batch
                .column(val_col)
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or("value")?;
            let regions = region_col
                .map(|c| {
                    batch
                        .column(c)
                        .as_any()
                        .downcast_ref::<StringArray>()
                        .ok_or("region")
                })
                .transpose()?;

            for row in 0..batch.num_rows() {
                file_rows.push(EventRow {
                    id: ids.value(row),
                    value: (!values.is_null(row)).then(|| values.value(row).to_owned()),
                    region: regions
                        .filter(|r| !r.is_null(row))
                        .map(|r| r.value(row).to_owned()),
                });
            }
        }
        assert_eq!(file_rows.len() as u64, file.record_count());
        assert_long_bounds(file, 1, file_rows.iter().map(|r| r.id));

        let deleted = dvs_by_target.get(path);
        for (pos, row) in file_rows.into_iter().enumerate() {
            if !deleted.is_some_and(|bm| bm.contains(pos as u64)) {
                surviving.push(row);
            }
        }
    }

    Ok(surviving)
}

async fn assert_append_oracle(
    catalog: &RestCatalog,
    ident: &TableIdent,
    expected: &[EventRow],
) -> Result<(), Box<dyn std::error::Error>> {
    let mut actual = read_event_rows(catalog, ident, false).await?;
    let mut expected_sorted = expected.to_vec();
    actual.sort();
    expected_sorted.sort();
    assert_eq!(actual, expected_sorted, "append oracle mismatch");
    Ok(())
}

async fn assert_upsert_oracle(
    catalog: &RestCatalog,
    ident: &TableIdent,
    expected: &BTreeMap<i64, (Option<String>, Option<String>)>,
) -> Result<(), Box<dyn std::error::Error>> {
    let rows = read_event_rows(catalog, ident, true).await?;
    let mut actual = BTreeMap::new();
    for r in rows {
        assert!(
            actual.insert(r.id, (r.value, r.region)).is_none(),
            "duplicate live primary key id={}",
            r.id
        );
    }
    assert_map_eq(&actual, expected, "upsert lifecycle oracle mismatch");
    Ok(())
}

fn v0_batch(
    rows: &[EventRow],
    reverse_columns: bool,
) -> Result<RecordBatch, Box<dyn std::error::Error>> {
    let ids = Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.id)));
    let values = Arc::new(StringArray::from_iter(
        rows.iter().map(|r| r.value.as_deref()),
    ));
    if reverse_columns {
        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("value", DataType::Utf8, true),
            Field::new("id", DataType::Int64, false),
        ]));
        Ok(RecordBatch::try_new(schema, vec![values, ids])?)
    } else {
        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("value", DataType::Utf8, true),
        ]));
        Ok(RecordBatch::try_new(schema, vec![ids, values])?)
    }
}

fn v1_batch(rows: &[EventRow]) -> Result<RecordBatch, Box<dyn std::error::Error>> {
    let schema = Arc::new(ArrowSchema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("value", DataType::Utf8, true),
        Field::new("region", DataType::Utf8, true),
    ]));
    Ok(RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.id))),
            Arc::new(StringArray::from_iter(
                rows.iter().map(|r| r.value.as_deref()),
            )),
            Arc::new(StringArray::from_iter(
                rows.iter().map(|r| r.region.as_deref()),
            )),
        ],
    )?)
}

#[async_trait]
impl MetadataClient for BlockingWalReadClient {
    async fn get_catalog(
        &self,
        id: &CatalogId,
    ) -> se_metadata_client::Result<Option<CatalogConfig>> {
        self.inner.get_catalog(id).await
    }

    async fn resolve_table(
        &self,
        catalog_id: &CatalogId,
        table: &TableIdent,
    ) -> se_metadata_client::Result<iceberg::spec::TableMetadata> {
        self.inner.resolve_table(catalog_id, table).await
    }

    async fn update_table(
        &self,
        catalog_id: &CatalogId,
        table_uuid: Uuid,
        patch: TablePatch,
    ) -> se_metadata_client::Result<()> {
        self.inner.update_table(catalog_id, table_uuid, patch).await
    }

    async fn claim_task(
        &self,
        worker_id: Uuid,
    ) -> se_metadata_client::Result<Option<ClaimTaskResponse>> {
        self.inner.claim_task(worker_id).await
    }

    fn heartbeat_task(
        &self,
        token: TaskToken,
        timeout: Duration,
        clock: Arc<dyn SystemClock>,
    ) -> Heartbeat {
        self.inner.heartbeat_task(token, timeout, clock)
    }

    async fn complete_task(
        &self,
        token: TaskToken,
        completion: TaskCompletion,
    ) -> se_metadata_client::Result<()> {
        self.inner.complete_task(token, completion).await
    }

    async fn fail_task(
        &self,
        token: TaskToken,
        failure: TaskFailureCode,
    ) -> se_metadata_client::Result<()> {
        self.inner.fail_task(token, failure).await
    }

    async fn wal_append(
        &self,
        catalog_id: &CatalogId,
        table_uuid: Uuid,
        table_ident: &TableIdent,
        batch: BatchMetadata,
    ) -> se_wal::Result<()> {
        self.inner
            .wal_append(catalog_id, table_uuid, table_ident, batch)
            .await
    }

    async fn wal_read_after(
        &self,
        _catalog_id: &CatalogId,
        _table_uuid: Uuid,
        _sequence: Option<u64>,
        _max: usize,
    ) -> se_wal::Result<Vec<BatchDescriptor>> {
        let hold = self.hold_read.notified();
        self.entered_read.notify_waiters();
        hold.await;
        Ok(Vec::new())
    }
}
