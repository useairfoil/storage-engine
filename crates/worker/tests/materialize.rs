mod common;

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::Arc,
};

use arrow_array::{Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema as ArrowSchema};
use common::{
    WorkerHarness, assert_long_bounds, assert_map_eq, assert_string_bounds, read_parquet_batches,
    verify_snapshot_files, write_parquet,
};
use iceberg::{
    Catalog, TableIdent,
    spec::{
        DataFile, NestedField, NullOrder, PrimitiveType, Schema, SortDirection, SortField,
        SortOrder, Transform, Type,
    },
    table::Table,
};
use iceberg_catalog_rest::RestCatalog;
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;
use se_common::id::IdGenerator;
use se_iceberg::testing::live_manifest_files;
use se_materialization::TableIndex;
use se_metadata::{
    AcceptedIndexDelta, ClaimedTask, PendingRebase, TaskCompletion, TaskFailureCode, TaskToken,
    WalRange,
};
use se_metadata_client::{Heartbeat, MetadataClient};
use serde::Serialize;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

const TENANTS: [&str; 4] = ["alpha", "beta", "gamma", "delta"];

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct UpsertKey {
    tenant: String,
    id: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct RowValue {
    payload: Option<String>,
    seq: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct FullRow {
    tenant: String,
    id: i64,
    payload: Option<String>,
    seq: i64,
}

#[derive(Debug)]
struct SnapshotMetrics {
    live_data_files: usize,
    live_dvs: usize,
    fully_deleted_files: usize,
    surviving_rows: usize,
}

#[derive(Debug, Serialize)]
struct UpsertSummary {
    total_batches_ingested: usize,
    total_rows_ingested: usize,
    distinct_surviving_keys: usize,
    total_key_overwrites: usize,
    null_payload_rows: usize,
    non_null_payload_rows: usize,
    compactions_survived: usize,
    worker_restarts: usize,
    multi_file_rollover_observed: bool,
    fully_deleted_file_observed: bool,
}

#[derive(Debug, Serialize)]
struct AppendSummary {
    total_batches_ingested: usize,
    total_rows_ingested: usize,
    duplicate_rows_preserved: usize,
    compactions_survived: usize,
    multi_file_rollover_observed: bool,
}

#[derive(Debug, Serialize)]
struct CrashRecoverySummary {
    prepared_crashes_recovered: usize,
    accepted_unapplied_crashes_recovered: usize,
    fenced_stale_opens: usize,
    surviving_keys: usize,
    live_dvs: usize,
}

struct SplitMix64(u64);

struct UpsertWorkload {
    rng: SplitMix64,
    next_seq: i64,
    rows: BTreeMap<UpsertKey, RowValue>,
    batches: usize,
    ingested_rows: usize,
    overwrites: usize,
}

struct CrashDriver<'a> {
    harness: &'a WorkerHarness,
    ident: &'a TableIdent,
    table_uuid: Uuid,
}

#[tokio::test]
async fn upsert_table_matches_oracle_across_rollovers_restarts_and_compactions()
-> Result<(), Box<dyn std::error::Error>> {
    let mut harness = WorkerHarness::start().await?;
    let ident = TableIdent::from_strs(["test", "upsert_chaos"])?;
    let table_uuid = Uuid::from_u128(0x1001);
    let (schema, sort_order) = table_schema(true)?;
    harness
        .create_table(
            ident.clone(),
            table_uuid,
            schema,
            sort_order,
            HashMap::from([("write.target-file-size-bytes".into(), "1".into())]),
        )
        .await?;

    let mut work = UpsertWorkload::new(0x5eed_cafe_1234_5678);
    let mut worker_restarts = 0usize;
    let mut compactions = 0usize;

    // 1. Seed >8192 unique keys with intra-batch and cross-batch duplicates to force multi-file
    //    Parquet rollover inside a single sorted upsert materialization.
    for batch_idx in 0..3 {
        let rows = work.initial_batch(batch_idx, 3_200, 200);
        work.ingest(&harness, table_uuid, &ident, &rows).await?;
    }

    harness.start_workers(2);
    let mut rev = harness.wait_for_reconciled(table_uuid, 1).await?;
    let m1 = verify_upsert_table(&harness.catalog, &ident, &work.rows).await?;
    assert!(m1.live_data_files >= 2, "expected multi-file rollover");

    // 2. Write a small dedicated file of 15 keys, then overwrite 100% of them alongside 400 random
    //    existing keys and 100 new keys across a worker restart to create a fully-deleted file.
    let doomed_v1 = work.fixed_keys("doomed", 0..15, "doomed-v1", false);
    work.ingest(&harness, table_uuid, &ident, &doomed_v1)
        .await?;
    rev = harness.wait_for_reconciled(table_uuid, rev + 1).await?;
    verify_upsert_table(&harness.catalog, &ident, &work.rows).await?;

    harness.stop_workers().await;
    worker_restarts += 1;

    let mut wave3 = work.fixed_keys("doomed", 0..15, "doomed-v2", true);
    wave3.extend(work.random_overwrites(400, 3, "w3"));
    wave3.extend(work.new_keys(50_000, 100, "w3-new"));
    work.ingest(&harness, table_uuid, &ident, &wave3).await?;

    harness.start_workers(2);
    rev = harness.wait_for_reconciled(table_uuid, rev + 1).await?;
    let m3 = verify_upsert_table(&harness.catalog, &ident, &work.rows).await?;
    assert!(m3.fully_deleted_files >= 1, "expected 100%-deleted file");

    // 3. Three consecutive hot-key overwrite storms exercising cumulative DV replacement.
    for round in 0..3 {
        let storm = work.random_overwrites(60, 4, &format!("storm-r{round}"));
        work.ingest(&harness, table_uuid, &ident, &storm).await?;
        rev = harness.wait_for_reconciled(table_uuid, rev + 1).await?;
        verify_upsert_table(&harness.catalog, &ident, &work.rows).await?;
    }

    // 4. Materialize an in-flight batch (unreconciled), then apply TWO chained external Replace
    //    compactions back-to-back before the reconciler wakes up.
    harness.stop_workers().await;
    worker_restarts += 1;

    let inflight = work.random_overwrites(120, 0, "inflight");
    work.ingest(&harness, table_uuid, &ident, &inflight).await?;
    harness.start_workers(1);
    let desired_before_compact = rev + 1;
    harness
        .wait_for_desired(table_uuid, desired_before_compact)
        .await?;
    harness.stop_workers().await;
    worker_restarts += 1;

    // External Replace #1: compact first half of live files (reversing rows & shuffling columns).
    compact_subset(&harness, &ident, CompactSelection::FirstHalf, "ext-c1").await?;
    compactions += 1;
    // External Replace #2 (chained before reconcile!): compact the remaining oldest files too.
    compact_subset(&harness, &ident, CompactSelection::FirstTwo, "ext-c2").await?;
    compactions += 1;

    harness.start_workers(2);
    rev = harness
        .wait_for_reconciled(table_uuid, desired_before_compact)
        .await?;
    verify_upsert_table(&harness.catalog, &ident, &work.rows).await?;

    // 5. Post-compaction upserts targeting compacted, untouched, and in-flight files.
    let wave5 = work.random_overwrites(250, 2, "post-c2");
    work.ingest(&harness, table_uuid, &ident, &wave5).await?;
    rev = harness.wait_for_reconciled(table_uuid, rev + 1).await?;
    verify_upsert_table(&harness.catalog, &ident, &work.rows).await?;

    // 6. Full second-generation compaction of all live files, followed by final upserts.
    harness.stop_workers().await;
    worker_restarts += 1;
    compact_subset(&harness, &ident, CompactSelection::All, "ext-c3").await?;
    compactions += 1;

    let mut wave6 = work.random_overwrites(150, 0, "post-c3");
    wave6.extend(work.fixed_keys("final", 0..25, "final", false));
    work.ingest(&harness, table_uuid, &ident, &wave6).await?;

    harness.start_workers(2);
    harness.wait_for_reconciled(table_uuid, rev + 1).await?;
    let final_metrics = verify_upsert_table(&harness.catalog, &ident, &work.rows).await?;
    assert_eq!(final_metrics.surviving_rows, work.rows.len());

    let null_payload_rows = work.rows.values().filter(|v| v.payload.is_none()).count();
    let summary = UpsertSummary {
        total_batches_ingested: work.batches,
        total_rows_ingested: work.ingested_rows,
        distinct_surviving_keys: work.rows.len(),
        total_key_overwrites: work.overwrites,
        null_payload_rows,
        non_null_payload_rows: work.rows.len() - null_payload_rows,
        compactions_survived: compactions,
        worker_restarts,
        multi_file_rollover_observed: m1.live_data_files >= 2,
        fully_deleted_file_observed: m3.fully_deleted_files >= 1,
    };

    insta::assert_yaml_snapshot!(summary, @"
    total_batches_ingested: 11
    total_rows_ingested: 11455
    distinct_surviving_keys: 9740
    total_key_overwrites: 1715
    null_payload_rows: 1885
    non_null_payload_rows: 7855
    compactions_survived: 3
    worker_restarts: 4
    multi_file_rollover_observed: true
    fully_deleted_file_observed: true
    ");

    harness.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn append_table_preserves_multiset_and_sort_order_across_compaction()
-> Result<(), Box<dyn std::error::Error>> {
    let mut harness = WorkerHarness::start().await?;
    let ident = TableIdent::from_strs(["test", "append_chaos"])?;
    let table_uuid = Uuid::from_u128(0x1002);
    let (schema, sort_order) = table_schema(false)?;
    harness
        .create_table(
            ident.clone(),
            table_uuid,
            schema,
            sort_order,
            HashMap::from([("write.target-file-size-bytes".into(), "1".into())]),
        )
        .await?;

    let mut rng = SplitMix64(0xdead_beef_9876_5432);
    let mut oracle = Vec::<FullRow>::new();
    let mut total_batches = 0usize;
    let mut duplicate_rows = 0usize;

    // 1. Ingest >8192 rows with exact duplicates and NULLs, triggering multi-file rollover + sort.
    for b in 0..3 {
        let mut rows: Vec<FullRow> = (0..3_000)
            .map(|i| FullRow {
                tenant: TENANTS[(rng.next_u64() as usize) % TENANTS.len()].into(),
                id: (rng.next_u64() % 500) as i64 - 250,
                payload: (!rng.next_u64().is_multiple_of(4)).then(|| format!("append-b{b}-{i}")),
                seq: (b * 3_000 + i) as i64,
            })
            .collect();
        for dup in 0..50 {
            rows.push(rows[dup].clone());
            duplicate_rows += 1;
        }
        total_batches += 1;
        oracle.extend(rows.iter().cloned());
        harness
            .ingest_batch(table_uuid, &ident, rows_to_batch(&rows)?)
            .await?;
    }

    harness.start_workers(2);
    let rev = harness.wait_for_reconciled(table_uuid, 1).await?;
    let m1 = verify_append_table(&harness.catalog, &ident, &oracle, true).await?;
    assert!(m1.live_data_files >= 2);

    // 2. External compaction followed by another wave with duplicates; verify direct rebase.
    harness.stop_workers().await;
    compact_subset(&harness, &ident, CompactSelection::All, "append-compacted").await?;

    let mut wave2: Vec<FullRow> = (0..200)
        .map(|i| FullRow {
            tenant: TENANTS[i % TENANTS.len()].into(),
            id: (i % 20) as i64,
            payload: (i % 3 != 0).then(|| format!("after-compact-{i}")),
            seq: 100_000 + i as i64,
        })
        .collect();
    for dup in 0..25 {
        wave2.push(wave2[dup].clone());
        duplicate_rows += 1;
    }
    total_batches += 1;
    oracle.extend(wave2.iter().cloned());
    harness
        .ingest_batch(table_uuid, &ident, rows_to_batch(&wave2)?)
        .await?;

    harness.start_workers(2);
    harness.wait_for_reconciled(table_uuid, rev + 1).await?;
    let m2 = verify_append_table(&harness.catalog, &ident, &oracle, false).await?;
    assert_eq!(m2.live_dvs, 0);

    let summary = AppendSummary {
        total_batches_ingested: total_batches,
        total_rows_ingested: oracle.len(),
        duplicate_rows_preserved: duplicate_rows,
        compactions_survived: 1,
        multi_file_rollover_observed: m1.live_data_files >= 2,
    };

    insta::assert_yaml_snapshot!(summary, @"
    total_batches_ingested: 4
    total_rows_ingested: 9375
    duplicate_rows_preserved: 175
    compactions_survived: 1
    multi_file_rollover_observed: true
    ");

    harness.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn two_phase_materialization_and_rebase_recover_from_crashes_at_every_boundary()
-> Result<(), Box<dyn std::error::Error>> {
    let mut harness = WorkerHarness::start().await?;
    let ident = TableIdent::from_strs(["test", "crash_boundaries"])?;
    let table_uuid = Uuid::from_u128(0x1003);
    let (schema, sort_order) = table_schema(true)?;
    harness
        .create_table(
            ident.clone(),
            table_uuid,
            schema,
            sort_order,
            HashMap::new(),
        )
        .await?;

    let mut work = UpsertWorkload::new(1);
    let mut prepared_crashes = 0usize;
    let mut accepted_unapplied_crashes = 0usize;
    let mut fenced_stale_opens = 0usize;

    // Batch 1 (id=1..=5).
    let batch1 = work.fixed_keys("t", 1..6, "v1", false);
    work.ingest(&harness, table_uuid, &ident, &batch1).await?;

    {
        let driver = CrashDriver {
            harness: &harness,
            ident: &ident,
            table_uuid,
        };

        // Boundary 1: Crash AFTER TableIndex::prepare, BEFORE complete_materialization.
        let (tok1, e1, r1, s1, delta1) = driver.claim_materialize().await?;
        assert!(delta1.is_none());
        let prepared = driver.prepare_upsert(&tok1, e1, r1, s1).await?;
        prepared_crashes += 1;

        // Same-attempt retry after reopen returns the exact prepared result idempotently.
        let retry = driver.prepare_upsert(&tok1, e1, r1, s1).await?;
        assert_eq!(retry, prepared);

        // Fail attempt 1 so attempt 2 gets a higher epoch; verify stale epoch 1 is fenced.
        harness
            .client
            .fail_task(tok1, TaskFailureCode::InternalError)
            .await?;
        let (tok2, e2, r2, s2, delta2) = driver.claim_materialize().await?;
        assert!(e2 > e1);
        assert!(delta2.is_none());

        driver.open_index(e2).await?.close().await?;
        let stale = driver.open_index(e1).await;
        assert!(matches!(stale, Err(se_materialization::Error::IndexFenced)));
        fenced_stale_opens += 1;

        // Boundary 2: Complete in metadata, then CRASH BEFORE TableIndex::apply.
        let res2 = driver.prepare_upsert(&tok2, e2, r2, s2).await?;
        harness
            .client
            .complete_task(tok2, TaskCompletion::Materialize(res2))
            .await?;
        let idx = driver.open_index(e2).await?;
        assert_eq!(idx.applied_through().await?, 0);
        idx.close().await?;
        accepted_unapplied_crashes += 1;

        harness.drive_reconcile_once().await?;
        verify_upsert_table(&harness.catalog, &ident, &work.rows).await?;

        // Batch 2 (update id=2,4; insert id=6): catches up batch 1's unapplied delta first.
        let batch2 = vec![
            FullRow {
                tenant: "t".into(),
                id: 2,
                payload: Some("v2-2".into()),
                seq: 20,
            },
            FullRow {
                tenant: "t".into(),
                id: 4,
                payload: None,
                seq: 21,
            },
            FullRow {
                tenant: "t".into(),
                id: 6,
                payload: Some("v2-6".into()),
                seq: 22,
            },
        ];
        work.ingest(&harness, table_uuid, &ident, &batch2).await?;

        let (tok3, e3, r3, s3, delta3) = driver.claim_materialize().await?;
        let idx3 = driver.open_index(e3).await?;
        assert_eq!(idx3.applied_through().await?, 0);
        let delta3 = delta3.ok_or("missing last_index_delta")?;
        idx3.recover(&delta3).await?;
        assert_eq!(idx3.applied_through().await?, r3.start);
        let res3 = se_materialization::upsert::run(
            &harness.catalog.load_table(&ident).await?,
            harness.wal_client(table_uuid, &ident),
            harness.store.clone(),
            &tok3,
            r3,
            s3,
            &idx3,
            &Heartbeat::new(|| async { Ok(()) }),
            harness.rng.clone(),
            CancellationToken::new(),
        )
        .await?;
        assert!(res3.index_delta.is_some());
        harness
            .client
            .complete_task(tok3, TaskCompletion::Materialize(res3))
            .await?;
        // Crash before applying d3 locally so the upcoming RebaseIndex must recover a Materialize delta.
        idx3.close().await?;
        accepted_unapplied_crashes += 1;

        // Leave batch 2 unreconciled while external compaction rewrites S1's file.
        compact_subset(&harness, &ident, CompactSelection::All, "crash-compacted").await?;
        harness.drive_reconcile_once().await?;

        // Boundary 3: RebaseIndex recovers unapplied d3, then crashes AFTER prepare_rebase, BEFORE complete_rebase.
        let (rtok1, re1, applied1, rdelta1, rebase1) = driver.claim_rebase().await?;
        let rb_prepared = driver
            .prepare_rebase(&rtok1, re1, applied1, rdelta1.as_ref(), &rebase1)
            .await?;
        prepared_crashes += 1;

        // Same-attempt retry after reopen returns the exact prepared rebase result idempotently.
        let rb_retry = driver
            .prepare_rebase(&rtok1, re1, applied1, rdelta1.as_ref(), &rebase1)
            .await?;
        assert_eq!(rb_retry, rb_prepared);

        // Boundary 4: Complete rebase 1 in metadata, then CRASH BEFORE TableIndex::apply_rebase.
        harness
            .client
            .fail_task(rtok1, TaskFailureCode::InternalError)
            .await?;
        let (rtok2, re2, applied2, rdelta2, rebase2) = driver.claim_rebase().await?;
        assert!(re2 > re1);
        assert_eq!(rebase2.id, rebase1.id);
        let rb_res2 = driver
            .prepare_rebase(&rtok2, re2, applied2, rdelta2.as_ref(), &rebase2)
            .await?;
        harness
            .client
            .complete_task(rtok2, TaskCompletion::RebaseIndex(rb_res2))
            .await?;
        let idx = driver.open_index(re2).await?;
        assert_eq!(idx.rebase_seq().await?, 0);
        idx.close().await?;
        accepted_unapplied_crashes += 1;

        // Boundary 5: Back-to-back external compaction triggers a second RebaseIndex that must
        // recover unapplied rebase 1 (seq=1) before preparing rebase 2 (seq=2), then crash again
        // before local apply_rebase so the subsequent Materialize recovers rebase 2.
        compact_subset(&harness, &ident, CompactSelection::All, "crash-compacted-2").await?;
        harness.drive_reconcile_once().await?;
        let (rtok3, re3, applied3, rdelta3, rebase3) = driver.claim_rebase().await?;
        let rb_res3 = driver
            .prepare_rebase(&rtok3, re3, applied3, rdelta3.as_ref(), &rebase3)
            .await?;
        harness
            .client
            .complete_task(rtok3, TaskCompletion::RebaseIndex(rb_res3))
            .await?;
        let idx = driver.open_index(re3).await?;
        assert_eq!(idx.rebase_seq().await?, 1);
        idx.close().await?;
        accepted_unapplied_crashes += 1;
    }

    // Batch 3 updates id=1 (compacted file) and id=6 (batch 2 file); a fresh Worker must catch up
    // the accepted-but-unapplied rebase delta before materializing batch 3 and reconciling.
    let batch3 = vec![
        FullRow {
            tenant: "t".into(),
            id: 1,
            payload: Some("v3-1".into()),
            seq: 30,
        },
        FullRow {
            tenant: "t".into(),
            id: 6,
            payload: Some("v3-6".into()),
            seq: 31,
        },
    ];
    work.ingest(&harness, table_uuid, &ident, &batch3).await?;

    let state = harness
        .metadata
        .debug_table(&harness.catalog_id, table_uuid)
        .await?
        .state;
    harness.start_workers(1);
    harness
        .wait_for_reconciled(
            table_uuid,
            (state.desired_revision + 1).max(state.reconciled_revision + 1),
        )
        .await?;

    let final_metrics = verify_upsert_table(&harness.catalog, &ident, &work.rows).await?;
    let summary = CrashRecoverySummary {
        prepared_crashes_recovered: prepared_crashes,
        accepted_unapplied_crashes_recovered: accepted_unapplied_crashes,
        fenced_stale_opens,
        surviving_keys: final_metrics.surviving_rows,
        live_dvs: final_metrics.live_dvs,
    };

    insta::assert_yaml_snapshot!(summary, @"
    prepared_crashes_recovered: 2
    accepted_unapplied_crashes_recovered: 4
    fenced_stale_opens: 1
    surviving_keys: 6
    live_dvs: 2
    ");

    harness.shutdown().await?;
    Ok(())
}

impl SplitMix64 {
    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }
}

impl UpsertWorkload {
    fn new(seed: u64) -> Self {
        Self {
            rng: SplitMix64(seed),
            next_seq: 1,
            rows: BTreeMap::new(),
            batches: 0,
            ingested_rows: 0,
            overwrites: 0,
        }
    }

    fn initial_batch(&mut self, batch_idx: usize, count: usize, dups: usize) -> Vec<FullRow> {
        let mut rows = Vec::with_capacity(count + dups);
        for i in 0..count {
            let seq = self.next_seq();
            rows.push(FullRow {
                tenant: TENANTS[(i + batch_idx) % TENANTS.len()].to_owned(),
                id: (batch_idx * 3_000 + i) as i64 - 1_500,
                payload: (!self.rng.next_u64().is_multiple_of(5))
                    .then(|| format!("w1-b{batch_idx}-s{seq}")),
                seq,
            });
        }
        for dup in 0..dups {
            let base = &rows[dup * 10];
            let seq = self.next_seq();
            rows.push(FullRow {
                tenant: base.tenant.clone(),
                id: base.id,
                payload: Some(format!("intra-dup-{seq}")),
                seq,
            });
        }
        rows
    }

    fn fixed_keys(
        &mut self,
        tenant: &str,
        ids: std::ops::Range<i64>,
        prefix: &str,
        null_even: bool,
    ) -> Vec<FullRow> {
        ids.map(|id| {
            let seq = self.next_seq();
            FullRow {
                tenant: tenant.into(),
                id,
                payload: (!null_even || id % 2 != 0).then(|| format!("{prefix}-{id}")),
                seq,
            }
        })
        .collect()
    }

    fn new_keys(&mut self, start_id: i64, count: usize, prefix: &str) -> Vec<FullRow> {
        (0..count)
            .map(|i| {
                let seq = self.next_seq();
                FullRow {
                    tenant: TENANTS[i % TENANTS.len()].into(),
                    id: start_id + i as i64,
                    payload: Some(format!("{prefix}-{i}")),
                    seq,
                }
            })
            .collect()
    }

    fn random_overwrites(&mut self, count: usize, null_mod: u64, prefix: &str) -> Vec<FullRow> {
        let keys: Vec<UpsertKey> = self.rows.keys().cloned().collect();
        (0..count)
            .map(|_| {
                let key = &keys[(self.rng.next_u64() as usize) % keys.len()];
                let seq = self.next_seq();
                let is_null = null_mod > 0 && self.rng.next_u64().is_multiple_of(null_mod);
                FullRow {
                    tenant: key.tenant.clone(),
                    id: key.id,
                    payload: (!is_null).then(|| format!("{prefix}-{seq}")),
                    seq,
                }
            })
            .collect()
    }

    async fn ingest(
        &mut self,
        harness: &WorkerHarness,
        table_uuid: Uuid,
        ident: &TableIdent,
        batch: &[FullRow],
    ) -> Result<(), Box<dyn std::error::Error>> {
        self.batches += 1;
        self.ingested_rows += batch.len();
        for row in batch {
            let key = UpsertKey {
                tenant: row.tenant.clone(),
                id: row.id,
            };
            let val = RowValue {
                payload: row.payload.clone(),
                seq: row.seq,
            };
            if self.rows.insert(key, val).is_some() {
                self.overwrites += 1;
            }
        }
        harness
            .ingest_batch(table_uuid, ident, rows_to_batch(batch)?)
            .await
    }

    fn next_seq(&mut self) -> i64 {
        let seq = self.next_seq;
        self.next_seq += 1;
        seq
    }
}

impl CrashDriver<'_> {
    async fn open_index(&self, epoch: u64) -> se_materialization::Result<TableIndex> {
        TableIndex::open(
            self.harness.index_path(self.table_uuid),
            self.harness.store.clone(),
            epoch,
            self.harness.rng.clone(),
            self.harness.system_clock(),
        )
        .await
    }

    async fn claim_materialize(
        &self,
    ) -> Result<
        (TaskToken, u64, WalRange, i32, Option<AcceptedIndexDelta>),
        Box<dyn std::error::Error>,
    > {
        let worker_id = self.harness.rng.rng().gen_uuid();
        let claim = self.harness.claim_foreground(worker_id).await?;
        let ClaimedTask::Materialize {
            epoch,
            range,
            schema_id,
            last_index_delta,
        } = claim.task
        else {
            return Err(format!("expected Materialize task, got {:?}", claim.task).into());
        };
        Ok((claim.token, epoch, range, schema_id, last_index_delta))
    }

    async fn claim_rebase(
        &self,
    ) -> Result<
        (
            TaskToken,
            u64,
            u64,
            Option<AcceptedIndexDelta>,
            PendingRebase,
        ),
        Box<dyn std::error::Error>,
    > {
        let worker_id = self.harness.rng.rng().gen_uuid();
        let claim = self.harness.claim_foreground(worker_id).await?;
        let ClaimedTask::RebaseIndex {
            epoch,
            applied_through,
            last_index_delta,
            rebase,
        } = claim.task
        else {
            return Err(format!("expected RebaseIndex task, got {:?}", claim.task).into());
        };
        Ok((
            claim.token,
            epoch,
            applied_through,
            last_index_delta,
            rebase,
        ))
    }

    async fn prepare_upsert(
        &self,
        token: &TaskToken,
        epoch: u64,
        range: WalRange,
        schema_id: i32,
    ) -> Result<se_metadata::MaterializationResult, Box<dyn std::error::Error>> {
        let table = self.harness.catalog.load_table(self.ident).await?;
        let idx = self.open_index(epoch).await?;
        let result = se_materialization::upsert::run(
            &table,
            self.harness.wal_client(self.table_uuid, self.ident),
            self.harness.store.clone(),
            token,
            range,
            schema_id,
            &idx,
            &Heartbeat::new(|| async { Ok(()) }),
            self.harness.rng.clone(),
            CancellationToken::new(),
        )
        .await?;
        idx.close().await?;
        Ok(result)
    }

    async fn prepare_rebase(
        &self,
        token: &TaskToken,
        epoch: u64,
        applied_through: u64,
        last_index_delta: Option<&AcceptedIndexDelta>,
        rebase: &PendingRebase,
    ) -> Result<se_metadata::RebaseResult, Box<dyn std::error::Error>> {
        let table = self.harness.catalog.load_table(self.ident).await?;
        let idx = self.open_index(epoch).await?;
        if let Some(delta) = last_index_delta {
            idx.recover(delta).await?;
        }
        let result = se_materialization::rebase::run(
            &table,
            token,
            rebase,
            applied_through,
            &idx,
            &Heartbeat::new(|| async { Ok(()) }),
            self.harness.rng.clone(),
            CancellationToken::new(),
        )
        .await?;
        idx.close().await?;
        Ok(result)
    }
}

enum CompactSelection {
    FirstHalf,
    FirstTwo,
    All,
}

async fn compact_subset(
    harness: &WorkerHarness,
    ident: &TableIdent,
    selection: CompactSelection,
    file_stem: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    let (table, data_by_path, dvs_by_target) =
        verify_snapshot_files(&harness.catalog, ident).await?;
    let (_, live_dvs) = live_manifest_files(&table).await?;
    let total = data_by_path.len();
    let count = match selection {
        CompactSelection::FirstHalf => (total / 2).max(1),
        CompactSelection::FirstTwo => total.min(2),
        CompactSelection::All => total,
    };
    let compact_set: HashSet<String> = data_by_path.keys().take(count).cloned().collect();

    let mut surviving = Vec::new();
    let mut kept_data = Vec::new();
    for (path, file) in data_by_path {
        if compact_set.contains(&path) {
            let deleted = dvs_by_target.get(&path);
            for (pos, row) in read_full_rows(&table, &file).await?.into_iter().enumerate() {
                if !deleted.is_some_and(|bm| bm.contains(pos as u64)) {
                    surviving.push(row);
                }
            }
        } else {
            kept_data.push(file);
        }
    }
    let kept_dvs: Vec<DataFile> = live_dvs
        .into_iter()
        .filter(|dv| {
            dv.referenced_data_file()
                .is_some_and(|t| !compact_set.contains(&t))
        })
        .collect();

    // Reverse row order and shuffle Parquet columns to maximally scramble physical layout.
    surviving.reverse();
    if !surviving.is_empty() {
        let output_path = format!(
            "{}/data/{file_stem}.parquet",
            table.metadata().location().trim_end_matches('/')
        );
        let batch = rows_to_shuffled_batch(&surviving)?;
        kept_data.push(write_parquet(&table, &output_path, &batch).await?);
    }

    harness
        .commit_external_replace(&table, kept_data, kept_dvs)
        .await?;
    Ok(())
}

async fn verify_upsert_table(
    catalog: &RestCatalog,
    ident: &TableIdent,
    expected: &BTreeMap<UpsertKey, RowValue>,
) -> Result<SnapshotMetrics, Box<dyn std::error::Error>> {
    let (surviving, metrics) = read_verified_rows(catalog, ident, false).await?;
    let mut actual = BTreeMap::new();
    for row in surviving {
        let key = UpsertKey {
            tenant: row.tenant,
            id: row.id,
        };
        let value = RowValue {
            payload: row.payload,
            seq: row.seq,
        };
        assert!(
            actual.insert(key.clone(), value).is_none(),
            "duplicate live primary key {key:?}"
        );
    }
    assert_map_eq(&actual, expected, "upsert oracle mismatch");
    Ok(metrics)
}

async fn verify_append_table(
    catalog: &RestCatalog,
    ident: &TableIdent,
    expected: &[FullRow],
    verify_sort_order: bool,
) -> Result<SnapshotMetrics, Box<dyn std::error::Error>> {
    let (mut actual, metrics) = read_verified_rows(catalog, ident, verify_sort_order).await?;
    let mut expected_sorted = expected.to_vec();
    actual.sort();
    expected_sorted.sort();
    assert_eq!(actual, expected_sorted, "append multiset mismatch");
    Ok(metrics)
}

async fn read_verified_rows(
    catalog: &RestCatalog,
    ident: &TableIdent,
    verify_sort_order: bool,
) -> Result<(Vec<FullRow>, SnapshotMetrics), Box<dyn std::error::Error>> {
    let (table, data_by_path, dvs_by_target) = verify_snapshot_files(catalog, ident).await?;
    let mut surviving = Vec::new();
    let mut total_physical_rows = 0u64;
    let mut fully_deleted_files = 0usize;

    for (path, file) in &data_by_path {
        let rows = read_full_rows(&table, file).await?;
        assert_eq!(rows.len() as u64, file.record_count());
        total_physical_rows += rows.len() as u64;

        // Verify Iceberg column statistics (counts, nulls, and min/max bounds).
        if let Some(&count) = file.value_counts().get(&3) {
            assert_eq!(count, rows.len() as u64);
        }
        if let Some(&nulls) = file.null_value_counts().get(&3) {
            assert_eq!(
                nulls,
                rows.iter().filter(|r| r.payload.is_none()).count() as u64
            );
        }
        assert_string_bounds(file, 1, rows.iter().map(|r| r.tenant.as_str()));
        assert_long_bounds(file, 2, rows.iter().map(|r| r.id));
        assert_long_bounds(file, 4, rows.iter().map(|r| r.seq));

        if verify_sort_order {
            for pair in rows.windows(2) {
                let cmp = pair[1]
                    .id
                    .cmp(&pair[0].id)
                    .then_with(|| pair[0].tenant.cmp(&pair[1].tenant));
                assert!(cmp.is_le(), "file {path} violates Iceberg sort order");
            }
        }

        let deleted = dvs_by_target.get(path);
        if deleted.is_some_and(|bm| bm.len() == rows.len() as u64) {
            fully_deleted_files += 1;
        }
        for (pos, row) in rows.into_iter().enumerate() {
            if !deleted.is_some_and(|bm| bm.contains(pos as u64)) {
                surviving.push(row);
            }
        }
    }

    let total_deleted: u64 = dvs_by_target
        .values()
        .map(roaring::RoaringTreemap::len)
        .sum();
    let surviving_rows = surviving.len();
    assert_eq!(total_physical_rows - total_deleted, surviving_rows as u64);

    Ok((
        surviving,
        SnapshotMetrics {
            live_data_files: data_by_path.len(),
            live_dvs: dvs_by_target.len(),
            fully_deleted_files,
            surviving_rows,
        },
    ))
}

async fn read_full_rows(
    table: &Table,
    file: &DataFile,
) -> Result<Vec<FullRow>, Box<dyn std::error::Error>> {
    let (id_to_col, batches) = read_parquet_batches(table, file).await?;
    let (tenant_col, id_col, payload_col, seq_col) = (
        *id_to_col.get(&1).ok_or("missing field 1")?,
        *id_to_col.get(&2).ok_or("missing field 2")?,
        *id_to_col.get(&3).ok_or("missing field 3")?,
        *id_to_col.get(&4).ok_or("missing field 4")?,
    );

    let mut rows = Vec::new();
    for batch in batches {
        let tenants = batch
            .column(tenant_col)
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or("tenant")?;
        let ids = batch
            .column(id_col)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or("id")?;
        let payloads = batch
            .column(payload_col)
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or("payload")?;
        let seqs = batch
            .column(seq_col)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or("seq")?;

        for row in 0..batch.num_rows() {
            rows.push(FullRow {
                tenant: tenants.value(row).to_owned(),
                id: ids.value(row),
                payload: (!payloads.is_null(row)).then(|| payloads.value(row).to_owned()),
                seq: seqs.value(row),
            });
        }
    }
    Ok(rows)
}

fn table_schema(upsert: bool) -> iceberg::Result<(Schema, SortOrder)> {
    let mut builder = Schema::builder().with_fields([
        NestedField::required(1, "tenant", Type::Primitive(PrimitiveType::String)).into(),
        NestedField::required(2, "id", Type::Primitive(PrimitiveType::Long)).into(),
        NestedField::optional(3, "payload", Type::Primitive(PrimitiveType::String)).into(),
        NestedField::required(4, "seq", Type::Primitive(PrimitiveType::Long)).into(),
    ]);
    if upsert {
        builder = builder.with_identifier_field_ids([1, 2]);
    }
    let schema = builder.build()?;
    let sort_order = SortOrder::builder()
        .with_order_id(1)
        .with_sort_field(
            SortField::builder()
                .source_id(2)
                .transform(Transform::Identity)
                .direction(SortDirection::Descending)
                .null_order(NullOrder::Last)
                .build(),
        )
        .with_sort_field(
            SortField::builder()
                .source_id(1)
                .transform(Transform::Identity)
                .direction(SortDirection::Ascending)
                .null_order(NullOrder::First)
                .build(),
        )
        .build(&schema)?;
    Ok((schema, sort_order))
}

fn rows_to_batch(rows: &[FullRow]) -> Result<RecordBatch, Box<dyn std::error::Error>> {
    let schema = Arc::new(ArrowSchema::new(vec![
        Field::new("tenant", DataType::Utf8, false),
        Field::new("id", DataType::Int64, false),
        Field::new("payload", DataType::Utf8, true),
        Field::new("seq", DataType::Int64, false),
    ]));
    Ok(RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from_iter_values(
                rows.iter().map(|r| r.tenant.as_str()),
            )),
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.id))),
            Arc::new(StringArray::from_iter(
                rows.iter().map(|r| r.payload.as_deref()),
            )),
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.seq))),
        ],
    )?)
}

fn rows_to_shuffled_batch(rows: &[FullRow]) -> Result<RecordBatch, Box<dyn std::error::Error>> {
    let field_id = |id: &str| HashMap::from([(PARQUET_FIELD_ID_META_KEY.into(), id.into())]);
    let schema = Arc::new(ArrowSchema::new(vec![
        Field::new("seq", DataType::Int64, false).with_metadata(field_id("4")),
        Field::new("id", DataType::Int64, false).with_metadata(field_id("2")),
        Field::new("payload", DataType::Utf8, true).with_metadata(field_id("3")),
        Field::new("tenant", DataType::Utf8, false).with_metadata(field_id("1")),
    ]));
    Ok(RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.seq))),
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.id))),
            Arc::new(StringArray::from_iter(
                rows.iter().map(|r| r.payload.as_deref()),
            )),
            Arc::new(StringArray::from_iter_values(
                rows.iter().map(|r| r.tenant.as_str()),
            )),
        ],
    )?)
}
