mod common;

use std::collections::HashMap;

use common::{TableFixture, prepare_append, sample_file};
use iceberg::{
    TableCommit,
    spec::{DataContentType, DataFileBuilder, DataFileFormat, Struct},
};
use se_iceberg::testing::commit_external_replace;
use se_metadata::{
    AcceptedIndexDelta, ClaimedTask, DeletionVectorMetadata, DeletionVectorReplacement,
    ExternalDataFile, IndexDelta, IndexRebaseDelta, RebaseRequest, RebaseResult,
    ReconciliationOutcome, RestCatalogConfig, TaskCompletion, TaskFailureCode, WalRange,
};
use uuid::Uuid;

#[tokio::test]
async fn rebases_append_reconciliation_directly_on_external_rewrite()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = TableFixture::new().await?;

    // Publish revision 1 -> S1 with F1.
    fixture.materialize_files(&["f1"], false).await?;
    let (first, input) = fixture.claim_reconciliation(10).await?;
    let prepared = prepare_append(&fixture.published_table(), &input).await?;
    fixture.commit_reconciliation(&first.token, prepared).await?;
    let s1 = fixture.published_table().metadata().current_snapshot_id();

    // Materialize revision 2 (unreconciled F2) and claim reconciliation against S1.
    fixture.materialize_files(&["f2"], false).await?;
    let (second, _) = fixture.claim_reconciliation(11).await?;

    // External compaction rewrites F1 -> F_compacted in snapshot S2.
    let s2 = 900_002;
    fixture
        .env
        .metadata
        .complete_task(
            &second.token,
            TaskCompletion::Reconcile(ReconciliationOutcome::Rebase(RebaseRequest {
                base_snapshot_id: s1,
                target_snapshot_id: s2,
                target_schema_id: 0,
                requires_index_rebase: false,
                removed_data_files: vec!["memory://table/data/f1.parquet".into()],
                added_data_files: vec![ExternalDataFile {
                    metadata: sample_file("compacted"),
                    schema_id: 0,
                }],
                removed_delete_files: Vec::new(),
                added_delete_files: Vec::new(),
            })),
        )
        .await?;

    let debug = fixture.debug_table().await?;
    assert_eq!(debug.state.reconciled_snapshot_id, Some(s2));
    assert_eq!(debug.state.reconciled_revision, 1);
    assert_eq!(debug.state.desired_revision, 2);
    assert!(debug.state.pending_rebase().is_none());
    assert!(debug.pending_rebase.is_none());

    // Next claim immediately dispatches Reconcile anchored at S2 with only F2.
    let (_, rebased_input) = fixture.claim_reconciliation(12).await?;

    insta::assert_yaml_snapshot!(
        (
            rebased_input.plan.base_revision,
            rebased_input.plan.target_revision,
            rebased_input.plan.base_snapshot_id,
            rebased_input
                .files
                .iter()
                .map(|file| file.metadata.path.as_str())
                .collect::<Vec<_>>(),
        ),
        @r#"
    - 1
    - 2
    - 900002
    - - "memory://table/data/f2.parquet"
    "#
    );

    fixture.close().await?;
    Ok(())
}

#[tokio::test]
async fn coordinates_upsert_index_rebase_fences_materializer_and_resumes_reconciliation()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = TableFixture::new().await?;

    // Revision 1: F1 published at S1.
    fixture.materialize_files(&["f1"], true).await?;
    let (first, first_input) = fixture.claim_reconciliation(10).await?;
    let first_prepared = prepare_append(&fixture.published_table(), &first_input).await?;
    fixture
        .commit_reconciliation(&first.token, first_prepared)
        .await?;
    let s1 = fixture.published_table().metadata().current_snapshot_id();

    // Revision 2 (unreconciled): F2 + DV targeting F1.
    let stale_dv = sample_vector("stale-dv", "memory://table/data/f1.parquet", 1);
    fixture
        .materialize(
            vec![sample_file("f2")],
            vec![DeletionVectorReplacement {
                previous: None,
                current: stale_dv,
            }],
            true,
        )
        .await?;

    // Append another WAL batch and start an in-flight Materialize task concurrently with Reconcile.
    fixture.append_wal_batch().await?;
    fixture.advance_clock(15_000);
    let reconcile = common::claim_foreground(&fixture.env.metadata, Uuid::from_u128(21))
        .await?
        .ok_or("missing reconcile")?;
    let active_materialize = common::claim_foreground(&fixture.env.metadata, Uuid::from_u128(20))
        .await?
        .ok_or("missing active materialize")?;
    assert!(matches!(
        active_materialize.task,
        ClaimedTask::Materialize { .. }
    ));
    assert!(matches!(reconcile.task, ClaimedTask::Reconcile(_)));

    // Reconcile detects external compaction F1 -> F_compacted at S2 and requests index rebase.
    let s2 = 900_123;
    fixture
        .env
        .metadata
        .complete_task(
            &reconcile.token,
            TaskCompletion::Reconcile(ReconciliationOutcome::Rebase(RebaseRequest {
                base_snapshot_id: s1,
                target_snapshot_id: s2,
                target_schema_id: 0,
                requires_index_rebase: true,
                removed_data_files: vec!["memory://table/data/f1.parquet".into()],
                added_data_files: vec![ExternalDataFile {
                    metadata: sample_file("compacted"),
                    schema_id: 0,
                }],
                removed_delete_files: Vec::new(),
                added_delete_files: Vec::new(),
            })),
        )
        .await?;

    // The in-flight Materialize attempt must be fenced immediately.
    let stale_mat = common::empty_materialization_result(&active_materialize)?;
    insta::assert_compact_debug_snapshot!(
        fixture
            .env
            .metadata
            .complete_task(&active_materialize.token, TaskCompletion::Materialize(stale_mat))
            .await
            .err(),
        @"Some(TaskFenced)"
    );

    // Next foreground claim dispatches ClaimedTask::RebaseIndex (and Reconcile is suspended).
    let rebase_task = common::claim_foreground(&fixture.env.metadata, Uuid::from_u128(22))
        .await?
        .ok_or("missing rebase task")?;
    let ClaimedTask::RebaseIndex {
        applied_through,
        last_index_delta,
        rebase,
        ..
    } = rebase_task.task
    else {
        panic!("expected RebaseIndex, got {:?}", rebase_task.task);
    };
    let rebase_id = rebase.id;
    assert_eq!(applied_through, 2);
    assert!(matches!(
        last_index_delta,
        Some(AcceptedIndexDelta::Materialize(IndexDelta {
            range: WalRange { start: 1, end: 2 },
            ..
        }))
    ));
    assert!(
        common::claim_foreground(&fixture.env.metadata, Uuid::from_u128(23))
            .await?
            .is_none()
    );

    // Complete rebase with a new DV targeting F_compacted.
    let rebased_dv = sample_vector("rebased-dv", "memory://table/data/compacted.parquet", 1);
    let rebase_result = RebaseResult {
        rebase_id,
        index_delta: rebase_task.token.attempt_id,
        deletion_vectors: vec![DeletionVectorReplacement {
            previous: None,
            current: rebased_dv.clone(),
        }],
    };
    fixture
        .env
        .metadata
        .complete_task(
            &rebase_task.token,
            TaskCompletion::RebaseIndex(rebase_result.clone()),
        )
        .await?;
    // Exact retry is idempotent.
    fixture
        .env
        .metadata
        .complete_task(
            &rebase_task.token,
            TaskCompletion::RebaseIndex(rebase_result),
        )
        .await?;

    // Reconcile is re-enqueued immediately against S2 with F2 + rebased_dv (no stale F1 DV).
    let next_reconcile = common::claim_foreground(&fixture.env.metadata, Uuid::from_u128(24))
        .await?
        .ok_or("missing re-enqueued reconcile")?;
    let ClaimedTask::Reconcile(recon_input) = next_reconcile.task else {
        panic!("expected Reconcile, got {:?}", next_reconcile.task);
    };
    insta::assert_yaml_snapshot!(
        (
            recon_input.plan.base_revision,
            recon_input.plan.target_revision,
            recon_input.plan.base_snapshot_id,
            recon_input
                .files
                .iter()
                .map(|file| file.metadata.path.as_str())
                .collect::<Vec<_>>(),
            recon_input
                .added_vectors
                .iter()
                .map(|v| (v.metadata.puffin_path.as_str(), v.metadata.target_file.as_str()))
                .collect::<Vec<_>>(),
            recon_input.removed_vectors.len(),
        ),
        @r#"
    - 1
    - 3
    - 900123
    - - "memory://table/data/f2.parquet"
    - - - "memory://table/data/rebased-dv.puffin"
        - "memory://table/data/compacted.parquet"
    - 0
    "#
    );

    // Pending WAL batch resumes on the Materialize lane and sees the rebase delta.
    fixture.advance_clock(15_000);
    let next_materialize = common::claim_foreground(&fixture.env.metadata, Uuid::from_u128(25))
        .await?
        .ok_or("missing resumed materialize")?;
    let ClaimedTask::Materialize {
        last_index_delta, ..
    } = next_materialize.task
    else {
        panic!("expected Materialize, got {:?}", next_materialize.task);
    };
    assert_eq!(
        last_index_delta,
        Some(AcceptedIndexDelta::Rebase(IndexRebaseDelta {
            id: rebase_task.token.attempt_id,
            seq: 1,
            applied_through: 2,
        }))
    );

    fixture.close().await?;
    Ok(())
}

#[tokio::test]
async fn resuming_halted_table_with_pending_rebase_reschedules_rebase_only()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = TableFixture::new().await?;

    fixture.materialize_files(&["f1"], true).await?;
    let (first, first_input) = fixture.claim_reconciliation(10).await?;
    let first_prepared = prepare_append(&fixture.published_table(), &first_input).await?;
    fixture
        .commit_reconciliation(&first.token, first_prepared)
        .await?;
    let s1 = fixture.published_table().metadata().current_snapshot_id();

    fixture.materialize_files(&["f2"], true).await?;
    let (reconcile, _) = fixture.claim_reconciliation(11).await?;
    let reconcile_token = reconcile.token;

    fixture
        .env
        .metadata
        .complete_task(
            &reconcile_token,
            TaskCompletion::Reconcile(ReconciliationOutcome::Rebase(RebaseRequest {
                base_snapshot_id: s1,
                target_snapshot_id: 777,
                target_schema_id: 0,
                requires_index_rebase: true,
                removed_data_files: vec!["memory://table/data/f1.parquet".into()],
                added_data_files: vec![ExternalDataFile {
                    metadata: sample_file("compacted"),
                    schema_id: 0,
                }],
                removed_delete_files: Vec::new(),
                added_delete_files: Vec::new(),
            })),
        )
        .await?;

    let rebase_task = common::claim_foreground(&fixture.env.metadata, Uuid::from_u128(30))
        .await?
        .ok_or("missing rebase task")?;
    assert!(matches!(rebase_task.task, ClaimedTask::RebaseIndex { .. }));

    // Halt the table due to a non-transient error during RebaseIndex.
    fixture
        .env
        .metadata
        .fail_task(&rebase_task.token, TaskFailureCode::TableNotFound)
        .await?;
    assert!(fixture.debug_table().await?.state.is_halted());

    // Resuming must reschedule ONLY RebaseIndex (not Reconcile against stale S1).
    fixture
        .env
        .metadata
        .resume_table(&fixture.catalog, fixture.table.metadata().uuid())
        .await?;

    let resumed = common::claim_foreground(&fixture.env.metadata, Uuid::from_u128(31))
        .await?
        .ok_or("missing resumed rebase task")?;
    assert!(matches!(resumed.task, ClaimedTask::RebaseIndex { .. }));
    assert!(
        common::claim_foreground(&fixture.env.metadata, Uuid::from_u128(32))
            .await?
            .is_none()
    );

    fixture.close().await?;
    Ok(())
}

#[tokio::test]
async fn complete_reconciliation_confirms_commit_in_ancestry_after_external_compaction()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = TableFixture::new().await?;

    fixture.materialize_files(&["f1"], false).await?;
    let (task, input) = fixture.claim_reconciliation(40).await?;
    let task_token = task.token;
    let prepared = prepare_append(&fixture.published_table(), &input).await?;

    // Simulate our commit succeeding on the catalog, followed immediately by an external Replace.
    let catalog = se_metadata::CatalogConfig::Rest(RestCatalogConfig {
        uri: fixture.env.server.uri(),
        warehouse: None,
        properties: HashMap::new(),
    })
    .to_catalog(
        &fixture.catalog,
        std::sync::Arc::new(iceberg::io::MemoryStorageFactory),
    )
    .await?;

    catalog
        .update_table(
            TableCommit::builder()
                .ident(fixture.table.identifier().clone())
                .updates(prepared.updates.clone())
                .requirements(prepared.requirements.clone())
                .build(),
        )
        .await?;
    let after_ours = fixture.published_table();
    let our_snapshot_id = after_ours
        .metadata()
        .current_snapshot_id()
        .ok_or("missing our snapshot")?;

    let compacted_file = DataFileBuilder::default()
        .content(DataContentType::Data)
        .file_path("memory://table/data/compacted.parquet".into())
        .file_format(DataFileFormat::Parquet)
        .partition(Struct::empty())
        .partition_spec_id(0)
        .record_count(10)
        .file_size_in_bytes(128)
        .build()?;
    commit_external_replace(
        &*catalog,
        &after_ours,
        vec![compacted_file],
        Vec::new(),
        fixture.env.rng.clone(),
    )
    .await?;
    let after_external = fixture.published_table();
    assert_ne!(
        after_external.metadata().current_snapshot_id(),
        Some(our_snapshot_id)
    );

    // complete_reconciliation must find our commit in ancestry and anchor reconciled_snapshot_id at our_snapshot_id.
    fixture
        .env
        .metadata
        .complete_task(
            &task_token,
            TaskCompletion::Reconcile(ReconciliationOutcome::Commit(prepared)),
        )
        .await?;

    let debug = fixture.debug_table().await?;
    assert_eq!(debug.state.reconciled_revision, 1);
    assert_eq!(debug.state.reconciled_snapshot_id, Some(our_snapshot_id));

    fixture.close().await?;
    Ok(())
}

fn sample_vector(name: &str, target: &str, cardinality: u64) -> DeletionVectorMetadata {
    DeletionVectorMetadata {
        puffin_path: format!("memory://table/data/{name}.puffin"),
        target_file: target.into(),
        cardinality,
        file_size: 128,
        offset: 4,
        length: 32,
    }
}
