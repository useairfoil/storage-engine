mod common;

use std::collections::{BTreeMap, HashMap};

use chrono::DateTime;
use common::TestEnvironment;
use iceberg::{
    TableCommit, TableIdent, TableRequirement, TableUpdate,
    spec::{
        DataContentType, DataFile, DataFileBuilder, DataFileFormat, FormatVersion, MAIN_BRANCH,
        ManifestListWriter, ManifestWriterBuilder, Operation, Snapshot, SnapshotReference,
        SnapshotRetention, Struct, Summary,
    },
    table::Table,
};
use se_common::{
    clock::{MockSystemClock, SystemClock},
    id::IdGenerator,
    rand::SeRand,
};
use se_iceberg::testing::test_table;
use se_metadata::{
    AcceptedIndexDelta, CHECKPOINT_INTERVAL_PROPERTY, CatalogConfig, CatalogId, ClaimedTask,
    DataFileMetadata, DeletionVectorMetadata, DeletionVectorReplacement, ExternalDataFile,
    IndexDelta, IndexRebaseDelta, MaterializationResult, PreparedCommit,
    RECONCILIATION_ID_PROPERTY, REVISION_PROPERTY, RebaseRequest, RebaseResult,
    ReconciliationInput, ReconciliationOutcome, RestCatalogConfig, TaskCompletion, TaskFailureCode,
    TaskToken, WalRange,
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

struct RebaseFixture {
    env: TestEnvironment,
    catalog: CatalogId,
    table: Table,
}

#[tokio::test]
async fn rebases_append_reconciliation_directly_on_external_rewrite()
-> Result<(), Box<dyn std::error::Error>> {
    let fixture = RebaseFixture::new().await?;

    // Publish revision 1 -> S1 with F1.
    fixture.materialize_files(&["f1"], None).await?;
    let (first_token, input) = fixture.claim_reconciliation(10).await?;
    let prepared = prepare_append(&fixture.published_table(), &input).await?;
    fixture
        .env
        .metadata
        .complete_task(
            &first_token,
            TaskCompletion::Reconcile(ReconciliationOutcome::Commit(prepared)),
        )
        .await?;
    let s1 = fixture.published_table().metadata().current_snapshot_id();

    // Materialize revision 2 (unreconciled F2) and claim reconciliation against S1.
    fixture.materialize_files(&["f2"], None).await?;
    let (second_token, _) = fixture.claim_reconciliation(11).await?;

    // External compaction rewrites F1 -> F_compacted in snapshot S2.
    let s2 = 900_002;
    fixture
        .env
        .metadata
        .complete_task(
            &second_token,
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
    let fixture = RebaseFixture::new().await?;

    // Revision 1: F1 published at S1.
    fixture.materialize_files(&["f1"], Some(true)).await?;
    let (first_token, first_input) = fixture.claim_reconciliation(10).await?;
    let first_prepared = prepare_append(&fixture.published_table(), &first_input).await?;
    fixture
        .env
        .metadata
        .complete_task(
            &first_token,
            TaskCompletion::Reconcile(ReconciliationOutcome::Commit(first_prepared)),
        )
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
    let fixture = RebaseFixture::new().await?;

    fixture.materialize_files(&["f1"], Some(true)).await?;
    let (first_token, first_input) = fixture.claim_reconciliation(10).await?;
    let first_prepared = prepare_append(&fixture.published_table(), &first_input).await?;
    fixture
        .env
        .metadata
        .complete_task(
            &first_token,
            TaskCompletion::Reconcile(ReconciliationOutcome::Commit(first_prepared)),
        )
        .await?;
    let s1 = fixture.published_table().metadata().current_snapshot_id();

    fixture.materialize_files(&["f2"], Some(true)).await?;
    let (reconcile_token, _) = fixture.claim_reconciliation(11).await?;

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
    let fixture = RebaseFixture::new().await?;

    fixture.materialize_files(&["f1"], None).await?;
    let (task_token, input) = fixture.claim_reconciliation(40).await?;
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
    replace_snapshot(&*catalog, &after_ours, vec![compacted_file]).await?;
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

impl RebaseFixture {
    async fn new() -> Result<Self, Box<dyn std::error::Error>> {
        let env = TestEnvironment::new().await?;
        let catalog = CatalogId::from(Uuid::from_u128(1));
        let table = test_table(
            TableIdent::from_strs(["test", "table"])?,
            Uuid::from_u128(42),
            FormatVersion::V3,
            HashMap::from([(CHECKPOINT_INTERVAL_PROPERTY.into(), "15".into())]),
        )?;
        env.server.put_table(table.clone());

        let config = CatalogConfig::Rest(RestCatalogConfig {
            uri: env.server.uri(),
            warehouse: None,
            properties: HashMap::new(),
        });
        env.metadata.create_catalog(catalog.clone(), config).await?;
        env.metadata
            .resolve_table(&catalog, table.identifier())
            .await?;

        Ok(Self {
            env,
            catalog,
            table,
        })
    }

    fn advance_clock(&self, delta_ms: i64) {
        self.env
            .clock
            .set(self.env.clock.now().timestamp_millis() + delta_ms);
    }

    fn published_table(&self) -> Table {
        self.env
            .server
            .table(self.table.identifier())
            .expect("table registered in mock catalog")
    }

    async fn debug_table(&self) -> Result<se_metadata::TableDebugState, se_metadata::Error> {
        self.env
            .metadata
            .debug_table(&self.catalog, self.table.metadata().uuid())
            .await
    }

    async fn append_wal_batch(&self) -> Result<(), Box<dyn std::error::Error>> {
        let batch_id = self.env.rng.rng().gen_uuid();
        let location = format!("wal/{batch_id}.batch");
        self.env
            .metadata
            .wal_append(
                &self.catalog,
                self.table.metadata().uuid(),
                self.table.identifier(),
                0,
                &location,
                DateTime::from_timestamp_millis(1_000).expect("valid timestamp"),
                64,
            )
            .await?;
        Ok(())
    }

    async fn materialize_files(
        &self,
        names: &[&str],
        with_index_delta: Option<bool>,
    ) -> Result<(), Box<dyn std::error::Error>> {
        self.materialize(
            names.iter().map(|name| sample_file(name)).collect(),
            Vec::new(),
            with_index_delta.unwrap_or(false),
        )
        .await
    }

    async fn materialize(
        &self,
        data_files: Vec<DataFileMetadata>,
        deletion_vectors: Vec<DeletionVectorReplacement>,
        with_index_delta: bool,
    ) -> Result<(), Box<dyn std::error::Error>> {
        self.append_wal_batch().await?;
        self.advance_clock(15_000);
        let task = common::claim_foreground(&self.env.metadata, Uuid::from_u128(1))
            .await?
            .ok_or("missing materialization task")?;
        let ClaimedTask::Materialize {
            range, schema_id, ..
        } = task.task
        else {
            return Err("expected materialization task".into());
        };
        let result = MaterializationResult {
            range,
            schema_id,
            index_delta: with_index_delta.then_some(task.token.attempt_id),
            data_files,
            deletion_vectors,
        };
        self.env
            .metadata
            .complete_task(&task.token, TaskCompletion::Materialize(result))
            .await?;
        Ok(())
    }

    async fn claim_reconciliation(
        &self,
        worker: u128,
    ) -> Result<(TaskToken, ReconciliationInput), Box<dyn std::error::Error>> {
        self.advance_clock(5_000);
        let task = common::claim_foreground(&self.env.metadata, Uuid::from_u128(worker))
            .await?
            .ok_or("missing reconciliation task")?;
        let ClaimedTask::Reconcile(input) = task.task else {
            return Err(format!("expected reconciliation task, got {:?}", task.task).into());
        };
        Ok((task.token, input))
    }

    async fn close(self) -> Result<(), Box<dyn std::error::Error>> {
        self.env.metadata.close().await?;
        Ok(())
    }
}

fn sample_file(name: &str) -> DataFileMetadata {
    DataFileMetadata {
        path: format!("memory://table/data/{name}.parquet"),
        format: DataFileFormat::Parquet,
        size: 128,
        num_rows: 10,
        partition_spec_id: 0,
        partition: BTreeMap::new(),
        sort_order_id: None,
        column_sizes: BTreeMap::new(),
        value_counts: BTreeMap::new(),
        null_value_counts: BTreeMap::new(),
        nan_value_counts: BTreeMap::new(),
        lower_bounds: BTreeMap::new(),
        upper_bounds: BTreeMap::new(),
    }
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

async fn prepare_append(
    table: &Table,
    input: &ReconciliationInput,
) -> Result<PreparedCommit, Box<dyn std::error::Error>> {
    let files = input
        .files
        .iter()
        .map(|file| {
            DataFileBuilder::default()
                .content(DataContentType::Data)
                .file_path(file.metadata.path.clone())
                .file_format(file.metadata.format)
                .partition(Struct::empty())
                .partition_spec_id(file.metadata.partition_spec_id)
                .record_count(file.metadata.num_rows)
                .file_size_in_bytes(file.metadata.size)
                .build()
        })
        .collect::<Result<Vec<_>, _>>()?;

    let prepared = se_iceberg::snapshot::prepare_append(
        table,
        input.plan.id,
        files,
        HashMap::from([
            (RECONCILIATION_ID_PROPERTY.into(), input.plan.id.to_string()),
            (
                REVISION_PROPERTY.into(),
                input.plan.target_revision.to_string(),
            ),
        ]),
        std::sync::Arc::new(MockSystemClock::with_time(
            table.metadata().last_updated_ms() + 1,
        )),
        CancellationToken::new(),
    )
    .await?;

    Ok(PreparedCommit {
        updates: prepared.updates,
        requirements: prepared.requirements,
    })
}

async fn replace_snapshot(
    catalog: &dyn iceberg::Catalog,
    table: &Table,
    live_data: Vec<DataFile>,
) -> Result<Table, Box<dyn std::error::Error>> {
    let metadata = table.metadata();
    let rng = SeRand::new(metadata.next_sequence_number() as u64 + 500);
    let token = rng.rng().gen_uuid();
    let snapshot_id = i64::from_be_bytes(token.as_bytes()[..8].try_into()?) & i64::MAX;
    let sequence = metadata.next_sequence_number();
    let root = format!(
        "{}/metadata/{token}",
        metadata.location().trim_end_matches('/')
    );
    let mut writer = ManifestWriterBuilder::new(
        table.file_io().new_output(format!("{root}-0.avro"))?,
        Some(snapshot_id),
        metadata.current_schema().clone(),
        metadata.default_partition_spec().as_ref().clone(),
    )
    .build_v3_data();
    for file in live_data {
        writer.add_file(file, sequence)?;
    }
    let manifest = writer.write_manifest_file().await?;
    let manifest_list = format!("{root}-list.avro");
    let mut list_writer = ManifestListWriter::v3(
        table.file_io().new_output(&manifest_list)?.writer().await?,
        snapshot_id,
        metadata.current_snapshot_id(),
        sequence,
        Some(metadata.next_row_id()),
    );
    list_writer.add_manifests([manifest].into_iter())?;
    let assigned_rows =
        list_writer.next_row_id().ok_or("missing row ids")? - metadata.next_row_id();
    list_writer.close().await?;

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

    Ok(catalog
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
        .await?)
}
