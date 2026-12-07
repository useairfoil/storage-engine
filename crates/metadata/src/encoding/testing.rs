use std::collections::BTreeMap;

use bytes::Bytes;
use chrono::{DateTime, Utc};
use iceberg::{NamespaceIdent, TableIdent, TableRequirement, TableUpdate, spec::DataFileFormat};
use se_common::golden::GoldenFixture;
use serde::Serialize;
use ulid::Ulid;
use uuid::Uuid;

use super::{
    CatalogKey, CatalogValue, DataFileRevisionValue, DeletionVectorRevisionValue, FormatVersionKey,
    FormatVersionValue, ReadyWorkKey, ReceiptPruneCursorValue, TableKey, TableRecordType,
    WalStateValue, WorkerAssignmentKey, decode, encode, values::ProtoValue,
};
use crate::{
    AcceptedIndexDelta, BatchMetadata, CatalogId, DataFileMetadata, DeletionVectorMetadata,
    DeletionVectorReplacement, Error, ExternalDataFile, FORMAT_VERSION, IndexDelta,
    IndexRebaseDelta, IngestionState, LifecycleState, MaterializationResult, PendingRebase,
    PreparedCommit, ReconciliationPlan, ReconciliationState, Result, ScheduledTask, SuspendedWork,
    TableState, Task, TaskAssignment, TaskFailureCode, TaskToken, VersionedDataFile,
    VersionedDeletionVector, WalDeletion, WalRange,
    state::{PersistedTaskFailure, Target, TaskKind},
    tasks::{MaterializationReceipt, WalCleanupReceipt},
};

#[derive(Serialize)]
struct DecodedFixture {
    format_version: FormatVersionValue,
    catalog_secret_id: String,
    wal_state: WalStateValue,
    receipt_prune_cursor_hex: String,
    batch_metadata: BatchMetadata,
    wal_deletion: WalDeletion,
    table_state: TableState,
    table_state_rebasing: TableState,
    table_state_halted: TableState,
    table_state_halted_rebase: TableState,
    table_state_deleting: TableState,
    pending_rebase: PendingRebase,
    targets: Vec<Target>,
    task_assignments: Vec<TaskAssignment>,
    versioned_data_files: Vec<VersionedDataFile>,
    versioned_deletion_vector: VersionedDeletionVector,
    data_file_revision: DataFileRevisionValue,
    deletion_vector_revision: DeletionVectorRevisionValue,
    materialization_receipt: MaterializationReceipt,
    wal_cleanup_receipt: WalCleanupReceipt,
    task_failures: Vec<PersistedTaskFailure>,
    prepared_commit: PreparedCommit,
}

/// Decodes every persisted value from a frozen golden fixture into JSON for snapshot verification.
pub fn decode_golden_fixture(fixture: &GoldenFixture) -> Result<serde_json::Value> {
    let catalog: CatalogValue = decode_hex(&fixture.values, "catalog")?;
    let receipt_prune_cursor: ReceiptPruneCursorValue =
        decode_hex(&fixture.values, "receipt_prune_cursor")?;
    let decoded = DecodedFixture {
        format_version: decode_hex(&fixture.values, "format_version")?,
        catalog_secret_id: catalog.secret_id.to_string(),
        wal_state: decode_hex(&fixture.values, "wal_state")?,
        receipt_prune_cursor_hex: hex::encode(&receipt_prune_cursor.key_suffix),
        batch_metadata: decode_hex(&fixture.values, "batch_metadata")?,
        wal_deletion: decode_hex(&fixture.values, "wal_deletion")?,
        table_state: decode_hex(&fixture.values, "table_state")?,
        table_state_rebasing: decode_hex(&fixture.values, "table_state_rebasing")?,
        table_state_halted: decode_hex(&fixture.values, "table_state_halted")?,
        table_state_halted_rebase: decode_hex(&fixture.values, "table_state_halted_rebase")?,
        table_state_deleting: decode_hex(&fixture.values, "table_state_deleting")?,
        pending_rebase: decode_hex(&fixture.values, "pending_rebase")?,
        targets: vec![
            decode_hex(&fixture.values, "target_materialize")?,
            decode_hex(&fixture.values, "target_reconcile")?,
            decode_hex(&fixture.values, "target_delete_table")?,
            decode_hex(&fixture.values, "target_garbage_collect_wal")?,
        ],
        task_assignments: vec![
            decode_hex(&fixture.values, "task_assignment_materialize")?,
            decode_hex(&fixture.values, "task_assignment_rebase_index")?,
            decode_hex(&fixture.values, "task_assignment_reconcile")?,
            decode_hex(&fixture.values, "task_assignment_delete_table")?,
            decode_hex(&fixture.values, "task_assignment_garbage_collect_wal")?,
        ],
        versioned_data_files: vec![
            decode_hex(&fixture.values, "versioned_data_file_avro")?,
            decode_hex(&fixture.values, "versioned_data_file_orc")?,
            decode_hex(&fixture.values, "versioned_data_file_parquet")?,
            decode_hex(&fixture.values, "versioned_data_file_puffin")?,
        ],
        versioned_deletion_vector: decode_hex(&fixture.values, "versioned_deletion_vector")?,
        data_file_revision: decode_hex(&fixture.values, "data_file_revision")?,
        deletion_vector_revision: decode_hex(&fixture.values, "deletion_vector_revision")?,
        materialization_receipt: decode_hex(&fixture.values, "materialization_receipt")?,
        wal_cleanup_receipt: decode_hex(&fixture.values, "wal_cleanup_receipt")?,
        task_failures: vec![
            decode_hex(&fixture.values, "task_failure_reconciliation_conflict")?,
            decode_hex(&fixture.values, "task_failure_table_not_found")?,
            decode_hex(&fixture.values, "task_failure_catalog_not_found")?,
            decode_hex(&fixture.values, "task_failure_table_uuid_mismatch")?,
            decode_hex(&fixture.values, "task_failure_schema_not_found")?,
            decode_hex(&fixture.values, "task_failure_unsupported_reconciliation")?,
            decode_hex(&fixture.values, "task_failure_catalog_error")?,
            decode_hex(&fixture.values, "task_failure_storage_error")?,
            decode_hex(&fixture.values, "task_failure_materialization_error")?,
            decode_hex(&fixture.values, "task_failure_lease_expired")?,
            decode_hex(&fixture.values, "task_failure_internal_error")?,
        ],
        prepared_commit: decode_hex(&fixture.values, "prepared_commit")?,
    };

    Ok(serde_json::to_value(decoded)?)
}

/// Encodes representative keys and values for every persisted metadata record type.
pub fn build_golden_fixture() -> Result<GoldenFixture> {
    let catalog_id = CatalogId::from(Uuid::from_u128(1));
    let table_uuid = Uuid::from_u128(2);
    let worker_id = Uuid::from_u128(3);
    let attempt_id = Uuid::from_u128(4);
    let plan_id = Uuid::from_u128(5);
    let delta_id = Uuid::from_u128(6);
    let rebase_id = Uuid::from_u128(7);
    let secret_id = Ulid::from_bytes([
        0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef, 0xfe, 0xdc, 0xba, 0x98, 0x76, 0x54, 0x32,
        0x10,
    ]);
    // PANIC: Fixed test timestamp is in valid range.
    let timestamp = DateTime::<Utc>::from_timestamp(1_700_000_000, 123_456_789).expect("timestamp");
    let table_ident = TableIdent::new(
        NamespaceIdent::from_vec(vec!["analytics".into(), "prod".into()])?,
        "events".into(),
    );
    let table_key = TableKey {
        catalog_id: &catalog_id,
        table_uuid,
    };
    let target_materialize = Target {
        catalog_id: catalog_id.clone(),
        table_uuid,
        kind: TaskKind::Materialize,
    };

    let keys = BTreeMap::from([
        (
            "format_version".into(),
            hex::encode(FormatVersionKey::encode()),
        ),
        (
            "catalog".into(),
            hex::encode(CatalogKey { id: &catalog_id }.encode()),
        ),
        (
            "ready_work".into(),
            hex::encode(
                ReadyWorkKey {
                    target: &target_materialize,
                    at: timestamp,
                }
                .encode(),
            ),
        ),
        (
            "worker_assignment".into(),
            hex::encode(WorkerAssignmentKey { worker_id }.encode()),
        ),
        (
            "wal_state".into(),
            hex::encode(table_key.record(TableRecordType::WalState)),
        ),
        ("wal_batch".into(), hex::encode(table_key.wal_batch(42))),
        (
            "table_state".into(),
            hex::encode(table_key.record(TableRecordType::TableState)),
        ),
        (
            "data_file".into(),
            hex::encode(table_key.data_file("data/part-0001.parquet")),
        ),
        (
            "deletion_vector".into(),
            hex::encode(table_key.deletion_vector("data/part-0001.parquet", 7)),
        ),
        (
            "current_deletion_vector".into(),
            hex::encode(table_key.current_deletion_vector("data/part-0001.parquet")),
        ),
        (
            "prepared_commit".into(),
            hex::encode(table_key.record(TableRecordType::PreparedCommit)),
        ),
        (
            "materialization_receipt".into(),
            hex::encode(table_key.materialization_receipt(attempt_id)),
        ),
        (
            "wal_deletion".into(),
            hex::encode(table_key.wal_deletion(42)),
        ),
        (
            "wal_cleanup_receipt".into(),
            hex::encode(table_key.wal_cleanup_receipt(attempt_id)),
        ),
        (
            "receipt_prune_cursor".into(),
            hex::encode(table_key.receipt_prune_cursor(TableRecordType::MaterializationReceipt)),
        ),
        (
            "task_failure".into(),
            hex::encode(table_key.task_failure(TaskKind::Materialize)),
        ),
        (
            "pending_rebase".into(),
            hex::encode(table_key.record(TableRecordType::PendingRebase)),
        ),
        (
            "data_file_revision".into(),
            hex::encode(table_key.data_file_revision(7, "data/part-0001.parquet")),
        ),
        (
            "deletion_vector_revision".into(),
            hex::encode(table_key.deletion_vector_revision(7, "data/part-0001.parquet", 3)),
        ),
    ]);

    let token = TaskToken {
        worker_id,
        catalog_id: catalog_id.clone(),
        table_uuid,
        table_ident: table_ident.clone(),
        attempt_id,
    };
    let batch_metadata = BatchMetadata {
        schema_id: -7,
        timestamp,
        wal_size_bytes: 4096,
        location: "wal/0000000042.batch".into(),
    };
    let range = WalRange { start: 10, end: 25 };
    let plan = ReconciliationPlan {
        id: plan_id,
        base_revision: 3,
        target_revision: 7,
        base_snapshot_id: Some(987_654_321),
    };
    let data_file = DataFileMetadata {
        path: "data/part-0001.parquet".into(),
        format: DataFileFormat::Parquet,
        size: 16_384,
        num_rows: 1_000,
        partition_spec_id: 0,
        partition: BTreeMap::from([(-1, None), (1, Some(vec![0x01, 0x02])), (2, Some(vec![]))]),
        sort_order_id: Some(-2),
        column_sizes: BTreeMap::from([(1, 8_192), (2, 4_096)]),
        value_counts: BTreeMap::from([(1, 1_000), (2, 1_000)]),
        null_value_counts: BTreeMap::from([(1, 0), (2, 5)]),
        nan_value_counts: BTreeMap::from([(1, 0), (2, 1)]),
        lower_bounds: BTreeMap::from([(1, vec![0x00, 0x01])]),
        upper_bounds: BTreeMap::from([(1, vec![0xfe, 0xff])]),
    };
    let deletion_vector = DeletionVectorMetadata {
        puffin_path: "dv/0001.puffin".into(),
        target_file: "data/part-0001.parquet".into(),
        cardinality: 3,
        file_size: 256,
        offset: 16,
        length: 64,
    };
    let assignment_materialize = TaskAssignment {
        token: token.clone(),
        eligible_at: Some(timestamp),
        expires_at: timestamp,
        task: Task::Materialize {
            epoch: 9,
            range,
            schema_id: -7,
        },
    };
    let assignment_rebase_index = TaskAssignment {
        token: token.clone(),
        eligible_at: Some(timestamp),
        expires_at: timestamp,
        task: Task::RebaseIndex {
            epoch: 9,
            rebase_id,
        },
    };
    let assignment_reconcile = TaskAssignment {
        token: token.clone(),
        eligible_at: None,
        expires_at: timestamp,
        task: Task::Reconcile {
            plan: plan.clone(),
            has_deletion_vectors: true,
        },
    };
    let assignment_delete = TaskAssignment {
        token: token.clone(),
        eligible_at: Some(timestamp),
        expires_at: timestamp,
        task: Task::DeleteTable,
    };
    let wal_deletion = WalDeletion {
        sequence: 42,
        metadata: batch_metadata.clone(),
        queued_at: timestamp,
    };
    let assignment_gc = TaskAssignment {
        token: token.clone(),
        eligible_at: Some(timestamp),
        expires_at: timestamp,
        task: Task::GarbageCollectWal {
            batches: vec![wal_deletion.clone()],
        },
    };

    let table_state = TableState {
        table_ident: table_ident.clone(),
        checkpoint_interval_sec: 15,
        materialized_next: 25,
        desired_revision: 8,
        reconciled_revision: 7,
        reconciled_snapshot_id: Some(987_654_321),
        index_rebase_seq: 1,
        last_index_delta: Some(AcceptedIndexDelta::Materialize(IndexDelta {
            id: delta_id,
            range,
        })),
        lifecycle: LifecycleState::Active {
            ingestion: IngestionState::Normal {
                materialization: Some(ScheduledTask::Running {
                    assignment: Box::new(assignment_materialize.clone()),
                }),
                reconciliation: ReconciliationState::Prepared {
                    plan: plan.clone(),
                    task: ScheduledTask::Waiting {
                        eligible_at: timestamp,
                    },
                },
            },
            wal_cleanup: None,
        },
    };
    let table_state_rebasing = TableState {
        last_index_delta: Some(AcceptedIndexDelta::Rebase(IndexRebaseDelta {
            id: delta_id,
            seq: 1,
            applied_through: 25,
        })),
        lifecycle: LifecycleState::Active {
            ingestion: IngestionState::Rebasing {
                rebase_id: delta_id,
                task: ScheduledTask::Waiting {
                    eligible_at: timestamp,
                },
            },
            wal_cleanup: Some(ScheduledTask::Waiting {
                eligible_at: timestamp,
            }),
        },
        ..table_state.clone()
    };
    let table_state_halted = TableState {
        last_index_delta: None,
        lifecycle: LifecycleState::Halted {
            suspended: SuspendedWork::Reconciliation {
                plan,
                prepared: true,
            },
            wal_cleanup: None,
        },
        ..table_state.clone()
    };
    let table_state_halted_rebase = TableState {
        last_index_delta: None,
        lifecycle: LifecycleState::Halted {
            suspended: SuspendedWork::Rebase { rebase_id },
            wal_cleanup: None,
        },
        ..table_state.clone()
    };
    let table_state_deleting = TableState {
        last_index_delta: None,
        lifecycle: LifecycleState::Deleting {
            task: ScheduledTask::Waiting {
                eligible_at: timestamp,
            },
        },
        ..table_state.clone()
    };
    let pending_rebase = PendingRebase {
        id: rebase_id,
        base_revision: 3,
        base_snapshot_id: Some(987_654_321),
        target_snapshot_id: 987_654_322,
        target_schema_id: -7,
        removed_data_files: vec!["data/part-0000.parquet".into()],
        added_data_files: vec![ExternalDataFile {
            metadata: data_file.clone(),
            schema_id: -7,
        }],
        removed_delete_files: vec![DeletionVectorMetadata {
            puffin_path: "dv/0000.puffin".into(),
            cardinality: 1,
            ..deletion_vector.clone()
        }],
        added_delete_files: vec![deletion_vector.clone()],
    };

    let materialization_receipt = MaterializationReceipt {
        token: token.clone(),
        result: MaterializationResult {
            range,
            schema_id: -7,
            index_delta: Some(delta_id),
            data_files: vec![data_file.clone()],
            deletion_vectors: vec![DeletionVectorReplacement {
                previous: Some(DeletionVectorMetadata {
                    puffin_path: "dv/0000.puffin".into(),
                    cardinality: 1,
                    ..deletion_vector.clone()
                }),
                current: deletion_vector.clone(),
            }],
        },
        completed_at: timestamp,
    };
    let wal_cleanup_receipt = WalCleanupReceipt {
        token,
        completed_at: timestamp,
    };
    let prepared_commit = PreparedCommit {
        updates: vec![TableUpdate::SetProperties {
            updates: [("airfoil.revision".into(), "7".into())].into(),
        }],
        requirements: vec![
            TableRequirement::UuidMatch { uuid: table_uuid },
            TableRequirement::RefSnapshotIdMatch {
                r#ref: "main".into(),
                snapshot_id: Some(987_654_321),
            },
        ],
    };

    let mut values = BTreeMap::from([
        (
            "format_version".into(),
            encode_hex(&FormatVersionValue {
                version: FORMAT_VERSION,
            })?,
        ),
        ("catalog".into(), encode_hex(&CatalogValue { secret_id })?),
        (
            "wal_state".into(),
            encode_hex(&WalStateValue {
                next_sequence: 43,
                materializer_epoch: 9,
                pending_batches: 18,
                pending_bytes: 73_728,
                pending_deletion_batches: 1,
                pending_deletion_bytes: 4_096,
                last_worker_id: Some(worker_id),
            })?,
        ),
        (
            "receipt_prune_cursor".into(),
            encode_hex(&ReceiptPruneCursorValue {
                key_suffix: Bytes::copy_from_slice(attempt_id.as_bytes()),
            })?,
        ),
        ("batch_metadata".into(), encode_hex(&batch_metadata)?),
        ("wal_deletion".into(), encode_hex(&wal_deletion)?),
        ("table_state".into(), encode_hex(&table_state)?),
        (
            "table_state_rebasing".into(),
            encode_hex(&table_state_rebasing)?,
        ),
        (
            "table_state_halted".into(),
            encode_hex(&table_state_halted)?,
        ),
        (
            "table_state_halted_rebase".into(),
            encode_hex(&table_state_halted_rebase)?,
        ),
        (
            "table_state_deleting".into(),
            encode_hex(&table_state_deleting)?,
        ),
        ("pending_rebase".into(), encode_hex(&pending_rebase)?),
        (
            "target_materialize".into(),
            encode_hex(&target_materialize)?,
        ),
        (
            "target_reconcile".into(),
            encode_hex(&Target {
                kind: TaskKind::Reconcile,
                ..target_materialize.clone()
            })?,
        ),
        (
            "target_delete_table".into(),
            encode_hex(&Target {
                kind: TaskKind::DeleteTable,
                ..target_materialize.clone()
            })?,
        ),
        (
            "target_garbage_collect_wal".into(),
            encode_hex(&Target {
                kind: TaskKind::GarbageCollectWal,
                ..target_materialize
            })?,
        ),
        (
            "task_assignment_materialize".into(),
            encode_hex(&assignment_materialize)?,
        ),
        (
            "task_assignment_rebase_index".into(),
            encode_hex(&assignment_rebase_index)?,
        ),
        (
            "task_assignment_reconcile".into(),
            encode_hex(&assignment_reconcile)?,
        ),
        (
            "task_assignment_delete_table".into(),
            encode_hex(&assignment_delete)?,
        ),
        (
            "task_assignment_garbage_collect_wal".into(),
            encode_hex(&assignment_gc)?,
        ),
        (
            "versioned_data_file_avro".into(),
            encode_hex(&VersionedDataFile {
                metadata: DataFileMetadata {
                    path: "data/part-0001.avro".into(),
                    format: DataFileFormat::Avro,
                    size: 1_024,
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
                },
                schema_id: 1,
                added_revision: 1,
                removed_revision: None,
            })?,
        ),
        (
            "versioned_data_file_orc".into(),
            encode_hex(&VersionedDataFile {
                metadata: DataFileMetadata {
                    path: "data/part-0001.orc".into(),
                    format: DataFileFormat::Orc,
                    size: 2_048,
                    num_rows: 20,
                    partition_spec_id: 0,
                    partition: BTreeMap::new(),
                    sort_order_id: None,
                    column_sizes: BTreeMap::new(),
                    value_counts: BTreeMap::new(),
                    null_value_counts: BTreeMap::new(),
                    nan_value_counts: BTreeMap::new(),
                    lower_bounds: BTreeMap::new(),
                    upper_bounds: BTreeMap::new(),
                },
                schema_id: 1,
                added_revision: 2,
                removed_revision: None,
            })?,
        ),
        (
            "versioned_data_file_parquet".into(),
            encode_hex(&VersionedDataFile {
                metadata: data_file,
                schema_id: -7,
                added_revision: 7,
                removed_revision: Some(9),
            })?,
        ),
        (
            "versioned_data_file_puffin".into(),
            encode_hex(&VersionedDataFile {
                metadata: DataFileMetadata {
                    path: "data/part-0001.puffin".into(),
                    format: DataFileFormat::Puffin,
                    size: 512,
                    num_rows: 5,
                    partition_spec_id: 0,
                    partition: BTreeMap::new(),
                    sort_order_id: None,
                    column_sizes: BTreeMap::new(),
                    value_counts: BTreeMap::new(),
                    null_value_counts: BTreeMap::new(),
                    nan_value_counts: BTreeMap::new(),
                    lower_bounds: BTreeMap::new(),
                    upper_bounds: BTreeMap::new(),
                },
                schema_id: 1,
                added_revision: 3,
                removed_revision: None,
            })?,
        ),
        (
            "versioned_deletion_vector".into(),
            encode_hex(&VersionedDeletionVector {
                metadata: deletion_vector,
                added_revision: 7,
                removed_revision: None,
            })?,
        ),
        (
            "data_file_revision".into(),
            encode_hex(&DataFileRevisionValue {
                path: "data/part-0001.parquet".into(),
            })?,
        ),
        (
            "deletion_vector_revision".into(),
            encode_hex(&DeletionVectorRevisionValue {
                target_file: "data/part-0001.parquet".into(),
                added_revision: 3,
            })?,
        ),
        (
            "materialization_receipt".into(),
            encode_hex(&materialization_receipt)?,
        ),
        (
            "wal_cleanup_receipt".into(),
            encode_hex(&wal_cleanup_receipt)?,
        ),
        ("prepared_commit".into(), encode_hex(&prepared_commit)?),
    ]);

    for (name, code) in [
        (
            "task_failure_reconciliation_conflict",
            TaskFailureCode::ReconciliationConflict,
        ),
        (
            "task_failure_table_not_found",
            TaskFailureCode::TableNotFound,
        ),
        (
            "task_failure_catalog_not_found",
            TaskFailureCode::CatalogNotFound,
        ),
        (
            "task_failure_table_uuid_mismatch",
            TaskFailureCode::TableUuidMismatch,
        ),
        (
            "task_failure_schema_not_found",
            TaskFailureCode::SchemaNotFound,
        ),
        (
            "task_failure_unsupported_reconciliation",
            TaskFailureCode::UnsupportedReconciliation,
        ),
        ("task_failure_catalog_error", TaskFailureCode::CatalogError),
        ("task_failure_storage_error", TaskFailureCode::StorageError),
        (
            "task_failure_materialization_error",
            TaskFailureCode::MaterializationError,
        ),
        ("task_failure_lease_expired", TaskFailureCode::LeaseExpired),
        (
            "task_failure_internal_error",
            TaskFailureCode::InternalError,
        ),
    ] {
        values.insert(
            name.into(),
            encode_hex(&PersistedTaskFailure {
                code,
                failed_at: timestamp,
                consecutive_failures: 3,
            })?,
        );
    }

    Ok(GoldenFixture { keys, values })
}

fn decode_hex<T: ProtoValue>(values: &BTreeMap<String, String>, name: &str) -> Result<T> {
    let encoded = values
        .get(name)
        .ok_or(Error::InvalidEncoding("missing golden fixture value"))?;
    let bytes = hex::decode(encoded).map_err(|_| Error::InvalidEncoding("invalid hex"))?;
    decode(&bytes)
}

fn encode_hex<T: ProtoValue>(value: &T) -> Result<String> {
    Ok(hex::encode(encode(value)))
}
