mod common;

use std::collections::HashMap;

use chrono::DateTime;
use common::MetadataServerHarness;
use iceberg::{
    TableIdent, TableRequirement, TableUpdate,
    spec::{
        DataContentType, DataFileBuilder, DataFileFormat, FormatVersion, MAIN_BRANCH, Operation,
        Snapshot, SnapshotReference, SnapshotRetention, Struct, Summary,
    },
};
use se_iceberg::testing::{commit_external_replace, test_table};
use se_metadata::{
    BatchMetadata, CHECKPOINT_INTERVAL_PROPERTY, CatalogConfig, CatalogId, ClaimedTask,
    DataFileMetadata, MaterializationResult, PreparedCommit, RECONCILIATION_ID_PROPERTY,
    REVISION_PROPERTY, ReconciliationOutcome, RestCatalogConfig, TablePatch, TaskCompletion,
    TaskFailureCode, TaskToken, WalRange,
    http::{CatalogPayload, CompleteTaskRequest, ErrorBody, WalAppendRequest},
};
use se_metadata_client::MetadataClient;
use uuid::Uuid;

#[tokio::test]
async fn structured_http_error_codes_disambiguate_404_409_and_400_responses()
-> Result<(), Box<dyn std::error::Error>> {
    let mut harness = MetadataServerHarness::start().await?;
    let catalog_id = CatalogId::new("0195f0c0-0000-7000-8000-000000000001")?;
    let missing_catalog = CatalogId::new("0195f0c0-0000-7000-8000-000000000002")?;

    let get_missing_catalog = harness
        .get_error(&format!("/catalogs/{missing_catalog}"))
        .await?;
    let invalid_catalog_id = harness.get_error("/catalogs/not-a-uuid").await?;

    let config = CatalogConfig::Rest(RestCatalogConfig {
        uri: harness.stack.server.uri(),
        warehouse: None,
        properties: HashMap::new(),
    });
    harness
        .stack
        .metadata
        .create_catalog(catalog_id.clone(), config.clone())
        .await?;

    let duplicate_catalog = harness
        .post_error(
            "/catalogs",
            &CatalogPayload {
                id: catalog_id.to_string(),
                config,
            },
        )
        .await?;

    let missing_table = harness
        .get_error(&format!("/catalogs/{catalog_id}/tables/test/missing"))
        .await?;
    let unresolved_table = harness
        .get_error(&format!(
            "/catalogs/{catalog_id}/by-uuid/{}/status",
            Uuid::from_u128(999)
        ))
        .await?;

    let table_uuid = Uuid::from_u128(10);
    let other_uuid = Uuid::from_u128(11);
    let ident = TableIdent::from_strs(["test", "events"])?;
    let other_ident = TableIdent::from_strs(["test", "other"])?;
    harness.stack.server.put_table(test_table(
        ident.clone(),
        table_uuid,
        FormatVersion::V3,
        HashMap::new(),
    )?);
    harness.stack.server.put_table(test_table(
        other_ident.clone(),
        other_uuid,
        FormatVersion::V3,
        HashMap::new(),
    )?);
    harness
        .stack
        .metadata
        .resolve_table(&catalog_id, &ident)
        .await?;

    let ident_mismatch = harness
        .post_error(
            &format!("/catalogs/{catalog_id}/by-uuid/{table_uuid}/wal"),
            &WalAppendRequest {
                table_ident: other_ident.clone(),
                batch: BatchMetadata {
                    schema_id: 0,
                    location: "wal/0".into(),
                    timestamp: DateTime::UNIX_EPOCH,
                    wal_size_bytes: 64,
                },
            },
        )
        .await?;

    let uuid_mismatch = harness
        .patch_error(
            &format!("/catalogs/{catalog_id}/by-uuid/{table_uuid}"),
            &TablePatch {
                table_ident: other_ident,
            },
        )
        .await?;

    let stale_token = TaskToken {
        worker_id: Uuid::from_u128(1),
        catalog_id: catalog_id.clone(),
        table_uuid,
        table_ident: ident.clone(),
        attempt_id: Uuid::from_u128(2),
    };
    let task_fenced = harness.post_error("/tasks/heartbeat", &stale_token).await?;
    let invalid_result = harness
        .post_error(
            "/tasks/complete",
            &CompleteTaskRequest {
                token: stale_token,
                completion: TaskCompletion::Materialize(MaterializationResult {
                    range: WalRange { start: 5, end: 5 },
                    schema_id: 0,
                    index_delta: None,
                    data_files: Vec::new(),
                    deletion_vectors: Vec::new(),
                }),
            },
        )
        .await?;

    harness
        .stack
        .metadata
        .delete_table(&catalog_id, table_uuid)
        .await?;
    let table_deleting = harness
        .post_error(
            &format!("/catalogs/{catalog_id}/by-uuid/{table_uuid}/wal"),
            &WalAppendRequest {
                table_ident: ident,
                batch: BatchMetadata {
                    schema_id: 0,
                    location: "wal/1".into(),
                    timestamp: DateTime::UNIX_EPOCH,
                    wal_size_bytes: 64,
                },
            },
        )
        .await?;

    insta::assert_yaml_snapshot!(
        vec![
            ("get_missing_catalog", get_missing_catalog),
            ("invalid_catalog_id", invalid_catalog_id),
            ("duplicate_catalog", duplicate_catalog),
            ("missing_table", missing_table),
            ("unresolved_table", unresolved_table),
            ("ident_mismatch", ident_mismatch),
            ("uuid_mismatch", uuid_mismatch),
            ("task_fenced", task_fenced),
            ("invalid_result", invalid_result),
            ("table_deleting", table_deleting),
        ],
        @r"
    - - get_missing_catalog
      - - 404
        - catalog_not_found
    - - invalid_catalog_id
      - - 400
        - invalid_catalog_id
    - - duplicate_catalog
      - - 409
        - catalog_already_exists
    - - missing_table
      - - 404
        - table_not_found
    - - unresolved_table
      - - 404
        - table_not_resolved
    - - ident_mismatch
      - - 409
        - table_ident_mismatch
    - - uuid_mismatch
      - - 409
        - table_uuid_mismatch
    - - task_fenced
      - - 409
        - task_fenced
    - - invalid_result
      - - 400
        - invalid_task_result
    - - table_deleting
      - - 409
        - table_deleting
    "
    );

    harness.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn remaining_http_error_codes_and_internal_500_redaction()
-> Result<(), Box<dyn std::error::Error>> {
    let mut harness = MetadataServerHarness::start().await?;
    let catalog_id = CatalogId::new("0195f0c0-0000-7000-8000-000000000010")?;
    harness
        .stack
        .metadata
        .create_catalog(
            catalog_id.clone(),
            CatalogConfig::Rest(RestCatalogConfig {
                uri: harness.stack.server.uri(),
                warehouse: None,
                properties: HashMap::new(),
            }),
        )
        .await?;

    // 400 reserved_catalog_property
    let reserved_prop = harness
        .post_error(
            "/catalogs",
            &CatalogPayload {
                id: "0195f0c0-0000-7000-8000-000000000011".into(),
                config: CatalogConfig::Rest(RestCatalogConfig {
                    uri: harness.stack.server.uri(),
                    warehouse: None,
                    properties: HashMap::from([("uri".into(), "http://evil".into())]),
                }),
            },
        )
        .await?;

    // 422 catalog_probe_failed
    harness
        .stack
        .server
        .require_header("x-auth", "required-token");
    let probe_failed = harness
        .post_error(
            "/catalogs",
            &CatalogPayload {
                id: "0195f0c0-0000-7000-8000-000000000012".into(),
                config: CatalogConfig::Rest(RestCatalogConfig {
                    uri: harness.stack.server.uri(),
                    warehouse: None,
                    properties: HashMap::new(),
                }),
            },
        )
        .await?;
    harness.stack.server.clear_required_header();

    // 400 invalid_checkpoint_interval
    let bad_interval_ident = TableIdent::from_strs(["test", "bad_interval"])?;
    harness.stack.server.put_table(test_table(
        bad_interval_ident,
        Uuid::from_u128(50),
        FormatVersion::V3,
        HashMap::from([(CHECKPOINT_INTERVAL_PROPERTY.into(), "9999".into())]),
    )?);
    let invalid_checkpoint = harness
        .get_error(&format!("/catalogs/{catalog_id}/tables/test/bad_interval"))
        .await?;

    // 400 invalid_request & 422 unsupported_reconciliation wire mappings
    let (invalid_req_status, invalid_req_body) =
        ErrorBody::from_metadata_error(&se_metadata::Error::Iceberg(iceberg::Error::new(
            iceberg::ErrorKind::DataInvalid,
            "invalid table identifier",
        )));
    let invalid_request = (invalid_req_status, invalid_req_body.code);
    let (unsup_status, unsup_body) =
        ErrorBody::from_metadata_error(&se_metadata::Error::UnsupportedReconciliation);
    let unsupported_reconciliation = (unsup_status, unsup_body.code);

    // Drive a table into an active Reconcile claim to test `400 invalid_prepared_commit`,
    // `412 reconciliation_conflict`, and `409 table_halted`.
    let table_uuid = Uuid::from_u128(51);
    let ident = harness.register_table(&catalog_id, table_uuid, 0).await?;
    let base_table = harness.stack.server.table(&ident).ok_or("missing table")?;
    harness
        .append_wal(&catalog_id, table_uuid, &ident, "wal/0", 64)
        .await?;

    let mat = harness
        .claim_now(Uuid::from_u128(1))
        .await?
        .ok_or("missing mat claim")?
        .claim;
    harness
        .client
        .complete_task(
            mat.token,
            TaskCompletion::Materialize(MaterializationResult {
                range: WalRange { start: 0, end: 1 },
                schema_id: 0,
                index_delta: None,
                data_files: vec![DataFileMetadata {
                    path: "memory://51/data/0.parquet".into(),
                    format: DataFileFormat::Parquet,
                    size: 64,
                    num_rows: 1,
                    partition_spec_id: 0,
                    partition: Default::default(),
                    sort_order_id: None,
                    column_sizes: Default::default(),
                    value_counts: Default::default(),
                    null_value_counts: Default::default(),
                    nan_value_counts: Default::default(),
                    lower_bounds: Default::default(),
                    upper_bounds: Default::default(),
                }],
                deletion_vectors: Vec::new(),
            }),
        )
        .await?;

    harness.stack.clock.set(7_000);
    let rec = harness
        .claim_now(Uuid::from_u128(1))
        .await?
        .ok_or("missing rec claim")?
        .claim;
    let ClaimedTask::Reconcile(rec_input) = rec.task else {
        return Err("expected reconcile".into());
    };

    let invalid_prepared = harness
        .post_error(
            "/tasks/complete",
            &CompleteTaskRequest {
                token: rec.token.clone(),
                completion: TaskCompletion::Reconcile(ReconciliationOutcome::Commit(
                    PreparedCommit {
                        updates: Vec::new(),
                        requirements: Vec::new(),
                    },
                )),
            },
        )
        .await?;

    // Advance the external Iceberg snapshot so `complete_reconciliation` sees a base mismatch -> 412.
    let ext_file = DataFileBuilder::default()
        .content(DataContentType::Data)
        .file_path("memory://51/data/ext.parquet".to_owned())
        .file_format(DataFileFormat::Parquet)
        .partition(Struct::empty())
        .partition_spec_id(0)
        .record_count(1)
        .file_size_in_bytes(64)
        .build()?;
    commit_external_replace(
        &harness.stack.catalog,
        &base_table,
        vec![ext_file],
        Vec::new(),
        harness.stack.rng.clone(),
    )
    .await?;

    let valid_snapshot = Snapshot::builder()
        .with_snapshot_id(77)
        .with_sequence_number(1)
        .with_timestamp_ms(7_000)
        .with_manifest_list("memory://51/metadata/list.avro")
        .with_row_range(0, 1)
        .with_summary(Summary {
            operation: Operation::Append,
            additional_properties: HashMap::from([
                (
                    RECONCILIATION_ID_PROPERTY.into(),
                    rec_input.plan.id.to_string(),
                ),
                (
                    REVISION_PROPERTY.into(),
                    rec_input.plan.target_revision.to_string(),
                ),
            ]),
        })
        .with_schema_id(0)
        .build();
    let valid_commit = PreparedCommit {
        updates: vec![
            TableUpdate::AddSnapshot {
                snapshot: valid_snapshot,
            },
            TableUpdate::SetSnapshotRef {
                ref_name: MAIN_BRANCH.into(),
                reference: SnapshotReference::new(77, SnapshotRetention::branch(None, None, None)),
            },
        ],
        requirements: vec![
            TableRequirement::UuidMatch { uuid: table_uuid },
            TableRequirement::RefSnapshotIdMatch {
                r#ref: MAIN_BRANCH.into(),
                snapshot_id: None,
            },
            TableRequirement::CurrentSchemaIdMatch {
                current_schema_id: 0,
            },
        ],
    };
    let reconciliation_conflict = harness
        .post_error(
            "/tasks/complete",
            &CompleteTaskRequest {
                token: rec.token.clone(),
                completion: TaskCompletion::Reconcile(ReconciliationOutcome::Commit(valid_commit)),
            },
        )
        .await?;

    // Halt the table via non-transient failure -> WAL append returns `409 table_halted`.
    harness
        .client
        .fail_task(rec.token, TaskFailureCode::SchemaNotFound)
        .await?;
    let table_halted = harness
        .post_error(
            &format!("/catalogs/{catalog_id}/by-uuid/{table_uuid}/wal"),
            &WalAppendRequest {
                table_ident: ident,
                batch: BatchMetadata {
                    schema_id: 0,
                    location: "wal/2".into(),
                    timestamp: DateTime::UNIX_EPOCH,
                    wal_size_bytes: 64,
                },
            },
        )
        .await?;

    // Backend secret store write failure -> 500 InternalError with redacted body message.
    harness.stack.secrets.fail_puts(true);
    let raw_500 = harness
        .raw
        .post(harness.url("/catalogs"))
        .json(&CatalogPayload {
            id: "0195f0c0-0000-7000-8000-000000000099".into(),
            config: CatalogConfig::Rest(RestCatalogConfig {
                uri: harness.stack.server.uri(),
                warehouse: None,
                properties: HashMap::from([("credential".into(), "super-secret-value".into())]),
            }),
        })
        .send()
        .await?;
    harness.stack.secrets.fail_puts(false);
    let status_500 = raw_500.status().as_u16();
    let body_500: ErrorBody = raw_500.json().await?;

    insta::assert_yaml_snapshot!(
        (
            vec![
                ("reserved_prop", reserved_prop),
                ("probe_failed", probe_failed),
                ("invalid_checkpoint", invalid_checkpoint),
                ("invalid_request", invalid_request),
                ("unsupported_reconciliation", unsupported_reconciliation),
                ("invalid_prepared", invalid_prepared),
                ("reconciliation_conflict", reconciliation_conflict),
                ("table_halted", table_halted),
            ],
            status_500,
            body_500,
        ),
        @"
    - - - reserved_prop
        - - 400
          - reserved_catalog_property
      - - probe_failed
        - - 422
          - catalog_probe_failed
      - - invalid_checkpoint
        - - 400
          - invalid_checkpoint_interval
      - - invalid_request
        - - 400
          - invalid_request
      - - unsupported_reconciliation
        - - 422
          - unsupported_reconciliation
      - - invalid_prepared
        - - 400
          - invalid_prepared_commit
      - - reconciliation_conflict
        - - 412
          - reconciliation_conflict
      - - table_halted
        - - 409
          - table_halted
    - 500
    - code: internal_error
      error: internal server error
    "
    );

    harness.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn metadata_client_preserves_catalog_not_found_across_resolve_update_and_reconcile()
-> Result<(), Box<dyn std::error::Error>> {
    let mut harness = MetadataServerHarness::start().await?;
    let catalog_id = CatalogId::new("0195f0c0-0000-7000-8000-000000000001")?;
    let missing_catalog = CatalogId::new("0195f0c0-0000-7000-8000-000000000002")?;
    let ident = TableIdent::from_strs(["test", "orders"])?;
    let table_uuid = Uuid::from_u128(42);

    harness.stack.server.put_table(test_table(
        ident.clone(),
        table_uuid,
        FormatVersion::V3,
        HashMap::new(),
    )?);
    harness
        .stack
        .metadata
        .create_catalog(
            catalog_id.clone(),
            CatalogConfig::Rest(RestCatalogConfig {
                uri: harness.stack.server.uri(),
                warehouse: None,
                properties: HashMap::new(),
            }),
        )
        .await?;

    let resolve_missing_catalog = harness
        .client
        .resolve_table(&missing_catalog, &ident)
        .await
        .unwrap_err();
    let resolve_missing_table = harness
        .client
        .resolve_table(&catalog_id, &TableIdent::from_strs(["test", "absent"])?)
        .await
        .unwrap_err();
    let update_unresolved_table = harness
        .client
        .update_table(
            &catalog_id,
            table_uuid,
            TablePatch {
                table_ident: ident.clone(),
            },
        )
        .await
        .unwrap_err();

    harness.client.resolve_table(&catalog_id, &ident).await?;
    harness
        .stack
        .metadata
        .wal_append(
            &catalog_id,
            table_uuid,
            &ident,
            0,
            "wal/0",
            DateTime::UNIX_EPOCH,
            64,
        )
        .await?;

    harness.stack.clock.set(61_000);
    let mat_claim = harness
        .client
        .claim_task(Uuid::from_u128(1))
        .await?
        .expect("materialize claim")
        .claim;
    harness
        .client
        .complete_task(
            mat_claim.token,
            TaskCompletion::Materialize(MaterializationResult {
                range: WalRange { start: 0, end: 1 },
                schema_id: 0,
                index_delta: None,
                data_files: vec![DataFileMetadata {
                    path: "s3://bucket/data/0.parquet".into(),
                    format: DataFileFormat::Parquet,
                    size: 128,
                    num_rows: 1,
                    partition_spec_id: 0,
                    partition: Default::default(),
                    sort_order_id: None,
                    column_sizes: Default::default(),
                    value_counts: Default::default(),
                    null_value_counts: Default::default(),
                    nan_value_counts: Default::default(),
                    lower_bounds: Default::default(),
                    upper_bounds: Default::default(),
                }],
                deletion_vectors: Vec::new(),
            }),
        )
        .await?;

    harness.stack.clock.set(67_000);
    let rec_claim = harness
        .client
        .claim_task(Uuid::from_u128(1))
        .await?
        .expect("reconcile claim")
        .claim;
    let ClaimedTask::Reconcile(input) = rec_claim.task else {
        // PANIC: Materialization completed at t=61s, so reconciliation is the next eligible task at t=67s.
        panic!("expected reconcile claim");
    };

    harness.stack.metadata.delete_catalog(&catalog_id).await?;

    let snapshot = Snapshot::builder()
        .with_snapshot_id(1)
        .with_sequence_number(1)
        .with_timestamp_ms(67_000)
        .with_manifest_list("s3://bucket/metadata/snap-1.avro")
        .with_summary(Summary {
            operation: Operation::Append,
            additional_properties: HashMap::from([
                (RECONCILIATION_ID_PROPERTY.into(), input.plan.id.to_string()),
                (
                    REVISION_PROPERTY.into(),
                    input.plan.target_revision.to_string(),
                ),
            ]),
        })
        .with_schema_id(0)
        .build();
    let commit = PreparedCommit {
        updates: vec![
            TableUpdate::AddSnapshot { snapshot },
            TableUpdate::SetSnapshotRef {
                ref_name: MAIN_BRANCH.into(),
                reference: SnapshotReference::new(1, SnapshotRetention::branch(None, None, None)),
            },
        ],
        requirements: vec![
            TableRequirement::UuidMatch { uuid: table_uuid },
            TableRequirement::RefSnapshotIdMatch {
                r#ref: MAIN_BRANCH.into(),
                snapshot_id: None,
            },
            TableRequirement::CurrentSchemaIdMatch {
                current_schema_id: 0,
            },
        ],
    };

    let reconcile_deleted_catalog = harness
        .client
        .complete_task(
            rec_claim.token,
            TaskCompletion::Reconcile(ReconciliationOutcome::Commit(commit)),
        )
        .await
        .unwrap_err();

    insta::assert_yaml_snapshot!(
        vec![
            ("resolve_missing_catalog", format!("{resolve_missing_catalog:?}")),
            ("resolve_missing_table", format!("{resolve_missing_table:?}")),
            ("update_unresolved_table", format!("{update_unresolved_table:?}")),
            ("reconcile_deleted_catalog", format!("{reconcile_deleted_catalog:?}")),
        ],
        @r#"
    - - resolve_missing_catalog
      - CatalogNotFound
    - - resolve_missing_table
      - "TableNotFound(TableIdent { namespace: NamespaceIdent([\"test\"]), name: \"absent\" })"
    - - update_unresolved_table
      - NotFound
    - - reconcile_deleted_catalog
      - CatalogNotFound
    "#
    );

    harness.shutdown().await?;
    Ok(())
}
