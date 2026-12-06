use std::{collections::HashMap, sync::Arc, time::Duration};

use chrono::DateTime;
use iceberg::{
    TableIdent, TableRequirement, TableUpdate,
    spec::{
        FormatVersion, MAIN_BRANCH, Operation, Snapshot, SnapshotReference, SnapshotRetention,
        Summary,
    },
};
use object_store::memory::InMemory;
use reqwest::Url;
use se_common::clock::MockSystemClock;
use se_iceberg::testing::{MockRestCatalog, test_table};
use se_metadata::{
    BatchMetadata, CatalogConfig, CatalogId, ClaimedTask, DataFileMetadata, MaterializationResult,
    Metadata, PreparedCommit, RECONCILIATION_ID_PROPERTY, REVISION_PROPERTY, ReconciliationOutcome,
    RestCatalogConfig, TablePatch, TaskCompletion, TaskToken, WalRange,
    http::{CatalogPayload, CompleteTaskRequest, ErrorBody, WalAppendRequest},
};
use se_metadata_client::{HttpMetadataClient, MetadataClient};
use se_secret_store::testing::MockSecretStore;
use slatedb::Db;
use tokio::net::TcpListener;
use uuid::Uuid;

struct ErrorHarness {
    base_url: Url,
    raw: reqwest::Client,
    client: HttpMetadataClient,
    clock: Arc<MockSystemClock>,
    catalog: MockRestCatalog,
    metadata: Metadata,
    shutdown: Option<tokio::sync::oneshot::Sender<()>>,
    server_task: tokio::task::JoinHandle<()>,
}

#[tokio::test]
async fn structured_http_error_codes_disambiguate_404_409_and_400_responses()
-> Result<(), Box<dyn std::error::Error>> {
    let mut harness = ErrorHarness::start().await?;
    let catalog_id = CatalogId::new("0195f0c0-0000-7000-8000-000000000001")?;
    let missing_catalog = CatalogId::new("0195f0c0-0000-7000-8000-000000000002")?;

    let get_missing_catalog = harness
        .get_error(&format!("/catalogs/{missing_catalog}"))
        .await?;
    let invalid_catalog_id = harness.get_error("/catalogs/not-a-uuid").await?;

    let config = CatalogConfig::Rest(RestCatalogConfig {
        uri: harness.catalog.uri(),
        warehouse: None,
        properties: HashMap::new(),
    });
    harness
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
    harness.catalog.put_table(test_table(
        ident.clone(),
        table_uuid,
        FormatVersion::V3,
        HashMap::new(),
    )?);
    harness.catalog.put_table(test_table(
        other_ident.clone(),
        other_uuid,
        FormatVersion::V3,
        HashMap::new(),
    )?);
    harness.metadata.resolve_table(&catalog_id, &ident).await?;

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
async fn metadata_client_preserves_catalog_not_found_across_resolve_update_and_reconcile()
-> Result<(), Box<dyn std::error::Error>> {
    let mut harness = ErrorHarness::start().await?;
    let catalog_id = CatalogId::new("0195f0c0-0000-7000-8000-000000000001")?;
    let missing_catalog = CatalogId::new("0195f0c0-0000-7000-8000-000000000002")?;
    let ident = TableIdent::from_strs(["test", "orders"])?;
    let table_uuid = Uuid::from_u128(42);

    harness.catalog.put_table(test_table(
        ident.clone(),
        table_uuid,
        FormatVersion::V3,
        HashMap::new(),
    )?);
    harness
        .metadata
        .create_catalog(
            catalog_id.clone(),
            CatalogConfig::Rest(RestCatalogConfig {
                uri: harness.catalog.uri(),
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

    harness.clock.set(61_000);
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
                    format: iceberg::spec::DataFileFormat::Parquet,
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

    harness.clock.set(67_000);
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

    harness.metadata.delete_catalog(&catalog_id).await?;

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

impl ErrorHarness {
    async fn start() -> Result<Self, Box<dyn std::error::Error>> {
        let store = Arc::new(InMemory::new());
        let db = Db::builder("metadata", store)
            .with_settings(slatedb::config::Settings {
                flush_interval: Some(Duration::from_millis(1)),
                ..Default::default()
            })
            .build()
            .await?;
        let secrets = Arc::new(MockSecretStore::new());
        let clock = Arc::new(MockSystemClock::with_time(1_000));
        let catalog = MockRestCatalog::start().await?;
        let metadata = Metadata::from_db(db, secrets, clock.clone()).await?;
        let router = se_metadata_server::router(metadata.clone(), clock.clone());

        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        let server_task = tokio::spawn(async move {
            let _ = axum::serve(listener, router)
                .with_graceful_shutdown(async move {
                    let _ = rx.await;
                })
                .await;
        });

        let base_url = Url::parse(&format!("http://{addr}"))?;
        Ok(Self {
            client: HttpMetadataClient::new(base_url.clone()),
            base_url,
            raw: reqwest::Client::new(),
            clock,
            catalog,
            metadata,
            shutdown: Some(tx),
            server_task,
        })
    }

    async fn get_error(
        &self,
        path: &str,
    ) -> Result<(u16, se_metadata::http::ErrorCode), Box<dyn std::error::Error>> {
        let response = self.raw.get(self.url(path)).send().await?;
        let status = response.status().as_u16();
        let body: ErrorBody = response.json().await?;
        Ok((status, body.code))
    }

    async fn post_error<B: serde::Serialize>(
        &self,
        path: &str,
        body: &B,
    ) -> Result<(u16, se_metadata::http::ErrorCode), Box<dyn std::error::Error>> {
        let response = self.raw.post(self.url(path)).json(body).send().await?;
        let status = response.status().as_u16();
        let parsed: ErrorBody = response.json().await?;
        Ok((status, parsed.code))
    }

    async fn patch_error<B: serde::Serialize>(
        &self,
        path: &str,
        body: &B,
    ) -> Result<(u16, se_metadata::http::ErrorCode), Box<dyn std::error::Error>> {
        let response = self.raw.patch(self.url(path)).json(body).send().await?;
        let status = response.status().as_u16();
        let parsed: ErrorBody = response.json().await?;
        Ok((status, parsed.code))
    }

    fn url(&self, path: &str) -> String {
        format!("{}{path}", self.base_url.as_str().trim_end_matches('/'))
    }

    async fn shutdown(&mut self) -> Result<(), Box<dyn std::error::Error>> {
        if let Some(tx) = self.shutdown.take() {
            let _ = tx.send(());
        }
        let _ = (&mut self.server_task).await;
        self.metadata.close().await?;
        Ok(())
    }
}
