use std::{collections::HashMap, sync::Arc, time::Duration};

use chrono::DateTime;
use iceberg::{TableIdent, spec::FormatVersion};
use reqwest::Url;
use se_iceberg::testing::test_table;
use se_metadata_client::{
    CatalogId, ClaimedTask, DataFileMetadata, Error, HttpMetadataClient, MaterializationResult,
    MetadataClient, PreparedCommit, ReconciliationOutcome, TablePatch, TaskCompletion,
    TaskFailureCode, WalClient, WalRange, testing::TestMetadataStack,
};
use se_wal::{BatchCommit, BatchMetadata, BatchRead};
use tokio::net::TcpListener;
use uuid::Uuid;

struct DualClientHarness {
    stack: TestMetadataStack,
    http: Arc<HttpMetadataClient>,
    shutdown: Option<tokio::sync::oneshot::Sender<()>>,
    server_task: tokio::task::JoinHandle<()>,
}

#[tokio::test]
async fn heartbeat_throttles_half_timeout_renews_lease_and_propagates_fencing()
-> Result<(), Box<dyn std::error::Error>> {
    let mut harness = DualClientHarness::start().await?;
    let t_in_proc = Uuid::from_u128(101);
    let t_http = Uuid::from_u128(102);
    let ident_in_proc = TableIdent::from_strs(["test", "hb_in_proc"])?;
    let ident_http = TableIdent::from_strs(["test", "hb_http"])?;

    for (uuid, ident) in [(t_in_proc, &ident_in_proc), (t_http, &ident_http)] {
        harness.stack.server.put_table(test_table(
            ident.clone(),
            uuid,
            FormatVersion::V3,
            HashMap::new(),
        )?);
        harness
            .stack
            .metadata
            .resolve_table(&harness.stack.catalog_id, ident)
            .await?;
        harness
            .stack
            .metadata
            .wal_append(
                &harness.stack.catalog_id,
                uuid,
                ident,
                0,
                "wal/0",
                DateTime::UNIX_EPOCH,
                64,
            )
            .await?;
    }

    // Advance past default 60s checkpoint interval so both materialization tasks are ready.
    harness.stack.advance(Duration::from_secs(61)).await;

    let claim_a = harness
        .stack
        .client
        .claim_task(Uuid::from_u128(1))
        .await?
        .ok_or("missing in-proc claim")?;
    let claim_b = harness
        .http
        .claim_task(Uuid::from_u128(2))
        .await?
        .ok_or("missing http claim")?;

    let hb_a = harness.stack.client.heartbeat_task(
        claim_a.claim.token.clone(),
        claim_a.timeout,
        harness.stack.system_clock(),
    );
    let hb_b = harness.http.heartbeat_task(
        claim_b.claim.token.clone(),
        claim_b.timeout,
        harness.stack.system_clock(),
    );

    let initial_expiry_a = active_lease_ms(&harness.stack, t_in_proc).await?;
    let initial_expiry_b = active_lease_ms(&harness.stack, t_http).await?;

    // At +0s and +15s (exact `timeout / 2`), beats are throttled locally without renewing leases.
    hb_a.beat().await?;
    hb_b.beat().await?;
    harness.stack.advance(Duration::from_secs(15)).await;
    hb_a.beat().await?;
    hb_b.beat().await?;
    let throttled_unchanged_a =
        active_lease_ms(&harness.stack, t_in_proc).await? == initial_expiry_a;
    let throttled_unchanged_b = active_lease_ms(&harness.stack, t_http).await? == initial_expiry_b;

    // At +15.001s (`> timeout / 2`), concurrent beats coalesce and extend the lease by 30s.
    harness.stack.advance(Duration::from_millis(1)).await;
    let (ra1, ra2) = tokio::join!(hb_a.beat(), hb_a.beat());
    ra1?;
    ra2?;
    let (rb1, rb2) = tokio::join!(hb_b.beat(), hb_b.beat());
    rb1?;
    rb2?;
    let renewed_delta_a = active_lease_ms(&harness.stack, t_in_proc).await? - initial_expiry_a;
    let renewed_delta_b = active_lease_ms(&harness.stack, t_http).await? - initial_expiry_b;

    // Expire both leases (+31s), supersede with new workers, and verify heartbeats report `TaskFenced`.
    harness.stack.advance(Duration::from_secs(31)).await;
    let _ = harness
        .stack
        .client
        .claim_task(Uuid::from_u128(3))
        .await?
        .ok_or("missing superseding claim A")?;
    let _ = harness
        .http
        .claim_task(Uuid::from_u128(4))
        .await?
        .ok_or("missing superseding claim B")?;

    let fenced_a = matches!(hb_a.beat().await, Err(Error::TaskFenced));
    let fenced_b = matches!(hb_b.beat().await, Err(Error::TaskFenced));
    // A failed beat must NOT advance `last_beat`, so an immediate second call still reaches metadata.
    let retry_still_fenced_a = matches!(hb_a.beat().await, Err(Error::TaskFenced));
    let retry_still_fenced_b = matches!(hb_b.beat().await, Err(Error::TaskFenced));

    insta::assert_yaml_snapshot!(
        (
            throttled_unchanged_a,
            throttled_unchanged_b,
            renewed_delta_a,
            renewed_delta_b,
            fenced_a,
            fenced_b,
            retry_still_fenced_a,
            retry_still_fenced_b,
        ),
        @"
    - true
    - true
    - 15001
    - 15001
    - true
    - true
    - true
    - true
    "
    );

    harness.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn in_process_and_http_clients_match_across_crud_wal_and_error_mappings()
-> Result<(), Box<dyn std::error::Error>> {
    let mut in_proc_harness = DualClientHarness::start().await?;
    let mut http_harness = DualClientHarness::start().await?;

    let in_proc_client: Arc<dyn MetadataClient> = in_proc_harness.stack.client.clone();
    let http_client: Arc<dyn MetadataClient> = http_harness.http.clone();

    let in_proc_summary = exercise_client_contract(&in_proc_harness.stack, in_proc_client).await?;
    let http_summary = exercise_client_contract(&http_harness.stack, http_client).await?;

    assert_eq!(
        in_proc_summary, http_summary,
        "InProcessMetadataClient and HttpMetadataClient diverged"
    );

    // Also verify `HttpMetadataClient` rejects non-hierarchical base URLs cleanly.
    let bad_http = HttpMetadataClient::new(Url::parse("data:text/plain,not-a-base")?);
    let cid = CatalogId::from(Uuid::from_u128(1));
    let ident = TableIdent::from_strs(["ns", "tbl"])?;
    let bad_url_outcomes = vec![
        (
            "get_catalog",
            matches!(bad_http.get_catalog(&cid).await, Err(Error::InvalidBaseUrl)),
        ),
        (
            "resolve_table",
            matches!(
                bad_http.resolve_table(&cid, &ident).await,
                Err(Error::InvalidBaseUrl)
            ),
        ),
        (
            "update_table",
            matches!(
                bad_http
                    .update_table(
                        &cid,
                        Uuid::from_u128(1),
                        TablePatch {
                            table_ident: ident.clone(),
                        }
                    )
                    .await,
                Err(Error::InvalidBaseUrl)
            ),
        ),
        (
            "claim_task",
            matches!(
                bad_http.claim_task(Uuid::from_u128(1)).await,
                Err(Error::InvalidBaseUrl)
            ),
        ),
        (
            "wal_append",
            matches!(
                bad_http
                    .wal_append(
                        &cid,
                        Uuid::from_u128(1),
                        &ident,
                        BatchMetadata {
                            schema_id: 0,
                            location: "wal/0".into(),
                            timestamp: DateTime::UNIX_EPOCH,
                            wal_size_bytes: 10,
                        }
                    )
                    .await,
                Err(se_wal::Error::Commit(_))
            ),
        ),
        (
            "wal_read_after",
            matches!(
                bad_http
                    .wal_read_after(&cid, Uuid::from_u128(1), None, 10)
                    .await,
                Err(se_wal::Error::Commit(_))
            ),
        ),
    ];

    insta::assert_yaml_snapshot!(
        (&in_proc_summary, bad_url_outcomes),
        @r#"
    - - - get_existing_catalog
        - Some
      - - get_missing_catalog
        - None
      - - resolve_ok
        - 00000000-0000-0000-0000-000000000201
      - - resolve_missing_catalog
        - CatalogNotFound
      - - resolve_missing_table
        - "TableNotFound(TableIdent { namespace: NamespaceIdent([\"analytics\"]), name: \"missing\" })"
      - - update_ok
        - Ok
      - - update_unresolved
        - NotFound
      - - update_uuid_mismatch
        - TableUuidMismatch
      - - wal_page_1_seqs
        - "[0, 1]"
      - - wal_page_2_seqs
        - "[2]"
      - - wal_fenced_ident_mismatch
        - Fenced
      - - wal_fenced_missing_catalog
        - Fenced
      - - wal_fenced_unresolved
        - Fenced
      - - complete_invalid_result
        - "Server(400, InvalidTaskResult)"
      - - complete_invalid_prepared_commit
        - "Server(400, InvalidPreparedCommit)"
      - - resolve_halted_table
        - "TableUnavailable(TableIdent { namespace: NamespaceIdent([\"analytics\"]), name: \"renamed_events\" })"
      - - wal_fenced_halted
        - Fenced
      - - resolve_deleting_table
        - "TableUnavailable(TableIdent { namespace: NamespaceIdent([\"analytics\"]), name: \"renamed_events\" })"
      - - wal_fenced_deleting
        - Fenced
      - - fail_on_deleting_idempotent
        - Ok
      - - fail_fenced_token
        - TaskFenced
      - - secret_store_500_redacted
        - "Server(500, InternalError, internal server error)"
    - - - get_catalog
        - true
      - - resolve_table
        - true
      - - update_table
        - true
      - - claim_task
        - true
      - - wal_append
        - true
      - - wal_read_after
        - true
    "#
    );

    in_proc_harness.shutdown().await?;
    http_harness.shutdown().await?;
    Ok(())
}

impl DualClientHarness {
    async fn start() -> Result<Self, Box<dyn std::error::Error>> {
        let stack = TestMetadataStack::start().await?;
        let router = se_metadata_server::router(stack.metadata.clone(), stack.system_clock());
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
        let http = Arc::new(HttpMetadataClient::new(Url::parse(&format!(
            "http://{addr}"
        ))?));

        Ok(Self {
            stack,
            http,
            shutdown: Some(tx),
            server_task,
        })
    }

    async fn shutdown(&mut self) -> Result<(), Box<dyn std::error::Error>> {
        if let Some(tx) = self.shutdown.take() {
            let _ = tx.send(());
        }
        let _ = (&mut self.server_task).await;
        self.stack.close().await?;
        Ok(())
    }
}

async fn active_lease_ms(
    stack: &TestMetadataStack,
    table_uuid: Uuid,
) -> Result<i64, Box<dyn std::error::Error>> {
    let status = stack
        .metadata
        .table_status(&stack.catalog_id, table_uuid)
        .await?;
    Ok(status
        .ingestion
        .materialization
        .lease_expires_at
        .ok_or("expected active materialization lease")?
        .timestamp_millis())
}

async fn exercise_client_contract(
    stack: &TestMetadataStack,
    client: Arc<dyn MetadataClient>,
) -> Result<Vec<(&'static str, String)>, Box<dyn std::error::Error>> {
    let mut out = Vec::new();
    let catalog_id = stack.catalog_id.clone();
    let missing_catalog = CatalogId::new("0195f0c0-0000-7000-8000-000000000999")?;

    let existing_cfg = client.get_catalog(&catalog_id).await?;
    out.push((
        "get_existing_catalog",
        if existing_cfg.is_some() {
            "Some".into()
        } else {
            "None".into()
        },
    ));
    let missing_cfg = client.get_catalog(&missing_catalog).await?;
    out.push((
        "get_missing_catalog",
        if missing_cfg.is_some() {
            "Some".into()
        } else {
            "None".into()
        },
    ));

    let table_uuid = Uuid::from_u128(0x201);
    let other_uuid = Uuid::from_u128(0x202);
    let ident = TableIdent::from_strs(["analytics", "events"])?;
    let renamed = TableIdent::from_strs(["analytics", "renamed_events"])?;
    let other_ident = TableIdent::from_strs(["analytics", "other"])?;

    stack.server.put_table(test_table(
        ident.clone(),
        table_uuid,
        FormatVersion::V3,
        HashMap::from([("airfoil.checkpoint.interval-sec".into(), "0".into())]),
    )?);
    stack.server.put_table(test_table(
        other_ident.clone(),
        other_uuid,
        FormatVersion::V3,
        HashMap::new(),
    )?);

    let resolved = client.resolve_table(&catalog_id, &ident).await?;
    out.push(("resolve_ok", resolved.uuid().to_string()));
    out.push((
        "resolve_missing_catalog",
        classify_client_err(
            client
                .resolve_table(&missing_catalog, &ident)
                .await
                .unwrap_err(),
        ),
    ));
    out.push((
        "resolve_missing_table",
        classify_client_err(
            client
                .resolve_table(
                    &catalog_id,
                    &TableIdent::from_strs(["analytics", "missing"])?,
                )
                .await
                .unwrap_err(),
        ),
    ));

    // Rename table in mock catalog and update binding via MetadataClient::update_table.
    stack.server.put_table(test_table(
        renamed.clone(),
        table_uuid,
        FormatVersion::V3,
        HashMap::from([("airfoil.checkpoint.interval-sec".into(), "0".into())]),
    )?);
    client
        .update_table(
            &catalog_id,
            table_uuid,
            TablePatch {
                table_ident: renamed.clone(),
            },
        )
        .await?;
    out.push(("update_ok", "Ok".into()));

    let unresolved_uuid = Uuid::from_u128(0x999);
    let unresolved_ident = TableIdent::from_strs(["analytics", "never_resolved"])?;
    stack.server.put_table(test_table(
        unresolved_ident.clone(),
        unresolved_uuid,
        FormatVersion::V3,
        HashMap::new(),
    )?);
    out.push((
        "update_unresolved",
        classify_client_err(
            client
                .update_table(
                    &catalog_id,
                    unresolved_uuid,
                    TablePatch {
                        table_ident: unresolved_ident,
                    },
                )
                .await
                .unwrap_err(),
        ),
    ));
    out.push((
        "update_uuid_mismatch",
        classify_client_err(
            client
                .update_table(
                    &catalog_id,
                    table_uuid,
                    TablePatch {
                        table_ident: other_ident.clone(),
                    },
                )
                .await
                .unwrap_err(),
        ),
    ));

    // WAL append + paginated read via `WalClient`.
    let wal = WalClient::new(
        client.clone(),
        catalog_id.clone(),
        table_uuid,
        renamed.clone(),
    );
    for idx in 0..3 {
        wal.commit(BatchMetadata {
            schema_id: 0,
            location: format!("wal/{idx}"),
            timestamp: DateTime::UNIX_EPOCH,
            wal_size_bytes: 32,
        })
        .await?;
    }
    let page1: Vec<u64> = wal
        .read_after(None, 2)
        .await?
        .into_iter()
        .map(|d| d.sequence)
        .collect();
    let page2: Vec<u64> = wal
        .read_after(Some(1), 10)
        .await?
        .into_iter()
        .map(|d| d.sequence)
        .collect();
    out.push(("wal_page_1_seqs", format!("{page1:?}")));
    out.push(("wal_page_2_seqs", format!("{page2:?}")));

    // WAL fencing errors across mismatched ident, missing catalog, and unresolved table.
    let mismatched_wal =
        WalClient::new(client.clone(), catalog_id.clone(), table_uuid, other_ident);
    let missing_cat_wal =
        WalClient::new(client.clone(), missing_catalog, table_uuid, renamed.clone());
    let unresolved_wal = WalClient::new(
        client.clone(),
        catalog_id.clone(),
        Uuid::from_u128(0x888),
        renamed.clone(),
    );
    let sample_batch = BatchMetadata {
        schema_id: 0,
        location: "wal/x".into(),
        timestamp: DateTime::UNIX_EPOCH,
        wal_size_bytes: 16,
    };
    out.push((
        "wal_fenced_ident_mismatch",
        classify_wal_err(
            mismatched_wal
                .commit(sample_batch.clone())
                .await
                .unwrap_err(),
        ),
    ));
    out.push((
        "wal_fenced_missing_catalog",
        classify_wal_err(
            missing_cat_wal
                .commit(sample_batch.clone())
                .await
                .unwrap_err(),
        ),
    ));
    out.push((
        "wal_fenced_unresolved",
        classify_wal_err(
            unresolved_wal
                .commit(sample_batch.clone())
                .await
                .unwrap_err(),
        ),
    ));
    assert!(unresolved_wal.read_after(None, 1).await?.is_empty());

    // Claim materialization task, test invalid completions, then complete it to unlock Reconcile.
    let claimed = client
        .claim_task(Uuid::from_u128(10))
        .await?
        .ok_or("expected materialization claim")?
        .claim;
    let ClaimedTask::Materialize {
        range, schema_id, ..
    } = claimed.task
    else {
        return Err("expected Materialize task".into());
    };
    out.push((
        "complete_invalid_result",
        classify_client_err(
            client
                .complete_task(
                    claimed.token.clone(),
                    TaskCompletion::Materialize(MaterializationResult {
                        range: WalRange {
                            start: range.end,
                            end: range.end,
                        },
                        schema_id,
                        index_delta: None,
                        data_files: Vec::new(),
                        deletion_vectors: Vec::new(),
                    }),
                )
                .await
                .unwrap_err(),
        ),
    ));

    client
        .complete_task(
            claimed.token,
            TaskCompletion::Materialize(MaterializationResult {
                range,
                schema_id,
                index_delta: None,
                data_files: vec![DataFileMetadata {
                    path: "memory://renamed_events/data/0.parquet".into(),
                    format: iceberg::spec::DataFileFormat::Parquet,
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

    stack.advance(Duration::from_secs(6)).await;
    let rec_claim = client
        .claim_task(Uuid::from_u128(10))
        .await?
        .ok_or("expected reconcile claim")?
        .claim;
    out.push((
        "complete_invalid_prepared_commit",
        classify_client_err(
            client
                .complete_task(
                    rec_claim.token.clone(),
                    TaskCompletion::Reconcile(ReconciliationOutcome::Commit(PreparedCommit {
                        updates: Vec::new(),
                        requirements: Vec::new(),
                    })),
                )
                .await
                .unwrap_err(),
        ),
    ));

    // Stale attempt token on an active table must return `TaskFenced`.
    let mut stale_rec_token = rec_claim.token.clone();
    stale_rec_token.attempt_id = Uuid::from_u128(0xdead);
    let fail_fenced = classify_client_err(
        client
            .fail_task(stale_rec_token, TaskFailureCode::StorageError)
            .await
            .unwrap_err(),
    );

    // Halt table via non-transient `SchemaNotFound`; verify `TableUnavailable` + WAL `Fenced`.
    client
        .fail_task(rec_claim.token.clone(), TaskFailureCode::SchemaNotFound)
        .await?;
    out.push((
        "resolve_halted_table",
        classify_client_err(
            client
                .resolve_table(&catalog_id, &renamed)
                .await
                .unwrap_err(),
        ),
    ));
    out.push((
        "wal_fenced_halted",
        classify_wal_err(wal.commit(sample_batch.clone()).await.unwrap_err()),
    ));

    // Delete table; verify `TableUnavailable` + WAL `Fenced`, and idempotent `fail_task` on deleting table.
    stack.metadata.delete_table(&catalog_id, table_uuid).await?;
    out.push((
        "resolve_deleting_table",
        classify_client_err(
            client
                .resolve_table(&catalog_id, &renamed)
                .await
                .unwrap_err(),
        ),
    ));
    out.push((
        "wal_fenced_deleting",
        classify_wal_err(wal.commit(sample_batch).await.unwrap_err()),
    ));
    client
        .fail_task(rec_claim.token, TaskFailureCode::StorageError)
        .await?;
    out.push(("fail_on_deleting_idempotent", "Ok".into()));
    out.push(("fail_fenced_token", fail_fenced));

    // Force a backend SecretStore error during `get_catalog` to verify 500 redaction parity.
    let secret_cat = CatalogId::new("0195f0c0-0000-7000-8000-000000000500")?;
    stack
        .metadata
        .create_catalog(
            secret_cat.clone(),
            se_metadata_client::CatalogConfig::Rest(se_metadata_client::RestCatalogConfig {
                uri: stack.server.uri(),
                warehouse: None,
                properties: HashMap::from([("credential".into(), "top-secret-cred".into())]),
            }),
        )
        .await?;
    stack.advance(Duration::from_secs(61)).await;
    stack.secrets.fail_gets(true);
    let secret_err = client.get_catalog(&secret_cat).await.unwrap_err();
    stack.secrets.fail_gets(false);
    out.push((
        "secret_store_500_redacted",
        match secret_err {
            Error::Server {
                status,
                code,
                message,
            } => format!("Server({}, {code:?}, {message})", status.as_u16()),
            other => format!("{other:?}"),
        },
    ));

    Ok(out)
}

fn classify_client_err(error: Error) -> String {
    match error {
        Error::Server { status, code, .. } => format!("Server({}, {code:?})", status.as_u16()),
        other => format!("{other:?}"),
    }
}

fn classify_wal_err(error: se_wal::Error) -> String {
    match error {
        se_wal::Error::Fenced => "Fenced".into(),
        se_wal::Error::Commit(_) => "Commit".into(),
        other => format!("{other:?}"),
    }
}
