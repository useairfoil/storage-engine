use std::{collections::HashMap, sync::Arc, time::Duration};

use chrono::DateTime;
use iceberg::{TableIdent, spec::FormatVersion};
use reqwest::Url;
use se_iceberg::testing::test_table;
use se_metadata_client::{Error, HttpMetadataClient, MetadataClient, testing::TestMetadataStack};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

#[tokio::test]
async fn heartbeat_throttles_renews_lease_and_propagates_fencing()
-> Result<(), Box<dyn std::error::Error>> {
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

    let table_uuid = Uuid::from_u128(102);
    let ident = TableIdent::from_strs(["test", "hb_http"])?;
    stack.server.put_table(test_table(
        ident.clone(),
        table_uuid,
        FormatVersion::V3,
        HashMap::new(),
    )?);
    stack
        .metadata
        .resolve_table(&stack.catalog_id, &ident)
        .await?;
    stack
        .metadata
        .wal_append(
            &stack.catalog_id,
            table_uuid,
            &ident,
            0,
            "wal/0",
            DateTime::UNIX_EPOCH,
            64,
        )
        .await?;

    stack.advance(Duration::from_secs(61)).await;

    let claim = http
        .claim_task(Uuid::from_u128(2))
        .await?
        .ok_or("missing http claim")?;
    let hb = http.heartbeat_task(
        claim.claim.token.clone(),
        claim.timeout,
        stack.system_clock(),
    );

    let initial_expiry = active_lease_ms(&stack, table_uuid).await?;

    let ct = CancellationToken::new();

    // At +0s and +15s (exact `timeout / 2`), beats are throttled locally without renewing leases.
    hb.beat(&ct).await?;
    stack.advance(Duration::from_secs(15)).await;
    hb.beat(&ct).await?;
    let throttled_unchanged = active_lease_ms(&stack, table_uuid).await? == initial_expiry;

    // At +15.001s (`> timeout / 2`), concurrent beats extend the lease by 30s.
    stack.advance(Duration::from_millis(1)).await;
    let (r1, r2) = tokio::join!(hb.beat(&ct), hb.beat(&ct));
    r1?;
    r2?;
    let renewed_delta = active_lease_ms(&stack, table_uuid).await? - initial_expiry;

    // Expire the lease (+31s), supersede with a new worker, and verify heartbeat reports `TaskFenced`.
    stack.advance(Duration::from_secs(31)).await;
    let _ = http
        .claim_task(Uuid::from_u128(4))
        .await?
        .ok_or("missing superseding claim")?;

    let fenced = matches!(hb.beat(&ct).await, Err(Error::TaskFenced));
    let retry_still_fenced = matches!(hb.beat(&ct).await, Err(Error::TaskFenced));

    insta::assert_yaml_snapshot!(
        (throttled_unchanged, renewed_delta, fenced, retry_still_fenced),
        @"
    - true
    - 15001
    - true
    - true
    "
    );

    let _ = tx.send(());
    let _ = server_task.await;
    stack.close().await?;
    Ok(())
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
