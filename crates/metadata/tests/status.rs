mod common;

use chrono::DateTime;
use common::TestEnvironment;
use se_metadata::{CatalogId, TaskFailureCode};
use uuid::Uuid;

#[tokio::test]
async fn table_status_tracks_materialization_reconciliation_and_wal_gc()
-> Result<(), Box<dyn std::error::Error>> {
    let env = TestEnvironment::new().await?;
    let catalog = CatalogId::from(Uuid::from_u128(1));
    let table = Uuid::from_u128(42);

    let ident = env.resolve(&catalog, table).await?;

    insta::assert_yaml_snapshot!(env.metadata.table_status(&catalog, table).await?, @r#"
    table_uuid: 00000000-0000-0000-0000-00000000002a
    table_ident:
      namespace:
        - test
      name: 00000000-0000-0000-0000-00000000002a
    checkpoint_interval_sec: 15
    observed_at: "1970-01-01T00:00:01Z"
    lifecycle: active
    health: healthy
    ingestion:
      wal:
        accepted_next_sequence: 0
        materialized_next_sequence: 0
        pending_batches: 0
        pending_bytes: 0
        oldest_pending_at: ~
      iceberg:
        desired_revision: 0
        reconciled_revision: 0
        reconciled_snapshot_id: ~
      materialization:
        state: idle
        eligible_at: ~
        lease_expires_at: ~
        failure: ~
      reconciliation:
        state: idle
        eligible_at: ~
        lease_expires_at: ~
        failure: ~
    maintenance:
      wal_gc:
        state: idle
        eligible_at: ~
        lease_expires_at: ~
        failure: ~
        pending_batches: 0
        pending_bytes: 0
        oldest_pending_at: ~
      deletion:
        state: idle
        eligible_at: ~
        lease_expires_at: ~
        failure: ~
    "#);

    // Appending batches moves materialization into scheduled with summed bytes and oldest timestamp.
    let first_ts = DateTime::from_timestamp(1, 0).unwrap();
    let second_ts = DateTime::from_timestamp(2, 0).unwrap();
    env.metadata
        .wal_append(&catalog, table, &ident, 1, "wal/0", first_ts, 100)
        .await?;
    env.metadata
        .wal_append(&catalog, table, &ident, 1, "wal/1", second_ts, 250)
        .await?;

    env.clock.set(5_000);
    insta::assert_yaml_snapshot!(env.metadata.table_status(&catalog, table).await?, @r#"
    table_uuid: 00000000-0000-0000-0000-00000000002a
    table_ident:
      namespace:
        - test
      name: 00000000-0000-0000-0000-00000000002a
    checkpoint_interval_sec: 15
    observed_at: "1970-01-01T00:00:05Z"
    lifecycle: active
    health: healthy
    ingestion:
      wal:
        accepted_next_sequence: 2
        materialized_next_sequence: 0
        pending_batches: 2
        pending_bytes: 350
        oldest_pending_at: "1970-01-01T00:00:01Z"
      iceberg:
        desired_revision: 0
        reconciled_revision: 0
        reconciled_snapshot_id: ~
      materialization:
        state: scheduled
        eligible_at: "1970-01-01T00:00:16Z"
        lease_expires_at: ~
        failure: ~
      reconciliation:
        state: idle
        eligible_at: ~
        lease_expires_at: ~
        failure: ~
    maintenance:
      wal_gc:
        state: idle
        eligible_at: ~
        lease_expires_at: ~
        failure: ~
        pending_batches: 0
        pending_bytes: 0
        oldest_pending_at: ~
      deletion:
        state: idle
        eligible_at: ~
        lease_expires_at: ~
        failure: ~
    "#);

    // At eligibility time materialization transitions to queued, then running when claimed.
    env.clock.set(16_000);
    insta::assert_yaml_snapshot!(env.metadata.table_status(&catalog, table).await?.ingestion.materialization, @r#"
    state: queued
    eligible_at: "1970-01-01T00:00:16Z"
    lease_expires_at: ~
    failure: ~
    "#);

    let mat = env
        .metadata
        .claim_task(Uuid::from_u128(1))
        .await?
        .ok_or("missing materialization")?;
    insta::assert_yaml_snapshot!(env.metadata.table_status(&catalog, table).await?.ingestion.materialization, @r#"
    state: running
    eligible_at: ~
    lease_expires_at: "1970-01-01T00:00:46Z"
    failure: ~
    "#);

    // Completing materialization catches up WAL and schedules reconciliation and WAL GC.
    common::complete_empty_materialization(&env.metadata, &mat).await?;

    insta::assert_yaml_snapshot!(env.metadata.table_status(&catalog, table).await?, @r#"
    table_uuid: 00000000-0000-0000-0000-00000000002a
    table_ident:
      namespace:
        - test
      name: 00000000-0000-0000-0000-00000000002a
    checkpoint_interval_sec: 15
    observed_at: "1970-01-01T00:00:16Z"
    lifecycle: active
    health: healthy
    ingestion:
      wal:
        accepted_next_sequence: 2
        materialized_next_sequence: 2
        pending_batches: 0
        pending_bytes: 0
        oldest_pending_at: ~
      iceberg:
        desired_revision: 1
        reconciled_revision: 0
        reconciled_snapshot_id: ~
      materialization:
        state: idle
        eligible_at: ~
        lease_expires_at: ~
        failure: ~
      reconciliation:
        state: scheduled
        eligible_at: "1970-01-01T00:00:21Z"
        lease_expires_at: ~
        failure: ~
    maintenance:
      wal_gc:
        state: scheduled
        eligible_at: "1970-01-01T00:01:16Z"
        lease_expires_at: ~
        failure: ~
        pending_batches: 2
        pending_bytes: 350
        oldest_pending_at: "1970-01-01T00:00:16Z"
      deletion:
        state: idle
        eligible_at: ~
        lease_expires_at: ~
        failure: ~
    "#);

    env.metadata.close().await?;

    Ok(())
}

#[tokio::test]
async fn table_status_tracks_transient_failures_escalation_and_recovery()
-> Result<(), Box<dyn std::error::Error>> {
    let env = TestEnvironment::new().await?;
    let catalog = CatalogId::from(Uuid::from_u128(1));
    let table = Uuid::from_u128(42);
    let worker = Uuid::from_u128(1);

    let ident = env.resolve(&catalog, table).await?;
    env.metadata
        .wal_append(
            &catalog,
            table,
            &ident,
            1,
            "wal/0",
            DateTime::UNIX_EPOCH,
            100,
        )
        .await?;

    let mut now_ms = 16_000;
    let delays_ms = [
        5_000, 10_000, 20_000, 40_000, 80_000, 160_000, 300_000, 300_000,
    ];
    let mut observed = Vec::new();

    for (index, delay_ms) in delays_ms.into_iter().enumerate() {
        env.clock.set(now_ms);
        let task = env
            .metadata
            .claim_task(worker)
            .await?
            .ok_or("missing materialization")?;

        if index == 1 {
            // Prior failure stays visible while the retry attempt is running.
            let running = env.metadata.table_status(&catalog, table).await?;
            insta::assert_yaml_snapshot!((&running.health, &running.ingestion.materialization), @r#"
            - degraded
            - state: running
              eligible_at: ~
              lease_expires_at: "1970-01-01T00:00:51Z"
              failure:
                code: storage_error
                message: Failed to access object storage.
                failed_at: "1970-01-01T00:00:16Z"
                consecutive_failures: 1
            "#);
        }

        env.metadata
            .fail_task(&task.token, TaskFailureCode::StorageError)
            .await?;

        let status = env.metadata.table_status(&catalog, table).await?;
        observed.push((
            status.health,
            status.ingestion.materialization.state,
            status
                .ingestion
                .materialization
                .eligible_at
                .map(|ts| (ts.timestamp_millis() - now_ms) / 1_000),
            status
                .ingestion
                .materialization
                .failure
                .as_ref()
                .map(|failure| failure.consecutive_failures),
        ));

        now_ms += delay_ms;
    }

    insta::assert_yaml_snapshot!(observed, @r#"
    - - degraded
      - retrying
      - 5
      - 1
    - - degraded
      - retrying
      - 10
      - 2
    - - degraded
      - retrying
      - 20
      - 3
    - - degraded
      - retrying
      - 40
      - 4
    - - failing
      - retrying
      - 80
      - 5
    - - failing
      - retrying
      - 160
      - 6
    - - failing
      - retrying
      - 300
      - 7
    - - failing
      - retrying
      - 300
      - 8
    "#);

    // Completing the task clears its failure and restores overall table health.
    env.clock.set(now_ms);
    let recovered = env
        .metadata
        .claim_task(worker)
        .await?
        .ok_or("missing recovery attempt")?;
    common::complete_empty_materialization(&env.metadata, &recovered).await?;

    let status = env.metadata.table_status(&catalog, table).await?;
    insta::assert_yaml_snapshot!((&status.health, &status.ingestion.materialization), @r#"
    - healthy
    - state: idle
      eligible_at: ~
      lease_expires_at: ~
      failure: ~
    "#);

    env.metadata.close().await?;

    Ok(())
}

#[tokio::test]
async fn table_status_reports_expired_lease_before_and_after_reclaim()
-> Result<(), Box<dyn std::error::Error>> {
    let env = TestEnvironment::new().await?;
    let catalog = CatalogId::from(Uuid::from_u128(1));
    let table = Uuid::from_u128(42);

    let ident = env.resolve(&catalog, table).await?;
    env.metadata
        .wal_append(
            &catalog,
            table,
            &ident,
            1,
            "wal/0",
            DateTime::UNIX_EPOCH,
            100,
        )
        .await?;

    env.clock.set(16_000);
    let _first = env
        .metadata
        .claim_task(Uuid::from_u128(1))
        .await?
        .ok_or("missing materialization")?;

    // Once the 30s lease expires at 46_000, status reports lease_expired before reclaim.
    env.clock.set(46_000);
    let before_reclaim = env.metadata.table_status(&catalog, table).await?;
    insta::assert_yaml_snapshot!((&before_reclaim.health, &before_reclaim.ingestion.materialization), @r#"
    - degraded
    - state: queued
      eligible_at: "1970-01-01T00:00:46Z"
      lease_expires_at: ~
      failure:
        code: lease_expired
        message: Worker lease expired before the task completed.
        failed_at: "1970-01-01T00:00:46Z"
        consecutive_failures: 1
    "#);

    // Reclaiming persists the lease_expired failure while the replacement attempt runs.
    env.clock.set(50_000);
    let _second = env
        .metadata
        .claim_task(Uuid::from_u128(2))
        .await?
        .ok_or("missing reclaimed materialization")?;

    let after_reclaim = env.metadata.table_status(&catalog, table).await?;
    insta::assert_yaml_snapshot!((&after_reclaim.health, &after_reclaim.ingestion.materialization), @r#"
    - degraded
    - state: running
      eligible_at: ~
      lease_expires_at: "1970-01-01T00:01:20Z"
      failure:
        code: lease_expired
        message: Worker lease expired before the task completed.
        failed_at: "1970-01-01T00:00:46Z"
        consecutive_failures: 1
    "#);

    env.metadata.close().await?;

    Ok(())
}
