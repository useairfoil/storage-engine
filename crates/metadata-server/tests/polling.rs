mod common;

use std::time::Duration;

use common::MetadataServerHarness;
use reqwest::StatusCode;
use se_metadata::{CatalogId, ClaimedTask, MaterializationResult, TaskCompletion, TaskFailureCode};
use uuid::Uuid;

#[tokio::test]
async fn wal_append_skips_future_wakeups_and_timer_wakes_single_poller_at_eligibility()
-> Result<(), Box<dyn std::error::Error>> {
    let mut harness = MetadataServerHarness::start_at(1_000).await?;
    let catalog_id = CatalogId::new("0195f0c0-0000-7000-8000-000000000001")?;
    let table_uuid = Uuid::from_u128(42);
    let ident = harness.register_table(&catalog_id, table_uuid, 3).await?;

    // Park three long-polling workers at t = 1s (long-poll deadline at t = 6s).
    let w1 = harness.spawn_claim(Uuid::from_u128(1));
    let w2 = harness.spawn_claim(Uuid::from_u128(2));
    let w3 = harness.spawn_claim(Uuid::from_u128(3));
    settle_loopback().await;

    // First WAL append schedules materialization at t = 4s; pollers remain parked.
    harness
        .append_wal(&catalog_id, table_uuid, &ident, "wal/0", 100)
        .await?;
    harness.stack.clock.set(2_000);
    harness
        .append_wal(&catalog_id, table_uuid, &ident, "wal/1", 150)
        .await?;
    settle_loopback().await;

    insta::assert_compact_debug_snapshot!(
        (w1.is_finished(), w2.is_finished(), w3.is_finished()),
        @"(false, false, false)"
    );

    // Advancing clock to eligible_at (t = 4s) wakes exactly one poller via the timer.
    harness.stack.clock.set(4_000);
    wait_for_finished_count(&[&w1, &w2, &w3], 1).await?;
    settle_loopback().await;

    assert_eq!(finished_count(&[&w1, &w2, &w3]), 1);

    // Advance past the 5s long-poll deadline (t = 6s) so the two untouched pollers return None.
    harness.stack.clock.set(6_000);
    let results = [w1.await??, w2.await??, w3.await??];
    let claimed_ranges: Vec<_> = results
        .into_iter()
        .flatten()
        .map(|res| match res.claim.task {
            ClaimedTask::Materialize { range, .. } => (range.start, range.end),
            other => panic!("unexpected task: {other:?}"),
        })
        .collect();
    insta::assert_compact_debug_snapshot!(claimed_ranges, @"[(0, 2)]");

    harness.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn notify_one_baton_passes_when_multiple_tasks_are_immediately_ready()
-> Result<(), Box<dyn std::error::Error>> {
    let mut harness = MetadataServerHarness::start_at(1_000).await?;
    let catalog_id = CatalogId::new("0195f0c0-0000-7000-8000-000000000002")?;
    let table_uuid = Uuid::from_u128(99);
    let ident = harness.register_table(&catalog_id, table_uuid, 0).await?;

    harness
        .append_wal(&catalog_id, table_uuid, &ident, "wal/0", 64)
        .await?;
    let first = harness
        .claim_now(Uuid::from_u128(10))
        .await?
        .ok_or("missing immediate materialization")?;
    let ClaimedTask::Materialize {
        range, schema_id, ..
    } = first.claim.task
    else {
        return Err("expected materialize".into());
    };
    harness
        .stack
        .metadata
        .complete_task(
            &first.claim.token,
            TaskCompletion::Materialize(MaterializationResult {
                range,
                schema_id,
                index_delta: None,
                data_files: Vec::new(),
                deletion_vectors: Vec::new(),
            }),
        )
        .await?;

    // Append batch 1 and halt the table so both Materialize and Reconcile resume together.
    harness
        .append_wal(&catalog_id, table_uuid, &ident, "wal/1", 64)
        .await?;
    let second = harness
        .claim_now(Uuid::from_u128(10))
        .await?
        .ok_or("missing second materialization")?;
    harness
        .stack
        .metadata
        .fail_task(&second.claim.token, TaskFailureCode::SchemaNotFound)
        .await?;

    let w1 = harness.spawn_claim(Uuid::from_u128(21));
    let w2 = harness.spawn_claim(Uuid::from_u128(22));
    let w3 = harness.spawn_claim(Uuid::from_u128(23));
    settle_loopback().await;

    let response = harness
        .raw
        .post(harness.url(&format!(
            "/catalogs/{catalog_id}/by-uuid/{table_uuid}/resume"
        )))
        .send()
        .await?;
    assert_eq!(response.status(), StatusCode::NO_CONTENT);

    wait_for_finished_count(&[&w1, &w2, &w3], 2).await?;
    settle_loopback().await;
    assert_eq!(finished_count(&[&w1, &w2, &w3]), 2);

    harness.stack.clock.set(6_000);
    let mut kinds: Vec<&'static str> = [w1.await??, w2.await??, w3.await??]
        .into_iter()
        .flatten()
        .map(|res| res.claim.task.task_kind())
        .collect();
    kinds.sort_unstable();
    insta::assert_compact_debug_snapshot!(kinds, @r#"["materialize", "reconcile"]"#);

    harness.shutdown().await?;
    Ok(())
}

async fn settle_loopback() {
    tokio::time::sleep(Duration::from_millis(15)).await;
}

fn finished_count<T>(handles: &[&tokio::task::JoinHandle<T>]) -> usize {
    handles.iter().filter(|handle| handle.is_finished()).count()
}

async fn wait_for_finished_count<T>(
    handles: &[&tokio::task::JoinHandle<T>],
    expected: usize,
) -> Result<(), Box<dyn std::error::Error>> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while finished_count(handles) < expected {
        if tokio::time::Instant::now() >= deadline {
            return Err(format!(
                "timed out waiting for {expected} claim tasks to finish (got {})",
                finished_count(handles)
            )
            .into());
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    Ok(())
}
