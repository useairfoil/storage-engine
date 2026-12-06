mod common;

use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use common::MetadataServerHarness;
use reqwest::StatusCode;
use se_metadata::{
    CatalogId, ClaimedTask, MaterializationResult, TaskCompletion, TaskFailureCode, TaskPolling,
    WorkNotification,
};
use uuid::Uuid;

#[tokio::test]
async fn wal_append_skips_future_wakeups_and_timer_wakes_single_poller_at_eligibility()
-> Result<(), Box<dyn std::error::Error>> {
    let mut harness = MetadataServerHarness::start_at(1_000).await?;
    let catalog_id = CatalogId::new("0195f0c0-0000-7000-8000-000000000001")?;
    let table_uuid = Uuid::from_u128(42);
    let ident = harness.register_table(&catalog_id, table_uuid, 3).await?;

    let ready_notifications = Arc::new(AtomicUsize::new(0));
    let future_notifications = Arc::new(AtomicUsize::new(0));
    let ready_counter = ready_notifications.clone();
    let future_counter = future_notifications.clone();
    let observer: Arc<dyn Fn(WorkNotification) + Send + Sync> = Arc::new(move |note| {
        if note.ready_now {
            ready_counter.fetch_add(1, Ordering::SeqCst);
        }
        if note.next_future_at.is_some() {
            future_counter.fetch_add(1, Ordering::SeqCst);
        }
    });
    harness
        .stack
        .metadata
        .subscribe_work_notifications(Arc::downgrade(&observer));

    // Park three long-polling workers at t = 1s (long-poll deadline at t = 6s).
    let w1 = harness.spawn_claim(Uuid::from_u128(1));
    let w2 = harness.spawn_claim(Uuid::from_u128(2));
    let w3 = harness.spawn_claim(Uuid::from_u128(3));
    settle_loopback().await;

    // First WAL append schedules materialization at t = 4s (future only); second is a no-op.
    harness
        .append_wal(&catalog_id, table_uuid, &ident, "wal/0", 100)
        .await?;
    harness.stack.clock.set(2_000);
    harness
        .append_wal(&catalog_id, table_uuid, &ident, "wal/1", 150)
        .await?;
    settle_loopback().await;

    insta::assert_compact_debug_snapshot!(
        (
            ready_notifications.load(Ordering::SeqCst),
            future_notifications.load(Ordering::SeqCst),
            w1.is_finished(),
            w2.is_finished(),
            w3.is_finished(),
        ),
        @"(0, 1, false, false, false)"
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

#[tokio::test]
async fn sticky_handoff_grace_and_cancelled_waiter_forward_wakeup_without_losing_baton()
-> Result<(), Box<dyn std::error::Error>> {
    let mut harness = MetadataServerHarness::start_at(1_000).await?;
    let catalog_id = CatalogId::new("0195f0c0-0000-7000-8000-000000000003")?;
    let table_uuid = Uuid::from_u128(77);
    let ident = harness.register_table(&catalog_id, table_uuid, 0).await?;
    let polling = TaskPolling::new(&harness.stack.metadata, harness.stack.system_clock());

    let preferred_worker = Uuid::from_u128(100);
    let other_worker = Uuid::from_u128(200);
    let backup_worker = Uuid::from_u128(300);

    // 1. `preferred_worker` claims and completes batch 0, establishing sticky affinity.
    harness
        .append_wal(&catalog_id, table_uuid, &ident, "wal/0", 64)
        .await?;
    let first = polling
        .claim(&harness.stack.metadata, preferred_worker)
        .await?
        .ok_or("expected initial claim")?;
    let ClaimedTask::Materialize {
        range, schema_id, ..
    } = first.claim.task
    else {
        return Err("expected materialize".into());
    };
    let first_attempt = first.claim.token.attempt_id;
    harness
        .stack
        .metadata
        .complete_task(
            &first.claim.token,
            TaskCompletion::Materialize(MaterializationResult {
                range,
                schema_id,
                index_delta: Some(first_attempt),
                data_files: Vec::new(),
                deletion_vectors: Vec::new(),
            }),
        )
        .await?;

    // 2. Park `other_worker`, then append batch 1 at t = 1s. Sticky 500ms grace holds back `other_worker`
    //    at +499ms, then wakes `other_worker` via timer at +500ms.
    let meta_other = harness.stack.metadata.clone();
    let poll_other = polling.clone();
    let other_task = tokio::spawn(async move { poll_other.claim(&meta_other, other_worker).await });
    yield_many(8).await;

    harness
        .append_wal(&catalog_id, table_uuid, &ident, "wal/1", 64)
        .await?;
    yield_many(8).await;
    let premature_at_1000 = other_task.is_finished();

    harness.stack.advance(Duration::from_millis(499)).await;
    yield_many(8).await;
    let premature_at_1499 = other_task.is_finished();

    harness.stack.advance(Duration::from_millis(1)).await;
    let grace_claimed = other_task
        .await??
        .ok_or("expected claim after 500ms grace")?;
    let ClaimedTask::Materialize {
        range: r2,
        schema_id: s2,
        ..
    } = grace_claimed.claim.task
    else {
        return Err("expected materialize".into());
    };
    harness
        .stack
        .metadata
        .complete_task(
            &grace_claimed.claim.token,
            TaskCompletion::Materialize(MaterializationResult {
                range: r2,
                schema_id: s2,
                index_delta: None,
                data_files: Vec::new(),
                deletion_vectors: Vec::new(),
            }),
        )
        .await?;

    // 3. Park two non-preferred workers, advance past sticky grace on a new table without affinity,
    //    and drop the first woken future before it polls so `WaiterRegistration::drop` forwards the wakeup.
    let fresh_uuid = Uuid::from_u128(78);
    let fresh_ident = harness.register_table(&catalog_id, fresh_uuid, 0).await?;

    let mut aborted_claim = Box::pin(polling.claim(&harness.stack.metadata, Uuid::from_u128(400)));
    assert!(futures_poll_once(&mut aborted_claim).await.is_none());

    let meta_backup = harness.stack.metadata.clone();
    let poll_backup = polling.clone();
    let backup_task =
        tokio::spawn(async move { poll_backup.claim(&meta_backup, backup_worker).await });
    yield_many(8).await;

    // Trigger a single ready-now notification (waking `aborted_claim`), then drop `aborted_claim`
    // without polling it — its Drop impl must forward the baton to `backup_task`.
    harness
        .append_wal(&catalog_id, fresh_uuid, &fresh_ident, "wal/0", 32)
        .await?;
    drop(aborted_claim);

    let forwarded = backup_task.await??.is_some();

    insta::assert_yaml_snapshot!(
        (premature_at_1000, premature_at_1499, grace_claimed.claim.token.worker_id == other_worker, forwarded),
        @"
    - false
    - false
    - true
    - true
    "
    );

    harness.shutdown().await?;
    Ok(())
}

async fn settle_loopback() {
    tokio::time::sleep(Duration::from_millis(15)).await;
}

async fn yield_many(count: usize) {
    for _ in 0..count {
        tokio::task::yield_now().await;
    }
}

async fn futures_poll_once<F: std::future::Future + Unpin>(fut: &mut F) -> Option<F::Output> {
    std::future::poll_fn(|cx| match std::pin::Pin::new(&mut *fut).poll(cx) {
        std::task::Poll::Ready(val) => std::task::Poll::Ready(Some(val)),
        std::task::Poll::Pending => std::task::Poll::Ready(None),
    })
    .await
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
