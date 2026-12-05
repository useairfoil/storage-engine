use std::{
    collections::HashMap,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use chrono::DateTime;
use iceberg::{TableIdent, spec::FormatVersion};
use object_store::memory::InMemory;
use reqwest::StatusCode;
use se_common::clock::MockSystemClock;
use se_iceberg::testing::{MockRestCatalog, test_table};
use se_metadata::{
    BatchMetadata, CHECKPOINT_INTERVAL_PROPERTY, CatalogConfig, CatalogId, ClaimedTask, Metadata,
    RestCatalogConfig, TaskFailureCode, WorkNotification,
    http::{ClaimTaskRequest, ClaimTaskResponse, WalAppendRequest},
};
use se_secret_store::testing::MockSecretStore;
use slatedb::Db;
use tokio::net::TcpListener;
use uuid::Uuid;

struct ServerHarness {
    base_url: String,
    client: reqwest::Client,
    clock: Arc<MockSystemClock>,
    catalog: MockRestCatalog,
    metadata: Metadata,
    shutdown: Option<tokio::sync::oneshot::Sender<()>>,
    server_task: tokio::task::JoinHandle<()>,
}

#[tokio::test]
async fn wal_append_skips_future_wakeups_and_timer_wakes_single_poller_at_eligibility()
-> Result<(), Box<dyn std::error::Error>> {
    let mut harness = ServerHarness::start(1_000).await?;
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
        .metadata
        .subscribe_work_notifications(Arc::downgrade(&observer));

    // Park three long-polling workers at t = 1s (long-poll deadline at t = 6s).
    let w1 = harness.spawn_claim(Uuid::from_u128(1));
    let w2 = harness.spawn_claim(Uuid::from_u128(2));
    let w3 = harness.spawn_claim(Uuid::from_u128(3));
    tokio::time::sleep(Duration::from_millis(25)).await;

    // First WAL append schedules materialization at t = 4s (future only); second is a no-op.
    harness
        .append_wal(&catalog_id, table_uuid, &ident, "wal/0", 100)
        .await?;
    harness.clock.set(2_000);
    harness
        .append_wal(&catalog_id, table_uuid, &ident, "wal/1", 150)
        .await?;
    tokio::time::sleep(Duration::from_millis(25)).await;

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
    harness.clock.set(4_000);
    wait_for_finished_count(&[&w1, &w2, &w3], 1).await?;
    tokio::time::sleep(Duration::from_millis(50)).await;

    let finished_at_4s = finished_count(&[&w1, &w2, &w3]);
    assert_eq!(finished_at_4s, 1);

    // Advance past the 5s long-poll deadline (t = 6s) so the two untouched pollers return None.
    harness.clock.set(6_000);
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
    let mut harness = ServerHarness::start(1_000).await?;
    let catalog_id = CatalogId::new("0195f0c0-0000-7000-8000-000000000002")?;
    let table_uuid = Uuid::from_u128(99);
    let ident = harness.register_table(&catalog_id, table_uuid, 0).await?;

    // Materialize batch 0 so desired_revision = 1 (> reconciled_revision = 0).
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
        .metadata
        .complete_task(
            &first.claim.token,
            se_metadata::TaskCompletion::Materialize(se_metadata::MaterializationResult {
                range,
                schema_id,
                index_delta: None,
                data_files: Vec::new(),
                deletion_vectors: Vec::new(),
            }),
        )
        .await?;

    // Append batch 1 and halt the table via a non-transient failure so both Materialize and
    // Reconcile become immediately eligible together upon resume.
    harness
        .append_wal(&catalog_id, table_uuid, &ident, "wal/1", 64)
        .await?;
    let second = harness
        .claim_now(Uuid::from_u128(10))
        .await?
        .ok_or("missing second materialization")?;
    harness
        .metadata
        .fail_task(&second.claim.token, TaskFailureCode::SchemaNotFound)
        .await?;

    // Park three workers, then resume the table via HTTP.
    let w1 = harness.spawn_claim(Uuid::from_u128(21));
    let w2 = harness.spawn_claim(Uuid::from_u128(22));
    let w3 = harness.spawn_claim(Uuid::from_u128(23));
    tokio::time::sleep(Duration::from_millis(25)).await;

    let response = harness
        .client
        .post(format!(
            "{}/catalogs/{catalog_id}/by-uuid/{table_uuid}/resume",
            harness.base_url
        ))
        .send()
        .await?;
    assert_eq!(response.status(), StatusCode::NO_CONTENT);

    // Two workers wake sequentially via notify_one baton-passing while MockSystemClock stays at 1s;
    // the third worker stays parked until the 5s MockSystemClock deadline is reached.
    wait_for_finished_count(&[&w1, &w2, &w3], 2).await?;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(finished_count(&[&w1, &w2, &w3]), 2);

    harness.clock.set(6_000);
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

impl ServerHarness {
    async fn start(initial_ms: i64) -> Result<Self, Box<dyn std::error::Error>> {
        let store = Arc::new(InMemory::new());
        let db = Db::builder("metadata", store)
            .with_settings(slatedb::config::Settings {
                flush_interval: Some(Duration::from_millis(1)),
                ..Default::default()
            })
            .build()
            .await?;
        let secrets = Arc::new(MockSecretStore::new());
        let clock = Arc::new(MockSystemClock::with_time(initial_ms));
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

        Ok(Self {
            base_url: format!("http://{addr}"),
            client: reqwest::Client::new(),
            clock,
            catalog,
            metadata,
            shutdown: Some(tx),
            server_task,
        })
    }

    async fn register_table(
        &self,
        catalog_id: &CatalogId,
        table_uuid: Uuid,
        checkpoint_interval_sec: u64,
    ) -> Result<TableIdent, Box<dyn std::error::Error>> {
        let ident = TableIdent::from_strs(["test", &table_uuid.to_string()])?;
        let table = test_table(
            ident.clone(),
            table_uuid,
            FormatVersion::V3,
            HashMap::from([(
                CHECKPOINT_INTERVAL_PROPERTY.into(),
                checkpoint_interval_sec.to_string(),
            )]),
        )?;
        self.catalog.put_table(table);

        if self.metadata.get_catalog(catalog_id).await?.is_none() {
            self.metadata
                .create_catalog(
                    catalog_id.clone(),
                    CatalogConfig::Rest(RestCatalogConfig {
                        uri: self.catalog.uri(),
                        warehouse: None,
                        properties: HashMap::new(),
                    }),
                )
                .await?;
        }
        self.metadata.resolve_table(catalog_id, &ident).await?;
        Ok(ident)
    }

    async fn append_wal(
        &self,
        catalog_id: &CatalogId,
        table_uuid: Uuid,
        table_ident: &TableIdent,
        location: &str,
        wal_size_bytes: u64,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let response = self
            .client
            .post(format!(
                "{}/catalogs/{catalog_id}/by-uuid/{table_uuid}/wal",
                self.base_url
            ))
            .json(&WalAppendRequest {
                table_ident: table_ident.clone(),
                batch: BatchMetadata {
                    schema_id: 0,
                    location: location.into(),
                    timestamp: DateTime::UNIX_EPOCH,
                    wal_size_bytes,
                },
            })
            .send()
            .await?;
        assert_eq!(response.status(), StatusCode::NO_CONTENT);
        Ok(())
    }

    fn spawn_claim(
        &self,
        worker_id: Uuid,
    ) -> tokio::task::JoinHandle<Result<Option<ClaimTaskResponse>, reqwest::Error>> {
        let client = self.client.clone();
        let url = format!("{}/tasks/claim", self.base_url);
        tokio::spawn(async move {
            client
                .post(url)
                .json(&ClaimTaskRequest { worker_id })
                .send()
                .await?
                .error_for_status()?
                .json::<Option<ClaimTaskResponse>>()
                .await
        })
    }

    async fn claim_now(
        &self,
        worker_id: Uuid,
    ) -> Result<Option<ClaimTaskResponse>, Box<dyn std::error::Error>> {
        Ok(self
            .client
            .post(format!("{}/tasks/claim", self.base_url))
            .json(&ClaimTaskRequest { worker_id })
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?)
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
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    Ok(())
}
