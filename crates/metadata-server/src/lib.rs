mod catalog;
mod table;
mod tasks;
mod wal;

use std::{
    sync::{Arc, Mutex, OnceLock},
    time::Duration,
};

use axum::{
    Extension, Router,
    routing::{get, patch, post},
};
use axum_tracing_opentelemetry::middleware::OtelAxumLayer;
use chrono::{DateTime, Utc};
use se_common::clock::SystemClock;
use se_metadata::{Metadata, WorkNotification};
use tokio::{
    sync::{Notify, futures::Notified},
    task::AbortHandle,
};
use tower_http::trace::TraceLayer;

#[derive(Clone)]
pub(crate) struct TaskPolling {
    shared: Arc<TaskPollingShared>,
    guard: Arc<TaskPollingGuard>,
}

struct TaskPollingShared {
    worker_notify: Notify,
    timer_notify: Notify,
    state: Mutex<TimerState>,
    clock: Arc<dyn SystemClock>,
}

struct TaskPollingGuard {
    _listener: Arc<dyn Fn(WorkNotification) + Send + Sync>,
    timer_abort: OnceLock<AbortHandle>,
}

struct TimerState {
    earliest: Option<DateTime<Utc>>,
    seeded: bool,
}

/// Builds the metadata HTTP API using the supplied metadata service.
pub fn router(metadata: Metadata, clock: Arc<dyn SystemClock>) -> Router {
    let polling = TaskPolling::new(&metadata, clock);

    Router::new()
        .route("/catalogs", post(catalog::create))
        .route(
            "/catalogs/{id}",
            get(catalog::get)
                .patch(catalog::update)
                .delete(catalog::delete),
        )
        .route(
            "/catalogs/{id}/tables/{namespace}/{table}",
            get(table::resolve),
        )
        .route(
            "/catalogs/{id}/by-uuid/{table_uuid}/wal",
            get(wal::read_after).post(wal::append),
        )
        .route(
            "/catalogs/{id}/by-uuid/{table_uuid}",
            patch(table::update).delete(table::delete),
        )
        .route(
            "/catalogs/{id}/by-uuid/{table_uuid}/resume",
            post(table::resume),
        )
        .route(
            "/catalogs/{id}/by-uuid/{table_uuid}/debug",
            get(table::debug),
        )
        .route(
            "/catalogs/{id}/by-uuid/{table_uuid}/status",
            get(table::status),
        )
        .route("/tasks/claim", post(tasks::claim))
        .route("/tasks/heartbeat", post(tasks::heartbeat))
        .route("/tasks/complete", post(tasks::complete))
        .route("/tasks/fail", post(tasks::fail))
        .with_state(metadata)
        .layer(Extension(polling))
        .layer(TraceLayer::new_for_http())
        .layer(OtelAxumLayer::default())
}

impl TaskPolling {
    fn new(metadata: &Metadata, clock: Arc<dyn SystemClock>) -> Self {
        let shared = Arc::new(TaskPollingShared {
            worker_notify: Notify::new(),
            timer_notify: Notify::new(),
            state: Mutex::new(TimerState {
                earliest: None,
                seeded: false,
            }),
            clock,
        });
        let weak_shared = Arc::downgrade(&shared);
        let listener: Arc<dyn Fn(WorkNotification) + Send + Sync> = Arc::new(move |notification| {
            if let Some(shared) = weak_shared.upgrade() {
                shared.on_notification(notification);
            }
        });
        metadata.subscribe_work_notifications(Arc::downgrade(&listener));

        let timer_abort = OnceLock::new();
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            let timer_shared = shared.clone();
            let timer_metadata = metadata.clone();
            let abort = handle
                .spawn(async move {
                    run_timer(timer_shared, timer_metadata).await;
                })
                .abort_handle();
            let _ = timer_abort.set(abort);
        }

        Self {
            shared,
            guard: Arc::new(TaskPollingGuard {
                _listener: listener,
                timer_abort,
            }),
        }
    }

    pub(crate) fn ensure_timer(&self, metadata: &Metadata) {
        self.guard.timer_abort.get_or_init(|| {
            let timer_shared = self.shared.clone();
            let timer_metadata = metadata.clone();
            tokio::spawn(async move {
                run_timer(timer_shared, timer_metadata).await;
            })
            .abort_handle()
        });
    }

    pub(crate) fn clock(&self) -> &dyn SystemClock {
        self.shared.clock.as_ref()
    }

    pub(crate) fn worker_notified(&self) -> Notified<'_> {
        self.shared.worker_notify.notified()
    }

    pub(crate) fn wake_one(&self) {
        self.shared.worker_notify.notify_one();
    }
}

impl TaskPollingShared {
    fn on_notification(&self, notification: WorkNotification) {
        if notification.ready_now {
            self.worker_notify.notify_one();
        }
        if let Some(future_at) = notification.next_future_at {
            let should_wake_timer = {
                // PANIC: timer state mutex only guards two scalar fields.
                let mut state = self.state.lock().expect("timer state lock");
                if state.earliest.is_none_or(|current| future_at < current) {
                    state.earliest = Some(future_at);
                    true
                } else {
                    false
                }
            };
            if should_wake_timer {
                self.timer_notify.notify_one();
            }
        }
    }
}

impl Drop for TaskPollingGuard {
    fn drop(&mut self) {
        if let Some(abort) = self.timer_abort.get() {
            abort.abort();
        }
    }
}

async fn run_timer(shared: Arc<TaskPollingShared>, metadata: Metadata) {
    loop {
        let notified = shared.timer_notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();

        let need_seed = {
            // PANIC: timer state mutex only guards two scalar fields.
            let mut state = shared.state.lock().expect("timer state lock");
            if !state.seeded {
                state.seeded = true;
                true
            } else {
                false
            }
        };
        if need_seed && let Ok(schedule) = metadata.peek_ready_work().await {
            if schedule.has_ready_now {
                shared.worker_notify.notify_one();
            }
            if let Some(next_at) = schedule.next_eligible_at {
                // PANIC: timer state mutex only guards two scalar fields.
                let mut state = shared.state.lock().expect("timer state lock");
                if state.earliest.is_none_or(|current| next_at < current) {
                    state.earliest = Some(next_at);
                }
            }
        }

        let target_at = {
            // PANIC: timer state mutex only guards two scalar fields.
            let state = shared.state.lock().expect("timer state lock");
            state.earliest
        };

        match target_at {
            None => {
                notified.await;
            }
            Some(at) => {
                let now = shared.clock.now();
                if at <= now {
                    {
                        // PANIC: timer state mutex only guards two scalar fields.
                        let mut state = shared.state.lock().expect("timer state lock");
                        if state.earliest == Some(at) {
                            state.earliest = None;
                        }
                    }
                    if let Ok(schedule) = metadata.peek_ready_work().await {
                        if schedule.has_ready_now {
                            shared.worker_notify.notify_one();
                        }
                        if let Some(next_at) = schedule.next_eligible_at {
                            // PANIC: timer state mutex only guards two scalar fields.
                            let mut state = shared.state.lock().expect("timer state lock");
                            if state.earliest.is_none_or(|current| next_at < current) {
                                state.earliest = Some(next_at);
                            }
                        }
                    }
                } else {
                    let sleep_duration = (at - now).to_std().unwrap_or(Duration::ZERO);
                    tokio::select! {
                        _ = notified => {}
                        _ = shared.clock.sleep(sleep_duration) => {}
                    }
                }
            }
        }
    }
}
