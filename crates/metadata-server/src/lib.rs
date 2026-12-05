mod catalog;
mod table;
mod tasks;
mod wal;

use std::{
    collections::VecDeque,
    sync::{Arc, Mutex, OnceLock},
    time::Duration,
};

use axum::{
    Extension, Router,
    routing::{get, patch, post},
};
use axum_tracing_opentelemetry::middleware::OtelAxumLayer;
use chrono::{DateTime, TimeDelta, Utc};
use se_common::clock::SystemClock;
use se_metadata::{Metadata, ReadyWorkSchedule, WorkNotification};
use tokio::{sync::Notify, task::AbortHandle};
use tower_http::trace::TraceLayer;
use uuid::Uuid;

pub(crate) const STICKY_HANDOFF_GRACE: TimeDelta = TimeDelta::milliseconds(500);

#[derive(Clone)]
pub(crate) struct TaskPolling {
    shared: Arc<TaskPollingShared>,
    guard: Arc<TaskPollingGuard>,
}

pub(crate) struct WaiterRegistration {
    shared: Arc<TaskPollingShared>,
    id: u64,
    notify: Arc<Notify>,
    handled: bool,
}

struct TaskPollingShared {
    waiters: Mutex<WaiterQueue>,
    timer_notify: Notify,
    state: Mutex<TimerState>,
    clock: Arc<dyn SystemClock>,
}

#[derive(Default)]
struct WaiterQueue {
    next_id: u64,
    parked: VecDeque<ParkedWorker>,
    woken: Vec<u64>,
}

struct ParkedWorker {
    id: u64,
    worker_id: Uuid,
    notify: Arc<Notify>,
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
            waiters: Mutex::new(WaiterQueue::default()),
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

    pub(crate) fn register_waiter(&self, worker_id: Uuid) -> WaiterRegistration {
        let notify = Arc::new(Notify::new());
        // PANIC: waiters mutex only guards an in-memory VecDeque of active HTTP pollers.
        let mut queue = self.shared.waiters.lock().expect("waiters lock");
        let id = queue.next_id;
        queue.next_id += 1;
        queue.parked.push_back(ParkedWorker {
            id,
            worker_id,
            notify: notify.clone(),
        });

        WaiterRegistration {
            shared: self.shared.clone(),
            id,
            notify,
            handled: false,
        }
    }

    pub(crate) fn wake_one(&self, preferred_worker: Option<Uuid>) {
        self.shared.wake_worker(preferred_worker);
    }

    pub(crate) fn dispatch_schedule(&self, schedule: ReadyWorkSchedule) {
        self.shared
            .dispatch_schedule(schedule, self.shared.clock.now());
    }

    pub(crate) fn schedule_wakeup(&self, future_at: DateTime<Utc>) {
        self.shared.schedule_wakeup(future_at);
    }
}

impl WaiterRegistration {
    pub(crate) fn mark_claimed(&mut self) {
        self.handled = true;
    }

    pub(crate) async fn wait(&mut self) {
        self.notify.notified().await;
        self.handled = true;
    }
}

impl Drop for WaiterRegistration {
    fn drop(&mut self) {
        let forward_wakeup = {
            // PANIC: waiters mutex only guards an in-memory VecDeque of active HTTP pollers.
            let mut queue = self.shared.waiters.lock().expect("waiters lock");
            if let Some(pos) = queue.parked.iter().position(|w| w.id == self.id) {
                queue.parked.remove(pos);
            }
            if let Some(pos) = queue.woken.iter().position(|&id| id == self.id) {
                queue.woken.swap_remove(pos);
                !self.handled
            } else {
                false
            }
        };

        if forward_wakeup {
            self.shared.wake_worker(None);
        }
    }
}

impl TaskPollingShared {
    fn on_notification(&self, notification: WorkNotification) {
        let mut earliest_candidate = notification.next_future_at;
        if notification.ready_now {
            if let Some(preferred) = notification.preferred_worker {
                if !self.wake_exact_worker(preferred) {
                    let grace_at = self.clock.now() + STICKY_HANDOFF_GRACE;
                    earliest_candidate =
                        Some(earliest_candidate.map_or(grace_at, |cur| cur.min(grace_at)));
                }
            } else {
                self.wake_worker(None);
            }
        }
        if let Some(future_at) = earliest_candidate {
            self.schedule_wakeup(future_at);
        }
    }

    fn dispatch_schedule(&self, schedule: ReadyWorkSchedule, now: DateTime<Utc>) {
        let mut next_wakeup = schedule.next_eligible_at;
        if schedule.has_ready_now {
            match (schedule.preferred_worker, schedule.first_ready_at) {
                (Some(preferred), Some(ready_at)) if now < ready_at + STICKY_HANDOFF_GRACE => {
                    if !self.wake_exact_worker(preferred) {
                        let grace_at = ready_at + STICKY_HANDOFF_GRACE;
                        next_wakeup = Some(next_wakeup.map_or(grace_at, |cur| cur.min(grace_at)));
                    }
                }
                (preferred, _) => {
                    self.wake_worker(preferred);
                }
            }
        }
        if let Some(at) = next_wakeup {
            self.schedule_wakeup(at);
        }
    }

    fn schedule_wakeup(&self, future_at: DateTime<Utc>) {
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

    fn wake_exact_worker(&self, worker_id: Uuid) -> bool {
        let target = {
            // PANIC: waiters mutex only guards an in-memory VecDeque of active HTTP pollers.
            let mut queue = self.waiters.lock().expect("waiters lock");
            let selected = queue
                .parked
                .iter()
                .position(|w| w.worker_id == worker_id)
                .and_then(|pos| queue.parked.remove(pos));
            if let Some(worker) = &selected {
                queue.woken.push(worker.id);
            }
            selected
        };

        if let Some(worker) = target {
            worker.notify.notify_one();
            true
        } else {
            false
        }
    }

    fn wake_worker(&self, preferred_worker: Option<Uuid>) {
        let target = {
            // PANIC: waiters mutex only guards an in-memory VecDeque of active HTTP pollers.
            let mut queue = self.waiters.lock().expect("waiters lock");
            let selected = preferred_worker
                .and_then(|preferred| {
                    queue
                        .parked
                        .iter()
                        .position(|w| w.worker_id == preferred)
                        .and_then(|pos| queue.parked.remove(pos))
                })
                .or_else(|| queue.parked.pop_front());

            if let Some(worker) = &selected {
                queue.woken.push(worker.id);
            }
            selected
        };

        if let Some(worker) = target {
            worker.notify.notify_one();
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
            shared.dispatch_schedule(schedule, shared.clock.now());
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
                        shared.dispatch_schedule(schedule, shared.clock.now());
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
