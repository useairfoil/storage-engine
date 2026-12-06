//! Long-polling task claim coordination with sticky worker handoff and future timers.

use std::{
    collections::VecDeque,
    sync::{Arc, Mutex, OnceLock},
    time::Duration,
};

use chrono::{DateTime, TimeDelta, Utc};
use se_common::clock::SystemClock;
use tokio::{sync::Notify, task::AbortHandle};
use uuid::Uuid;

use crate::{
    Metadata, Result, WorkNotification,
    http::ClaimTaskResponse,
    tasks::{PollClaimOutcome, ReadyWorkSchedule},
};

pub const STICKY_HANDOFF_GRACE: TimeDelta = TimeDelta::milliseconds(500);

const CLAIM_POLL_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Clone)]
pub struct TaskPolling {
    shared: Arc<TaskPollingShared>,
    guard: Arc<TaskPollingGuard>,
}

struct WaiterRegistration {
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

impl TaskPolling {
    /// Subscribes to `metadata` work notifications and coordinates long-polling worker claims.
    pub fn new(metadata: &Metadata, clock: Arc<dyn SystemClock>) -> Self {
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

    /// Claims eligible work for `worker_id`, long-polling up to 5 seconds when idle.
    pub async fn claim(
        &self,
        metadata: &Metadata,
        worker_id: Uuid,
    ) -> Result<Option<ClaimTaskResponse>> {
        self.ensure_timer(metadata);
        let deadline = self.shared.clock.sleep(CLAIM_POLL_TIMEOUT);
        tokio::pin!(deadline);

        loop {
            // Register waiter before checking for work so a concurrent wakeup cannot be missed.
            let mut waiter = self.register_waiter(worker_id);

            match metadata
                .try_claim_task_with_grace(worker_id, STICKY_HANDOFF_GRACE)
                .await?
            {
                PollClaimOutcome::Claimed(attempt) => {
                    waiter.mark_claimed();
                    if attempt.has_more_ready {
                        if let Ok(schedule) = metadata.peek_ready_work().await {
                            self.dispatch_schedule(schedule);
                        } else {
                            self.wake_one(None);
                        }
                    }
                    return Ok(Some(ClaimTaskResponse::from(attempt.claim)));
                }
                PollClaimOutcome::Idle { next_grace_at } => {
                    if let Some(grace_at) = next_grace_at {
                        self.schedule_wakeup(grace_at);
                    }
                }
            }

            tokio::select! {
                _ = waiter.wait() => {}
                _ = &mut deadline => {
                    return Ok(None);
                }
            }
        }
    }

    fn ensure_timer(&self, metadata: &Metadata) {
        self.guard.timer_abort.get_or_init(|| {
            let timer_shared = self.shared.clone();
            let timer_metadata = metadata.clone();
            tokio::spawn(async move {
                run_timer(timer_shared, timer_metadata).await;
            })
            .abort_handle()
        });
    }

    fn register_waiter(&self, worker_id: Uuid) -> WaiterRegistration {
        let notify = Arc::new(Notify::new());
        // PANIC: waiters mutex only guards an in-memory VecDeque of active pollers.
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

    fn wake_one(&self, preferred_worker: Option<Uuid>) {
        self.shared.wake_worker(preferred_worker);
    }

    fn dispatch_schedule(&self, schedule: ReadyWorkSchedule) {
        self.shared
            .dispatch_schedule(schedule, self.shared.clock.now());
    }

    fn schedule_wakeup(&self, future_at: DateTime<Utc>) {
        self.shared.schedule_wakeup(future_at);
    }
}

impl WaiterRegistration {
    fn mark_claimed(&mut self) {
        self.handled = true;
    }

    async fn wait(&mut self) {
        self.notify.notified().await;
        self.handled = true;
    }
}

impl Drop for WaiterRegistration {
    fn drop(&mut self) {
        let forward_wakeup = {
            // PANIC: waiters mutex only guards an in-memory VecDeque of active pollers.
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
            // PANIC: waiters mutex only guards an in-memory VecDeque of active pollers.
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
            // PANIC: waiters mutex only guards an in-memory VecDeque of active pollers.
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
