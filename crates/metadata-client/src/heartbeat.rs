use std::{future::Future, pin::Pin, sync::Arc, time::Duration};

use se_common::clock::SystemClock;
use tokio_util::sync::CancellationToken;

use crate::{Error, Result};

#[derive(Clone)]
pub struct Heartbeat {
    beat: Arc<dyn Fn() -> HeartbeatFuture + Send + Sync>,
    schedule: Option<(Duration, Arc<dyn SystemClock>)>,
}

type HeartbeatFuture = Pin<Box<dyn Future<Output = Result<()>> + Send>>;

impl Heartbeat {
    /// Creates an owned progress handle that sends a heartbeat only when explicitly beaten.
    pub fn new<F, Fut>(beat: F) -> Self
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        Self {
            beat: Arc::new(move || Box::pin(beat())),
            schedule: None,
        }
    }

    /// Creates a progress handle that can also drive periodic heartbeats while awaiting work.
    pub(crate) fn with_schedule<F, Fut>(
        beat: F,
        interval: Duration,
        clock: Arc<dyn SystemClock>,
    ) -> Self
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        Self {
            beat: Arc::new(move || Box::pin(beat())),
            schedule: Some((interval, clock)),
        }
    }

    /// Reports progress and waits for the task lease renewal to succeed unless cancelled.
    pub async fn beat(&self, ct: &CancellationToken) -> Result<()> {
        ct.run_until_cancelled((self.beat)())
            .await
            .ok_or(Error::Cancelled)?
    }

    /// Runs a future while periodically renewing the task lease until it completes or `ct` is cancelled.
    pub async fn run_with<F>(&self, fut: F, ct: &CancellationToken) -> Result<F::Output>
    where
        F: Future,
    {
        let Some((interval, clock)) = &self.schedule else {
            return ct.run_until_cancelled(fut).await.ok_or(Error::Cancelled);
        };

        let sleep_duration = (*interval / 2).max(Duration::from_millis(1));
        tokio::pin!(fut);

        loop {
            tokio::select! {
                biased;
                _ = ct.cancelled() => return Err(Error::Cancelled),
                output = &mut fut => return Ok(output),
                _ = clock.sleep(sleep_duration) => {
                    self.beat(ct).await?;
                }
            }
        }
    }
}
