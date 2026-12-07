use std::{future::Future, pin::Pin, sync::Arc};

use tokio_util::sync::CancellationToken;

use crate::{Error, Result};

#[derive(Clone)]
pub struct Heartbeat {
    beat: Arc<dyn Fn() -> HeartbeatFuture + Send + Sync>,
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
        }
    }

    /// Reports progress and waits for the task lease renewal to succeed unless cancelled.
    pub async fn beat(&self, ct: &CancellationToken) -> Result<()> {
        ct.run_until_cancelled((self.beat)())
            .await
            .ok_or(Error::Cancelled)?
    }
}
