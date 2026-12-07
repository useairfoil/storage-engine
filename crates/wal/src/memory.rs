use std::sync::Arc;

use async_trait::async_trait;
use tokio::sync::RwLock;

use crate::{BatchCommit, BatchDescriptor, BatchMetadata, BatchRead, Result};

#[derive(Debug, Clone, Default)]
pub struct InMemoryWal {
    state: Arc<RwLock<State>>,
}

#[derive(Debug, Default)]
struct State {
    next_sequence: u64,
    batches: Vec<BatchDescriptor>,
}

impl InMemoryWal {
    /// Returns committed batches in sequence order.
    pub async fn batches(&self) -> Vec<BatchDescriptor> {
        self.state.read().await.batches.clone()
    }
}

#[async_trait]
impl BatchCommit for InMemoryWal {
    async fn commit(&self, batch: BatchMetadata) -> Result<()> {
        let mut state = self.state.write().await;
        let sequence = state.next_sequence;

        state.next_sequence += 1;
        state.batches.push(BatchDescriptor {
            sequence,
            metadata: batch,
        });

        Ok(())
    }
}

#[async_trait]
impl BatchRead for InMemoryWal {
    async fn read_after(&self, sequence: Option<u64>, max: usize) -> Result<Vec<BatchDescriptor>> {
        let state = self.state.read().await;

        Ok(state
            .batches
            .iter()
            .filter(|entry| sequence.is_none_or(|sequence| entry.sequence > sequence))
            .take(max)
            .cloned()
            .collect())
    }
}
