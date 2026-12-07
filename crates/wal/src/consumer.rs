use std::{io::Cursor, sync::Arc};

use arrow_array::RecordBatch;
use arrow_ipc::reader::StreamReader;
use async_trait::async_trait;
use object_store::{ObjectStore, ObjectStoreExt, path::Path};

use crate::{BatchDescriptor, BatchMetadata, Error, Result};

#[async_trait]
pub trait BatchRead: Send + Sync {
    /// Returns up to `max` committed descriptors in sequence order after the supplied sequence.
    async fn read_after(&self, sequence: Option<u64>, max: usize) -> Result<Vec<BatchDescriptor>>;
}

#[derive(Debug)]
pub struct ConsumedBatch {
    pub batches: Vec<RecordBatch>,
    pub sequence: u64,
    pub metadata: BatchMetadata,
}

pub struct ReadOnlyConsumer {
    wal: Arc<dyn BatchRead>,
    fetch_handle: ConsumerFetchHandle,
    last_handed_out_sequence: Option<u64>,
}

#[derive(Clone)]
pub struct ConsumerFetchHandle {
    object_store: Arc<dyn ObjectStore>,
}

impl ReadOnlyConsumer {
    /// Creates a non-fencing consumer that reads descriptors without acknowledging batches.
    pub fn new(
        wal: Arc<dyn BatchRead>,
        object_store: Arc<dyn ObjectStore>,
        last_sequence: Option<u64>,
    ) -> Self {
        Self {
            wal,
            fetch_handle: ConsumerFetchHandle { object_store },
            last_handed_out_sequence: last_sequence,
        }
    }

    /// Hands out up to `max` descriptors once per consumer without fetching their files.
    pub async fn next_descriptors(&mut self, max: usize) -> Result<Vec<BatchDescriptor>> {
        if max == 0 {
            return Ok(Vec::new());
        }

        let entries = self
            .wal
            .read_after(self.last_handed_out_sequence, max)
            .await?;
        if let Some(last) = entries.last() {
            self.last_handed_out_sequence = Some(last.sequence);
        }

        Ok(entries)
    }

    /// Returns an independent handle for fetching descriptors concurrently.
    pub fn fetch_handle(&self) -> ConsumerFetchHandle {
        self.fetch_handle.clone()
    }
}

impl ConsumerFetchHandle {
    /// Fetches and decodes a descriptor's IPC file without reading or changing WAL state.
    pub async fn fetch(&self, descriptor: BatchDescriptor) -> Result<ConsumedBatch> {
        let data = self
            .object_store
            .get(&Path::from(descriptor.metadata.location.as_str()))
            .await
            .map_err(|error| Error::Storage(error.to_string()))?
            .bytes()
            .await
            .map_err(|error| Error::Storage(error.to_string()))?;
        let reader = StreamReader::try_new(Cursor::new(data), None)
            .map_err(|error| Error::Serialization(error.to_string()))?;
        let batches = reader
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|error| Error::Serialization(error.to_string()))?;

        Ok(ConsumedBatch {
            batches,
            sequence: descriptor.sequence,
            metadata: descriptor.metadata,
        })
    }
}
