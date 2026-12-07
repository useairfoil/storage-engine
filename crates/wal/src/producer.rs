use std::{sync::Arc, time::Duration};

use arrow_array::RecordBatch;
use arrow_ipc::writer::{IpcWriteOptions, StreamWriter};
use arrow_schema::SchemaRef;
use bytes::Bytes;
use futures::{StreamExt, stream::FuturesOrdered};
use object_store::{ObjectStore, ObjectStoreExt, buffered::BufWriter, path::Path};
use se_common::{clock::SystemClock, id::IdGenerator, rand::SeRand};
use se_metadata::CatalogId;
use serde::{Deserialize, Serialize};
use serde_with::{DurationMilliSeconds, serde_as};
use tokio::{
    io::AsyncWriteExt,
    sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot, watch},
    task::JoinHandle,
};
use tokio_util::sync::CancellationToken;
use tracing::{Instrument, Span, info_span};
use uuid::Uuid;

use crate::{BatchCommit, BatchMetadata, Error, Result};

const UPLOAD_CHUNK_SIZE_BYTES: usize = 5 * 1024 * 1024;
const UPLOAD_MAX_CONCURRENCY: usize = 8;
const UPLOAD_CHANNEL_CAPACITY: usize = 16;
const DEFAULT_MAX_IN_FLIGHT_UPLOADS: usize = 4;

pub struct Producer {
    sender: mpsc::Sender<ProduceMessage>,
    input_permits: Arc<Semaphore>,
    cancellation_token: CancellationToken,
    writer_handle: JoinHandle<()>,
    uploader_handle: JoinHandle<()>,
    clock: Arc<dyn SystemClock>,
}

#[serde_as]
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProducerOptions {
    #[serde(default = "default_data_path_prefix")]
    pub data_path_prefix: String,

    #[serde_as(as = "DurationMilliSeconds<u64>")]
    #[serde(default = "default_flush_interval")]
    pub flush_interval: Duration,

    #[serde(default = "default_flush_size_bytes")]
    pub flush_size_bytes: usize,

    #[serde(default = "default_max_buffered_inputs")]
    pub max_buffered_inputs: usize,

    #[serde(default)]
    pub batch_compression: CompressionType,
}

#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CompressionType {
    #[default]
    None = 0,
    Zstd = 1,
}

#[derive(Clone)]
pub struct DurabilityWatcher {
    receiver: watch::Receiver<Option<Result<()>>>,
}

pub struct WriteHandle {
    pub watcher: DurabilityWatcher,
    pub ingestion_time_ms: i64,
}

type Notifier = watch::Sender<Option<Result<()>>>;

enum ProduceMessage {
    Add {
        batch: RecordBatch,
        ingestion_time_ms: i64,
        notifier: Notifier,
        span: Span,
        permit: OwnedSemaphorePermit,
    },
    Flush {
        result_sender: oneshot::Sender<Result<()>>,
    },
}

enum UploadMessage {
    Chunk(Bytes),
    Finish {
        tail: Bytes,
        wal_size_bytes: u64,
        notifiers: Vec<Notifier>,
        write_spans: Vec<Span>,
        permits: Vec<OwnedSemaphorePermit>,
        flush_sender: Option<oneshot::Sender<Result<()>>>,
    },
    FlushBarrier {
        result_sender: oneshot::Sender<Result<()>>,
    },
}

struct Batch {
    writer: StreamWriter<Vec<u8>>,
    started_at_ms: Option<i64>,
    size_bytes: usize,
    notifiers: Vec<Notifier>,
    write_spans: Vec<Span>,
    permits: Vec<OwnedSemaphorePermit>,
}

struct BatchWriterTask {
    options: ProducerOptions,
    target_schema: SchemaRef,
    clock: Arc<dyn SystemClock>,
    batch: Batch,
    upload_tx: mpsc::Sender<UploadMessage>,
}

struct ActiveUpload {
    path: Path,
    writer: BufWriter,
    flush_span: Span,
    put_error: Option<Error>,
}

struct FinishedUpload {
    path: Path,
    wal_size_bytes: u64,
    upload_result: Result<()>,
    notifiers: Vec<Notifier>,
    permits: Vec<OwnedSemaphorePermit>,
    flush_sender: Option<oneshot::Sender<Result<()>>>,
    flush_span: Span,
}

struct BatchUploaderTask {
    options: ProducerOptions,
    catalog_id: CatalogId,
    table_uuid: Uuid,
    object_store: Arc<dyn ObjectStore>,
    batch_commit: Arc<dyn BatchCommit>,
    schema_id: i32,
    clock: Arc<dyn SystemClock>,
    rng: Arc<SeRand>,
    max_in_flight_uploads: usize,
    active: Option<ActiveUpload>,
    pending_uploads: FuturesOrdered<JoinHandle<FinishedUpload>>,
}

impl Producer {
    /// Creates a WAL producer for batches sharing the supplied Arrow schema.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        options: ProducerOptions,
        catalog_id: CatalogId,
        table_uuid: Uuid,
        object_store: Arc<dyn ObjectStore>,
        batch_commit: Arc<dyn BatchCommit>,
        target_schema: SchemaRef,
        schema_id: i32,
        rng: Arc<SeRand>,
        clock: Arc<dyn SystemClock>,
    ) -> Result<Self> {
        if options.max_buffered_inputs == 0 || options.flush_interval.is_zero() {
            return Err(Error::InvalidInput(
                "buffer capacity and flush interval must be positive".to_string(),
            ));
        }

        let batch = Batch::new(&target_schema, options.batch_compression)?;
        let (sender, receiver) = mpsc::channel(options.max_buffered_inputs);
        let (upload_tx, upload_rx) = mpsc::channel(UPLOAD_CHANNEL_CAPACITY);
        let input_permits = Arc::new(Semaphore::new(
            options.max_buffered_inputs.saturating_add(1),
        ));
        let max_in_flight_uploads = options
            .max_buffered_inputs
            .min(DEFAULT_MAX_IN_FLIGHT_UPLOADS);
        let cancellation_token = CancellationToken::new();

        let mut writer_task = BatchWriterTask {
            options: options.clone(),
            target_schema,
            clock: clock.clone(),
            batch,
            upload_tx,
        };
        let mut uploader_task = BatchUploaderTask {
            options,
            catalog_id,
            table_uuid,
            object_store,
            batch_commit,
            schema_id,
            clock: clock.clone(),
            rng,
            max_in_flight_uploads,
            active: None,
            pending_uploads: FuturesOrdered::new(),
        };

        let shutdown = cancellation_token.clone();
        let writer_handle = tokio::spawn(async move { writer_task.run(receiver, shutdown).await });
        let uploader_handle = tokio::spawn(async move { uploader_task.run(upload_rx).await });

        Ok(Self {
            sender,
            input_permits,
            cancellation_token,
            writer_handle,
            uploader_handle,
            clock,
        })
    }

    /// Buffers a nonempty record batch, applying backpressure when full.
    pub async fn produce(&self, batch: RecordBatch) -> Result<WriteHandle> {
        if batch.num_rows() == 0 {
            return Err(Error::InvalidInput("batch must not be empty".to_string()));
        }

        let permit = Arc::clone(&self.input_permits)
            .acquire_owned()
            .await
            .map_err(|_| Error::Closed)?;

        let ingestion_time_ms = self.clock.now().timestamp_millis();
        let (notifier, receiver) = watch::channel(None);
        self.sender
            .send(ProduceMessage::Add {
                batch,
                ingestion_time_ms,
                notifier,
                span: Span::current(),
                permit,
            })
            .await
            .map_err(|_| Error::Closed)?;

        Ok(WriteHandle {
            watcher: DurabilityWatcher { receiver },
            ingestion_time_ms,
        })
    }

    /// Waits for buffered batches to be uploaded and committed.
    pub async fn flush(&self) -> Result<()> {
        let (result_sender, result_receiver) = oneshot::channel();
        self.sender
            .send(ProduceMessage::Flush { result_sender })
            .await
            .map_err(|_| Error::Closed)?;

        result_receiver.await.map_err(|_| Error::Closed)?
    }

    /// Flushes pending batches and shuts down the producer.
    pub async fn close(self) -> Result<()> {
        let result = self.flush().await;
        self.cancellation_token.cancel();
        let writer_res = self
            .writer_handle
            .await
            .map_err(|e| Error::Writer(e.to_string()));
        let uploader_res = self
            .uploader_handle
            .await
            .map_err(|e| Error::Writer(e.to_string()));
        writer_res?;
        uploader_res?;

        result
    }
}

impl Default for ProducerOptions {
    fn default() -> Self {
        Self {
            data_path_prefix: default_data_path_prefix(),
            flush_interval: default_flush_interval(),
            flush_size_bytes: default_flush_size_bytes(),
            max_buffered_inputs: default_max_buffered_inputs(),
            batch_compression: CompressionType::default(),
        }
    }
}

impl DurabilityWatcher {
    /// Returns the commit result, or `None` while the batch is still pending.
    pub fn result(&self) -> Option<Result<()>> {
        self.receiver.borrow().clone()
    }

    /// Waits until the batch has been uploaded and committed.
    pub async fn await_durable(&mut self) -> Result<()> {
        self.receiver
            .wait_for(|result| result.is_some())
            .await
            .map_err(|_| Error::Closed)?
            .clone()
            .ok_or(Error::Closed)?
    }
}

impl Batch {
    fn new(schema: &SchemaRef, compression: CompressionType) -> Result<Self> {
        let codec = match compression {
            CompressionType::None => None,
            CompressionType::Zstd => Some(arrow_ipc::CompressionType::ZSTD),
        };
        let options = IpcWriteOptions::default()
            .try_with_compression(codec)
            .map_err(|e| Error::Serialization(e.to_string()))?;
        let writer = StreamWriter::try_new_with_options(Vec::new(), schema, options)
            .map_err(|e| Error::Serialization(e.to_string()))?;

        Ok(Self {
            writer,
            started_at_ms: None,
            size_bytes: 0,
            notifiers: Vec::new(),
            write_spans: Vec::new(),
            permits: Vec::new(),
        })
    }

    fn add(
        &mut self,
        batch: RecordBatch,
        ingestion_time_ms: i64,
        notifier: Notifier,
        span: Span,
        permit: OwnedSemaphorePermit,
    ) -> Result<Bytes> {
        self.writer
            .write(&batch)
            .map_err(|e| Error::Serialization(e.to_string()))?;
        let chunk = Bytes::from(std::mem::take(self.writer.get_mut()));
        self.size_bytes = self.size_bytes.saturating_add(chunk.len());
        self.started_at_ms.get_or_insert(ingestion_time_ms);
        self.notifiers.push(notifier);
        self.write_spans.push(span);
        self.permits.push(permit);

        Ok(chunk)
    }

    fn size_bytes(&self) -> usize {
        self.size_bytes
    }
}

impl BatchWriterTask {
    async fn run(&mut self, mut rx: mpsc::Receiver<ProduceMessage>, shutdown: CancellationToken) {
        loop {
            let sleep_duration = match self.batch.started_at_ms {
                Some(started_at_ms) => {
                    self.options
                        .flush_interval
                        .saturating_sub(Duration::from_millis(
                            self.clock
                                .now()
                                .timestamp_millis()
                                .saturating_sub(started_at_ms)
                                .max(0) as u64,
                        ))
                }
                None => self.options.flush_interval,
            };

            tokio::select! {
                biased;
                _ = shutdown.cancelled() => return,
                _ = self.clock.sleep(sleep_duration) => {
                    let _ = self.seal_batch(None).await;
                },
                message = rx.recv() => {
                    match message {
                        Some(ProduceMessage::Add { batch, ingestion_time_ms, notifier, span, permit }) => {
                            let result = if batch.schema().as_ref() != self.target_schema.as_ref() {
                                Err(Error::InvalidInput("record batch schema does not match target schema".to_string()))
                            } else {
                                self.batch.add(batch, ingestion_time_ms, notifier.clone(), span, permit)
                            };

                            match result {
                                Err(error) => {
                                    let _ = notifier.send(Some(Err(error)));
                                }
                                Ok(chunk) => {
                                    if self.upload_tx.send(UploadMessage::Chunk(chunk)).await.is_err() {
                                        self.fail_current_batch(Error::Closed);
                                        return;
                                    }
                                    if self.batch.size_bytes() >= self.options.flush_size_bytes {
                                        let _ = self.seal_batch(None).await;
                                    }
                                }
                            }
                        },
                        Some(ProduceMessage::Flush { result_sender }) => {
                            if self.batch.notifiers.is_empty() {
                                let _ = self
                                    .upload_tx
                                    .send(UploadMessage::FlushBarrier { result_sender })
                                    .await;
                            } else if let Err(error) = self.seal_batch(Some(result_sender)).await {
                                // `seal_batch` already notified waiters if it failed after taking `result_sender`.
                                let _ = error;
                            }
                        },
                        None => return,
                    }
                },
            }
        }
    }

    async fn seal_batch(
        &mut self,
        mut flush_sender: Option<oneshot::Sender<Result<()>>>,
    ) -> Result<()> {
        if self.batch.notifiers.is_empty() {
            if let Some(sender) = flush_sender {
                let _ = sender.send(Ok(()));
            }
            return Ok(());
        }

        let next = match Batch::new(&self.target_schema, self.options.batch_compression) {
            Ok(next) => next,
            Err(error) => {
                self.fail_current_batch(error.clone());
                if let Some(sender) = flush_sender.take() {
                    let _ = sender.send(Err(error.clone()));
                }
                return Err(error);
            }
        };

        let batch = std::mem::replace(&mut self.batch, next);
        let tail = match batch
            .writer
            .into_inner()
            .map_err(|e| Error::Serialization(e.to_string()))
        {
            Ok(tail) => Bytes::from(tail),
            Err(error) => {
                for notifier in batch.notifiers {
                    let _ = notifier.send(Some(Err(error.clone())));
                }
                if let Some(sender) = flush_sender.take() {
                    let _ = sender.send(Err(error.clone()));
                }
                return Err(error);
            }
        };

        let wal_size_bytes = batch.size_bytes.saturating_add(tail.len()) as u64;
        if let Err(err) = self
            .upload_tx
            .send(UploadMessage::Finish {
                tail,
                wal_size_bytes,
                notifiers: batch.notifiers,
                write_spans: batch.write_spans,
                permits: batch.permits,
                flush_sender,
            })
            .await
        {
            if let UploadMessage::Finish {
                notifiers,
                flush_sender,
                ..
            } = err.0
            {
                for notifier in notifiers {
                    let _ = notifier.send(Some(Err(Error::Closed)));
                }
                if let Some(sender) = flush_sender {
                    let _ = sender.send(Err(Error::Closed));
                }
            }
            return Err(Error::Closed);
        }

        Ok(())
    }

    fn fail_current_batch(&mut self, error: Error) {
        for notifier in self.batch.notifiers.drain(..) {
            let _ = notifier.send(Some(Err(error.clone())));
        }
        self.batch.write_spans.clear();
        self.batch.permits.clear();
        self.batch.started_at_ms = None;
        self.batch.size_bytes = 0;
    }
}

impl BatchUploaderTask {
    async fn run(&mut self, mut upload_rx: mpsc::Receiver<UploadMessage>) {
        loop {
            tokio::select! {
                biased;
                Some(finished) = self.pending_uploads.next(), if !self.pending_uploads.is_empty() => {
                    let _ = self.handle_finished_upload(finished).await;
                }
                message = upload_rx.recv(), if self.pending_uploads.len() < self.max_in_flight_uploads => {
                    match message {
                        Some(UploadMessage::Chunk(chunk)) => {
                            self.write_chunk(chunk).await;
                        }
                        Some(UploadMessage::Finish {
                            tail,
                            wal_size_bytes,
                            notifiers,
                            write_spans,
                            permits,
                            flush_sender,
                        }) => {
                            self.finish_active_upload(
                                tail,
                                wal_size_bytes,
                                notifiers,
                                write_spans,
                                permits,
                                flush_sender,
                            );
                        }
                        Some(UploadMessage::FlushBarrier { result_sender }) => {
                            let mut barrier_result = Ok(());
                            while let Some(finished) = self.pending_uploads.next().await {
                                if let Err(err) = self.handle_finished_upload(finished).await
                                    && barrier_result.is_ok()
                                {
                                    barrier_result = Err(err);
                                }
                            }
                            let _ = result_sender.send(barrier_result);
                        }
                        None => break,
                    }
                }
            }
        }

        if let Some(mut active) = self.active.take() {
            let _ = active.writer.abort().await;
        }
        while let Some(finished) = self.pending_uploads.next().await {
            let _ = self.handle_finished_upload(finished).await;
        }
    }

    async fn write_chunk(&mut self, chunk: Bytes) {
        let active = self.active.get_or_insert_with(|| {
            let id = self.rng.rng().gen_ulid(self.clock.as_ref());
            let path = Path::from(format!("{}/{}.batch", self.options.data_path_prefix, id));
            let flush_span = info_span!(
                "wal.producer.flush",
                catalog.id = %self.catalog_id,
                table.uuid = %self.table_uuid,
                wal.location = %path,
                wal.size_bytes = tracing::field::Empty,
            );
            let writer = BufWriter::with_capacity(
                self.object_store.clone(),
                path.clone(),
                UPLOAD_CHUNK_SIZE_BYTES,
            )
            .with_max_concurrency(UPLOAD_MAX_CONCURRENCY);

            ActiveUpload {
                path,
                writer,
                flush_span,
                put_error: None,
            }
        });

        if active.put_error.is_some() || chunk.is_empty() {
            return;
        }

        let put_span = info_span!(
            parent: &active.flush_span,
            "wal.producer.upload_chunk",
            catalog.id = %self.catalog_id,
            table.uuid = %self.table_uuid,
        );
        if let Err(err) = active.writer.put(chunk).instrument(put_span).await {
            let _ = active.writer.abort().await;
            active.put_error = Some(Error::Storage(err.to_string()));
        }
    }

    fn finish_active_upload(
        &mut self,
        tail: Bytes,
        wal_size_bytes: u64,
        notifiers: Vec<Notifier>,
        write_spans: Vec<Span>,
        permits: Vec<OwnedSemaphorePermit>,
        flush_sender: Option<oneshot::Sender<Result<()>>>,
    ) {
        let Some(mut active) = self.active.take() else {
            for notifier in notifiers {
                let _ = notifier.send(Some(Ok(())));
            }
            if let Some(sender) = flush_sender {
                let _ = sender.send(Ok(()));
            }
            return;
        };

        for span in &write_spans {
            active.flush_span.follows_from(span);
        }
        active.flush_span.record("wal.size_bytes", wal_size_bytes);

        let upload_span = info_span!(
            parent: &active.flush_span,
            "wal.producer.upload",
            catalog.id = %self.catalog_id,
            table.uuid = %self.table_uuid,
        );

        let handle = tokio::spawn(
            async move {
                let upload_result = if let Some(err) = active.put_error {
                    Err(err)
                } else {
                    let put_res = if !tail.is_empty() {
                        active.writer.put(tail).await
                    } else {
                        Ok(())
                    };
                    match put_res {
                        Ok(()) => active
                            .writer
                            .shutdown()
                            .await
                            .map_err(|e| Error::Storage(e.to_string())),
                        Err(e) => {
                            let _ = active.writer.abort().await;
                            Err(Error::Storage(e.to_string()))
                        }
                    }
                };

                FinishedUpload {
                    path: active.path,
                    wal_size_bytes,
                    upload_result,
                    notifiers,
                    permits,
                    flush_sender,
                    flush_span: active.flush_span,
                }
            }
            .instrument(upload_span),
        );

        self.pending_uploads.push_back(handle);
    }

    async fn handle_finished_upload(
        &mut self,
        finished: std::result::Result<FinishedUpload, tokio::task::JoinError>,
    ) -> Result<()> {
        let FinishedUpload {
            path,
            wal_size_bytes,
            upload_result,
            notifiers,
            permits: _permits,
            flush_sender,
            flush_span,
        } = match finished {
            Ok(finished) => finished,
            Err(err) => return Err(Error::Writer(err.to_string())),
        };

        let result = match upload_result {
            Ok(()) => {
                let commit_result = self
                    .batch_commit
                    .commit(BatchMetadata {
                        schema_id: self.schema_id,
                        location: path.to_string(),
                        timestamp: self.clock.now(),
                        wal_size_bytes,
                    })
                    .instrument(flush_span.clone())
                    .await;
                if matches!(commit_result, Err(Error::Fenced)) {
                    // A definitive rejection cannot reference this upload, even if deletion raced it.
                    match self.object_store.delete(&path).await {
                        Ok(()) | Err(object_store::Error::NotFound { .. }) => commit_result,
                        Err(error) => Err(Error::Storage(error.to_string())),
                    }
                } else {
                    commit_result
                }
            }
            Err(err) => Err(err),
        };

        for notifier in notifiers {
            let _ = notifier.send(Some(result.clone()));
        }
        if let Some(sender) = flush_sender {
            let _ = sender.send(result.clone());
        }

        result
    }
}

fn default_data_path_prefix() -> String {
    "wal".to_string()
}

fn default_flush_interval() -> Duration {
    Duration::from_millis(1_000)
}

fn default_flush_size_bytes() -> usize {
    64 * 1024 * 1024
}

fn default_max_buffered_inputs() -> usize {
    1_000
}
