use std::sync::{Arc, Mutex};

use datafusion::{
    arrow::{array::RecordBatch, compute::concat_batches, datatypes::SchemaRef},
    error::DataFusionError,
    execution::SendableRecordBatchStream,
    physical_expr_adapter::BatchAdapterFactory,
    physical_plan::stream::RecordBatchStreamAdapter,
};
use futures::{StreamExt, stream};
use iceberg::{arrow::schema_to_arrow_schema, table::Table};
use object_store::ObjectStore;
use se_metadata::WalRange;
use se_metadata_client::Heartbeat;
use se_wal::{BatchRead, ReadOnlyConsumer};
use tokio_util::sync::CancellationToken;
use tracing::{Instrument, Span, info_span};

use crate::{Error, Result, write::WRITE_BATCH_ROWS};

const READ_BATCHES: usize = 128;
const FETCH_CONCURRENCY: usize = 16;
const MAX_STREAM_BATCH_BYTES: usize = 4 * 1024 * 1024;

#[derive(Clone, Default)]
pub(crate) struct ErrorSlot {
    inner: Arc<Mutex<Option<Error>>>,
}

pub(crate) struct WalBatchStream {
    pub(crate) arrow_schema: SchemaRef,
    pub(crate) stream: SendableRecordBatchStream,
    pub(crate) error_slot: ErrorSlot,
}

type FetchStream =
    std::pin::Pin<Box<dyn futures::Stream<Item = Result<se_wal::ConsumedBatch>> + Send>>;

struct StreamState {
    consumer: ReadOnlyConsumer,
    fetcher: se_wal::ConsumerFetchHandle,
    range: WalRange,
    schema_id: i32,
    next: u64,
    arrow_schema: SchemaRef,
    adapter_factory: BatchAdapterFactory,
    heartbeat: Heartbeat,
    fetched: Option<FetchStream>,
    pending_batches: std::collections::VecDeque<RecordBatch>,
    read_bytes: u64,
    read_rows: u64,
    descriptor_count: u64,
    span: Span,
    ct: CancellationToken,
}

/// Creates a bounded-memory stream of canonical adapted batches for an assigned WAL range.
pub(crate) fn read_batch_stream(
    table: &Table,
    wal: Arc<dyn BatchRead>,
    object_store: Arc<dyn ObjectStore>,
    range: WalRange,
    schema_id: i32,
    heartbeat: Heartbeat,
    ct: CancellationToken,
) -> Result<WalBatchStream> {
    if range.start >= range.end {
        return Err(Error::InvalidWalRange);
    }

    let schema = table
        .metadata()
        .schema_by_id(schema_id)
        .ok_or(Error::SchemaMissing(schema_id))?;

    let arrow_schema = Arc::new(schema_to_arrow_schema(schema)?);
    let stream_schema = arrow_schema.clone();
    let error_slot = ErrorSlot::default();
    let slot = error_slot.clone();
    let read_span = info_span!(
        "read_batches",
        wal.read_bytes = tracing::field::Empty,
        wal.read_rows = tracing::field::Empty,
        wal.descriptor_count = tracing::field::Empty,
    );

    let inner = stream::try_unfold(
        StreamState::new(
            wal,
            object_store,
            range,
            schema_id,
            arrow_schema.clone(),
            heartbeat,
            read_span,
            ct,
        ),
        move |mut state| {
            let slot = slot.clone();
            async move {
                match state.next_batch().await {
                    Ok(Some(batch)) => Ok(Some((batch, state))),
                    Ok(None) => Ok(None),
                    Err(error) => Err(slot.record(error)),
                }
            }
        },
    );

    Ok(WalBatchStream {
        arrow_schema,
        stream: Box::pin(RecordBatchStreamAdapter::new(stream_schema, inner)),
        error_slot,
    })
}

impl ErrorSlot {
    pub(crate) fn record(&self, error: Error) -> DataFusionError {
        let message = error.to_string();
        // PANIC: ErrorSlot mutex is only held briefly to store or take a terminal stream error.
        let mut guard = self.inner.lock().expect("error slot mutex");
        if guard.is_none() {
            *guard = Some(error);
        }
        DataFusionError::External(message.into())
    }

    pub(crate) fn unwrap_err(&self, fallback: DataFusionError) -> Error {
        // PANIC: ErrorSlot mutex is only held briefly to store or take a terminal stream error.
        if let Some(error) = self.inner.lock().expect("error slot mutex").take() {
            return error;
        }
        Error::DataFusion(fallback)
    }
}

impl StreamState {
    #[allow(clippy::too_many_arguments)]
    fn new(
        wal: Arc<dyn BatchRead>,
        object_store: Arc<dyn ObjectStore>,
        range: WalRange,
        schema_id: i32,
        arrow_schema: SchemaRef,
        heartbeat: Heartbeat,
        span: Span,
        ct: CancellationToken,
    ) -> Self {
        let consumer = ReadOnlyConsumer::new(wal, object_store, range.start.checked_sub(1));
        let fetcher = consumer.fetch_handle();
        let adapter_factory = BatchAdapterFactory::new(arrow_schema.clone());

        Self {
            consumer,
            fetcher,
            range,
            schema_id,
            next: range.start,
            arrow_schema,
            adapter_factory,
            heartbeat,
            fetched: None,
            pending_batches: std::collections::VecDeque::new(),
            read_bytes: 0,
            read_rows: 0,
            descriptor_count: 0,
            span,
            ct,
        }
    }

    async fn next_batch(&mut self) -> Result<Option<RecordBatch>> {
        loop {
            if self.ct.is_cancelled() {
                return Err(Error::Cancelled);
            }

            if let Some(batch) = self.pending_batches.pop_front() {
                return Ok(Some(batch));
            }

            if let Some(fetched) = &mut self.fetched {
                if let Some(consumed) = self
                    .ct
                    .run_until_cancelled(fetched.next())
                    .await
                    .ok_or(Error::Cancelled)?
                {
                    let consumed = consumed?;
                    self.read_bytes += consumed.metadata.wal_size_bytes;

                    for batch in consumed.batches {
                        if batch.num_rows() == 0 {
                            continue;
                        }
                        self.read_rows += batch.num_rows() as u64;
                        let adapter = self.adapter_factory.make_adapter(&batch.schema())?;

                        let batch_bytes = batch.get_array_memory_size();
                        let step = if batch_bytes > MAX_STREAM_BATCH_BYTES {
                            let chunks = batch_bytes.div_ceil(MAX_STREAM_BATCH_BYTES);
                            (batch.num_rows().div_ceil(chunks)).clamp(1, WRITE_BATCH_ROWS)
                        } else {
                            WRITE_BATCH_ROWS
                        };

                        for offset in (0..batch.num_rows()).step_by(step) {
                            let len = step.min(batch.num_rows() - offset);
                            let is_full = offset == 0 && len == batch.num_rows();
                            let slice = if is_full {
                                batch.clone()
                            } else {
                                batch.slice(offset, len)
                            };
                            let adapted = adapter.adapt_batch(&slice)?;
                            let canonical = RecordBatch::try_new(
                                self.arrow_schema.clone(),
                                adapted.columns().to_vec(),
                            )?;
                            // Deep-copy slices of oversized batches so parent buffers are freed promptly.
                            let out = if !is_full && batch_bytes > MAX_STREAM_BATCH_BYTES {
                                concat_batches(
                                    &self.arrow_schema,
                                    std::slice::from_ref(&canonical),
                                )?
                            } else {
                                canonical
                            };
                            self.pending_batches.push_back(out);
                        }
                    }

                    self.next += 1;
                    self.ct
                        .run_until_cancelled(self.heartbeat.beat())
                        .await
                        .ok_or(Error::Cancelled)??;
                    continue;
                }
                self.fetched = None;
            }

            if self.next >= self.range.end {
                self.span
                    .record("wal.read_bytes", self.read_bytes)
                    .record("wal.read_rows", self.read_rows)
                    .record("wal.descriptor_count", self.descriptor_count);
                return Ok(None);
            }

            let limit = (self.range.end - self.next).min(READ_BATCHES as u64) as usize;
            let descriptors = self
                .ct
                .run_until_cancelled(self.consumer.next_descriptors(limit))
                .await
                .ok_or(Error::Cancelled)??;
            self.descriptor_count += descriptors.len() as u64;

            if descriptors.is_empty() {
                return Err(Error::InvalidWalRange);
            }

            let start = self.next;
            let range_end = self.range.end;
            let schema_id = self.schema_id;
            let fetcher = self.fetcher.clone();
            let parent_span = self.span.clone();
            let ct = self.ct.clone();

            self.fetched = Some(Box::pin(
                stream::iter(descriptors.into_iter().enumerate())
                    .map(move |(offset, descriptor)| {
                        let f = fetcher.clone();
                        let parent = parent_span.clone();
                        let ct = ct.clone();
                        async move {
                            if descriptor.sequence != start + offset as u64
                                || descriptor.sequence >= range_end
                            {
                                return Err(Error::InvalidWalRange);
                            }

                            if descriptor.metadata.schema_id != schema_id {
                                return Err(Error::BatchSchemaMismatch(descriptor.sequence));
                            }

                            let fetch_span = info_span!(
                                parent: &parent,
                                "fetch_batch",
                                wal.sequence = descriptor.sequence,
                                wal.schema_id = descriptor.metadata.schema_id,
                                wal.location = %descriptor.metadata.location,
                                wal.timestamp = %descriptor.metadata.timestamp,
                                wal.size_bytes = descriptor.metadata.wal_size_bytes,
                            );

                            let fetched = ct
                                .run_until_cancelled(f.fetch(descriptor).instrument(fetch_span))
                                .await
                                .ok_or(Error::Cancelled)?;

                            Ok(fetched?)
                        }
                    })
                    .buffered(FETCH_CONCURRENCY),
            ));
        }
    }
}
