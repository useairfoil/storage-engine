use std::{num::NonZeroU64, sync::Arc};

use arrow_array::RecordBatch;
use arrow_flight::{
    FlightData, PutResult,
    decode::{DecodedFlightData, DecodedPayload, FlightDataDecoder},
    error::FlightError,
    sql::server::PeekableFlightDataStream,
};
use arrow_schema::SchemaRef;
use datafusion::{
    common::utils::memory::get_record_batch_memory_size,
    physical_expr_adapter::{BatchAdapter, BatchAdapterFactory},
};
use iceberg::{NamespaceIdent, TableIdent};
use se_ingestion::{Error as IngestionError, Ingestor, TableIngestor, WriteError};
use se_metadata_client::CatalogId;
use serde::{Deserialize, Serialize};
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore, mpsc},
    task::JoinSet,
};
use tokio_stream::{StreamExt, wrappers::ReceiverStream};
use tokio_util::sync::CancellationToken;
use tonic::Status;
use tracing::{Instrument, Span, debug, debug_span, info, warn};

const DEFAULT_MAX_IN_FLIGHT_BYTES: u64 = 256 * 1024 * 1024;

#[derive(Debug, Clone)]
pub struct IngestionOptions {
    /// Maximum estimated memory used by record batches being written for one stream.
    pub max_in_flight_bytes: NonZeroU64,
}

type WriteTaskOutput = (u64, Result<(), WriteError>);

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct SchemaMetadata {
    request_id: u64,
    catalog: String,
    namespace: Vec<String>,
    table_name: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RequestMetadata {
    request_id: u64,
}

#[derive(Debug, Serialize)]
struct AckMetadata {
    request_id: u64,
}

struct StreamAdapter {
    // Incoming Flight schema; each batch must match it before adaptation.
    source_schema: SchemaRef,
    // Iceberg table schema, also used for the WAL.
    table_schema: SchemaRef,
    // Reorders supplied columns and fills missing nullable columns with nulls.
    adapter: BatchAdapter,
}

pub(super) async fn ingest(
    input: PeekableFlightDataStream,
    ingestor: &Ingestor,
    options: &IngestionOptions,
    ct: &CancellationToken,
) -> Result<ReceiverStream<Result<PutResult, Status>>, Status> {
    let input = input.map(|message| message.map_err(FlightError::from));
    let mut input = FlightDataDecoder::new(input);

    let schema_message = tokio::select! {
        _ = ct.cancelled() => return Err(Status::cancelled("server shutting down")),
        message = input.next() => message
            .ok_or_else(|| Status::invalid_argument("schema message is required"))?
            .map_err(|_| Status::invalid_argument("first message must be a schema message"))?,
    };

    let source_schema = match &schema_message.payload {
        DecodedPayload::Schema(schema) => Arc::clone(schema),
        _ => {
            return Err(Status::invalid_argument(
                "first message must be a schema message",
            ));
        }
    };

    let schema_metadata = parse_schema_metadata(schema_message)?;
    let table_ident = TableIdent::new(
        NamespaceIdent::from_vec(schema_metadata.namespace)
            .map_err(|_| Status::invalid_argument("invalid namespace"))?,
        schema_metadata.table_name,
    );

    Span::current()
        .record("catalog.id", &schema_metadata.catalog)
        .record("table.ident", tracing::field::display(&table_ident));

    info!(
        catalog.id = %schema_metadata.catalog,
        table.ident = %table_ident,
        "flight ingestion started"
    );

    let catalog = CatalogId::new(schema_metadata.catalog)
        .map_err(|_| Status::invalid_argument("invalid catalog id"))?;

    let mut table_ingestor = tokio::select! {
        _ = ct.cancelled() => return Err(Status::cancelled("server shutting down")),
        result = ingestor.for_table(
            catalog.clone(),
            table_ident.namespace.clone(),
            table_ident.name.clone(),
        ) => {
            result.map_err(ingestion_status)?
        },
    };

    let adapter = match StreamAdapter::new(source_schema.clone(), table_ingestor.table_schema()) {
        Ok(adapter) => adapter,
        Err(_) => {
            table_ingestor = tokio::select! {
                _ = ct.cancelled() => return Err(Status::cancelled("server shutting down")),
                result = ingestor.refresh_table(catalog, table_ident.namespace, table_ident.name) => {
                    result.map_err(ingestion_status)?
                },
            };
            StreamAdapter::new(source_schema, table_ingestor.table_schema())?
        }
    };

    let (sender, receiver) = mpsc::channel(32);

    let request_id = schema_metadata.request_id;
    sender
        .send(Ok(acknowledgement(request_id)?))
        .await
        .map_err(|_| Status::internal("acknowledgement stream closed"))?;

    debug!(catalog.id = %table_ingestor.catalog_id(), table.ident = %table_ingestor.table_ident(), "ingestion acked schema");

    tokio::spawn(
        process_messages(
            input,
            table_ingestor,
            adapter,
            sender,
            options.max_in_flight_bytes.get(),
            ct.clone(),
        )
        .in_current_span(),
    );

    Ok(ReceiverStream::new(receiver))
}

impl Default for IngestionOptions {
    fn default() -> Self {
        Self {
            max_in_flight_bytes: NonZeroU64::new(DEFAULT_MAX_IN_FLIGHT_BYTES)
                .unwrap_or(NonZeroU64::MIN),
        }
    }
}

async fn process_messages(
    mut input: FlightDataDecoder,
    table_ingestor: TableIngestor,
    mut adapter: StreamAdapter,
    sender: mpsc::Sender<Result<PutResult, Status>>,
    max_in_flight_bytes: u64,
    ct: CancellationToken,
) {
    let max_in_flight_bytes = max_in_flight_bytes.min(Semaphore::MAX_PERMITS as u64);
    let byte_budget = Arc::new(Semaphore::new(max_in_flight_bytes as usize));
    let mut tasks = JoinSet::new();
    let mut input_done = false;

    loop {
        if input_done && tasks.is_empty() {
            break;
        }

        tokio::select! {
            _ = ct.cancelled() => break,
            message = input.next(), if !input_done && byte_budget.available_permits() > 0 => match message {
                Some(Ok(message)) => match message.payload {
                    DecodedPayload::Schema(_) => {
                        let _ = sender
                            .send(Err(Status::invalid_argument(
                                "schema message must be first",
                            )))
                            .await;
                        return;
                    }
                    DecodedPayload::RecordBatch(batch) => {
                        let request_id = match parse_request_metadata(&message.inner) {
                            Ok(request_id) => request_id,
                            Err(error) => {
                                let _ = sender.send(Err(error)).await;
                                return;
                            }
                        };

                        debug!(catalog.id = %table_ingestor.catalog_id(), table.ident = %table_ingestor.table_ident(), request_id, "ingestion message received");

                        let incoming_bytes = get_record_batch_memory_size(&batch) as u64;
                        if incoming_bytes > max_in_flight_bytes {
                            let _ = sender
                                .send(Err(Status::resource_exhausted(
                                    "per-stream ingestion memory limit exceeded",
                                )))
                                .await;
                            return;
                        }

                        if table_ingestor.is_expired() {
                            match table_ingestor.refresh().await {
                                Ok(()) | Err(IngestionError::Metadata(_)) => {}
                                Err(
                                    IngestionError::TableNotFound(_)
                                    | IngestionError::TableUnavailable(_),
                                ) => {
                                    let _ = sender
                                        .send(Err(Status::failed_precondition(
                                            "table is no longer accepting writes",
                                        )))
                                        .await;
                                    return;
                                }
                                Err(_) => {
                                    let _ = sender
                                        .send(Err(Status::internal(
                                            "failed to write record batch",
                                        )))
                                        .await;
                                    return;
                                }
                            }
                        }

                        let latest_schema = table_ingestor.table_schema();
                        if !Arc::ptr_eq(&adapter.table_schema, &latest_schema) {
                            adapter = match StreamAdapter::new(
                                adapter.source_schema.clone(),
                                latest_schema,
                            ) {
                                Ok(updated) => updated,
                                Err(error) => {
                                    let _ = sender.send(Err(error)).await;
                                    return;
                                }
                            };
                        }

                        let batch = match adapter.adapt_batch(&batch) {
                            Ok(batch) => batch,
                            Err(error) => {
                                let _ = sender.send(Err(error)).await;
                                return;
                            }
                        };

                        let final_bytes = get_record_batch_memory_size(&batch) as u64;
                        let Some(permit) = acquire_byte_permit(
                            &byte_budget,
                            max_in_flight_bytes,
                            final_bytes,
                            &mut tasks,
                            &table_ingestor,
                            &sender,
                            &ct,
                        )
                        .await
                        else {
                            return;
                        };

                        let write = table_ingestor.write(batch);
                        tasks.spawn(
                            async move {
                                let _permit = permit;
                                (request_id, write.await)
                            }
                            .instrument(
                                debug_span!(
                                    "write_batch",
                                    request_id,
                                    batch.incoming_size_bytes = incoming_bytes,
                                    batch.final_size_bytes = final_bytes
                                )
                                .or_current(),
                            ),
                        );
                    }
                    DecodedPayload::None => {
                        let _ = sender
                            .send(Err(Status::invalid_argument("record batch is required")))
                            .await;
                        return;
                    }
                },
                Some(Err(err)) => {
                    warn!(error = ?err, "received invalid arrow flight data");

                    let _ = sender
                        .send(Err(Status::invalid_argument("invalid Arrow Flight data")))
                        .await;
                    return;
                }
                None => input_done = true,
            },
            result = tasks.join_next(), if !tasks.is_empty() => {
                if !handle_task_result(result, &table_ingestor, &sender).await {
                    return;
                }
            },
        }
    }
}

async fn acquire_byte_permit(
    byte_budget: &Arc<Semaphore>,
    max_in_flight_bytes: u64,
    final_bytes: u64,
    tasks: &mut JoinSet<WriteTaskOutput>,
    table_ingestor: &TableIngestor,
    sender: &mpsc::Sender<Result<PutResult, Status>>,
    ct: &CancellationToken,
) -> Option<OwnedSemaphorePermit> {
    let permits = if final_bytes <= max_in_flight_bytes {
        u32::try_from(final_bytes).ok()
    } else {
        None
    };
    let Some(permits) = permits else {
        let _ = sender
            .send(Err(Status::resource_exhausted(
                "per-stream ingestion memory limit exceeded",
            )))
            .await;
        return None;
    };

    let acquire = Arc::clone(byte_budget).acquire_many_owned(permits);
    tokio::pin!(acquire);

    loop {
        tokio::select! {
            _ = ct.cancelled() => return None,
            permit = &mut acquire => return permit.ok(),
            result = tasks.join_next(), if !tasks.is_empty() => {
                if !handle_task_result(result, table_ingestor, sender).await {
                    return None;
                }
            }
        }
    }
}

async fn handle_task_result(
    result: Option<Result<WriteTaskOutput, tokio::task::JoinError>>,
    table_ingestor: &TableIngestor,
    sender: &mpsc::Sender<Result<PutResult, Status>>,
) -> bool {
    let request_id = match result {
        Some(Ok((request_id, Ok(())))) => request_id,
        Some(Ok((_, Err(error)))) => {
            let _ = sender.send(Err(write_status(error))).await;
            return false;
        }
        Some(Err(_)) => {
            let _ = sender
                .send(Err(Status::internal("ingestion task failed")))
                .await;
            return false;
        }
        None => return true,
    };

    let response = match acknowledgement(request_id) {
        Ok(response) => response,
        Err(error) => {
            let _ = sender.send(Err(error)).await;
            return false;
        }
    };

    if sender.send(Ok(response)).await.is_err() {
        return false;
    }

    debug!(
        catalog.id = %table_ingestor.catalog_id(),
        table.ident = %table_ingestor.table_ident(),
        request_id,
        "ingestion response sent"
    );

    true
}

fn write_status(error: WriteError) -> Status {
    match error {
        WriteError::InvalidSchema => Status::invalid_argument(error.to_string()),
        WriteError::EmptyBatch => Status::invalid_argument(error.to_string()),
        WriteError::Fenced => Status::failed_precondition(error.to_string()),
        WriteError::Write | WriteError::Flush => Status::internal(error.to_string()),
        _ => Status::internal("failed to write record batch"),
    }
}

fn ingestion_status(error: IngestionError) -> Status {
    match error {
        IngestionError::TableNotFound(_) => Status::not_found("table not found"),
        IngestionError::Metadata(se_metadata_client::Error::CatalogNotFound) => {
            Status::not_found("catalog not found")
        }
        IngestionError::TableUnavailable(_) => {
            Status::failed_precondition("table is not accepting writes")
        }
        _ => Status::internal("failed to create table ingestor"),
    }
}

fn parse_schema_metadata(message: DecodedFlightData) -> Result<SchemaMetadata, Status> {
    if !matches!(message.payload, DecodedPayload::Schema(_)) {
        return Err(Status::invalid_argument(
            "first message must be a schema message",
        ));
    }

    let metadata: SchemaMetadata = serde_json::from_slice(&message.inner.app_metadata)
        .map_err(|_| Status::invalid_argument("invalid schema app metadata"))?;
    if metadata.request_id != 0 {
        return Err(Status::invalid_argument("schema request_id must be zero"));
    }

    Ok(metadata)
}

fn parse_request_metadata(message: &FlightData) -> Result<u64, Status> {
    let metadata: RequestMetadata = serde_json::from_slice(&message.app_metadata)
        .map_err(|_| Status::invalid_argument("invalid app metadata"))?;
    if metadata.request_id == 0 {
        return Err(Status::invalid_argument(
            "request_id zero is reserved for the schema message",
        ));
    }
    Ok(metadata.request_id)
}

fn acknowledgement(request_id: u64) -> Result<PutResult, Status> {
    let app_metadata = serde_json::to_vec(&AckMetadata { request_id })
        .map_err(|_| Status::internal("failed to serialize acknowledgement"))?
        .into();

    Ok(PutResult { app_metadata })
}

impl StreamAdapter {
    fn new(source_schema: SchemaRef, table_schema: SchemaRef) -> Result<Self, Status> {
        for field in source_schema.fields() {
            table_schema.field_with_name(field.name()).map_err(|_| {
                Status::invalid_argument(format!(
                    "invalid source schema: missing {} field",
                    field.name()
                ))
            })?;
        }

        let adapter = BatchAdapterFactory::new(table_schema.clone())
            .make_adapter(&source_schema)
            .map_err(|_| {
                Status::invalid_argument("invalid source schema: failed to create adapter")
            })?;

        Ok(Self {
            source_schema,
            table_schema,
            adapter,
        })
    }

    fn adapt_batch(&self, batch: &RecordBatch) -> Result<RecordBatch, Status> {
        if batch.schema() != self.source_schema {
            return Err(Status::invalid_argument("invalid record batch schema"));
        }
        let adapted = self
            .adapter
            .adapt_batch(batch)
            .map_err(|_| Status::invalid_argument("invalid record batch schema"))?;
        RecordBatch::try_new(self.table_schema.clone(), adapted.columns().to_vec())
            .map_err(|_| Status::invalid_argument("invalid record batch schema"))
    }
}
