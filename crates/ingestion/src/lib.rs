//! Storage Engine ingestion pipeline.

use std::{
    collections::HashMap,
    future::Future,
    sync::{
        Arc, Weak,
        atomic::{AtomicBool, Ordering},
    },
};

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use datafusion_common::utils::memory::get_record_batch_memory_size;
use iceberg::{NamespaceIdent, TableIdent, arrow::schema_to_arrow_schema};
use object_store::ObjectStore;
use se_common::{clock::SystemClock, rand::SeRand};
use se_metadata::CatalogId;
use se_metadata_client::{MetadataClient, WalClient};
pub use se_wal::Error as WalError;
use se_wal::{Producer, ProducerOptions};
use tokio::sync::{OnceCell, RwLock};
use tracing::{Span, debug, instrument};

#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    #[error("ingestor is closed")]
    Closed,

    #[error("table not found: {0}")]
    TableNotFound(TableIdent),

    #[error("table is unavailable for ingestion: {0}")]
    TableUnavailable(TableIdent),

    #[error("table metadata error: {0}")]
    TableMetadata(#[from] iceberg::Error),

    #[error("metadata service error: {0}")]
    Metadata(#[from] se_metadata_client::Error),

    #[error("WAL error: {0}")]
    Wal(#[from] se_wal::Error),
}

#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum WriteError {
    #[error("invalid record batch schema")]
    InvalidSchema,

    #[error("record batch is empty")]
    EmptyBatch,

    #[error("table is no longer accepting writes")]
    Fenced,

    #[error("failed to write record batch")]
    Write,

    #[error("failed to flush record batch")]
    Flush,
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

#[derive(Clone)]
pub struct Ingestor {
    inner: Arc<IngestorState>,
}

#[derive(Clone)]
pub struct TableIngestor {
    state: Arc<TableState>,
}

type TableSlot = OnceCell<Arc<TableState>>;
type TableSlots = HashMap<(CatalogId, TableIdent), Arc<TableSlot>>;

struct IngestorState {
    metadata: Arc<dyn MetadataClient>,
    object_store: Arc<dyn ObjectStore>,
    clock: Arc<dyn SystemClock>,
    rng: Arc<SeRand>,
    tables: RwLock<Option<TableSlots>>,
}

struct TableState {
    ingestor: Weak<IngestorState>,
    producer: RwLock<Option<Producer>>,
    fenced: AtomicBool,
    current_schema_id: i32,
    table_schema: SchemaRef,
    catalog: CatalogId,
    table_ident: TableIdent,
    clock: Arc<dyn SystemClock>,
}

impl Ingestor {
    /// Creates an ingestor using the metadata service and shared object storage.
    pub fn new(
        metadata: Arc<dyn MetadataClient>,
        object_store: Arc<dyn ObjectStore>,
        rng: Arc<SeRand>,
        clock: Arc<dyn SystemClock>,
    ) -> Self {
        Self {
            inner: Arc::new(IngestorState {
                metadata,
                object_store,
                clock,
                rng,
                tables: RwLock::new(Some(HashMap::new())),
            }),
        }
    }

    /// Creates or reuses an ingestor for an existing table with a fixed schema.
    #[instrument(skip_all, fields(catalog.id = %catalog, table.ident), err)]
    pub async fn for_table(
        &self,
        catalog: CatalogId,
        namespace: NamespaceIdent,
        table_name: String,
    ) -> Result<TableIngestor> {
        let table_ident = TableIdent::new(namespace, table_name);
        Span::current().record("table.ident", tracing::field::display(&table_ident));

        let cell = {
            let mut tables = self.inner.tables.write().await;
            tables
                .as_mut()
                .ok_or(Error::Closed)?
                .entry((catalog.clone(), table_ident.clone()))
                .or_insert_with(|| Arc::new(OnceCell::new()))
                .clone()
        };

        // Keep close from collecting slots until any in-progress initialization finishes.
        let tables = self.inner.tables.read().await;
        if tables.is_none() {
            return Err(Error::Closed);
        }

        let state = cell
            .get_or_try_init(|| self.init_table(catalog, table_ident))
            .await?
            .clone();

        Ok(TableIngestor { state })
    }

    /// Stops accepting tables and writes, then flushes and closes every initialized producer.
    pub async fn close(&self) -> Result<()> {
        let Some(slots) = self.inner.tables.write().await.take() else {
            return Ok(());
        };

        let mut first_error = None;
        for ((catalog, table), slot) in slots {
            let Some(state) = slot.get() else {
                continue;
            };
            let Some(producer) = state.producer.write().await.take() else {
                continue;
            };

            tracing::debug!(catalog.id = %catalog, table.ident = %table, "closing ingestion producer");
            if let Err(error) = producer.close().await {
                first_error.get_or_insert(error);
            }
        }

        first_error.map_or(Ok(()), |error| Err(Error::Wal(error)))
    }

    async fn init_table(
        &self,
        catalog: CatalogId,
        table_ident: TableIdent,
    ) -> Result<Arc<TableState>> {
        let metadata = self
            .inner
            .metadata
            .resolve_table(&catalog, &table_ident)
            .await
            .map_err(|error| match error {
                se_metadata_client::Error::TableNotFound(table) => Error::TableNotFound(table),
                se_metadata_client::Error::TableUnavailable(table) => {
                    Error::TableUnavailable(table)
                }
                error => Error::Metadata(error),
            })?;

        let current_schema_id = metadata.current_schema_id();
        let table_schema = Arc::new(schema_to_arrow_schema(metadata.current_schema())?);
        let table_uuid = metadata.uuid();

        debug!(table.uuid = %table_uuid, "creating table producer");

        let producer = Producer::new(
            ProducerOptions {
                data_path_prefix: format!("/catalogs/{catalog}/tables/{table_uuid}/wal"),
                ..ProducerOptions::default()
            },
            catalog.clone(),
            table_uuid,
            self.inner.object_store.clone(),
            Arc::new(WalClient::new(
                self.inner.metadata.clone(),
                catalog.clone(),
                table_uuid,
                table_ident.clone(),
            )),
            table_schema.clone(),
            current_schema_id,
            self.inner.rng.clone(),
            self.inner.clock.clone(),
        )?;

        Ok(Arc::new(TableState {
            ingestor: Arc::downgrade(&self.inner),
            producer: RwLock::new(Some(producer)),
            fenced: AtomicBool::new(false),
            current_schema_id,
            table_schema,
            catalog,
            table_ident,
            clock: self.inner.clock.clone(),
        }))
    }
}

impl std::fmt::Debug for Ingestor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Ingestor").finish_non_exhaustive()
    }
}

impl std::fmt::Debug for TableIngestor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TableIngestor")
            .field("current_schema_id", &self.state.current_schema_id)
            .field("table_schema", &self.state.table_schema)
            .finish()
    }
}

impl TableIngestor {
    /// Returns the catalog containing this table.
    pub fn catalog_id(&self) -> &CatalogId {
        &self.state.catalog
    }

    /// Returns the identifier of the table receiving writes.
    pub fn table_ident(&self) -> &TableIdent {
        &self.state.table_ident
    }

    /// Returns the schema ID captured when this table's producer was initialized.
    pub fn current_schema_id(&self) -> i32 {
        self.state.current_schema_id
    }

    /// Returns the Iceberg table schema used to validate stream fields and write batches.
    pub fn table_schema(&self) -> SchemaRef {
        self.state.table_schema.clone()
    }

    /// Writes a batch, recording its size and latency until WAL durability is confirmed.
    #[instrument(
        name = "table_ingestor.write",
        skip_all,
        fields(catalog.id, table.ident, batch.size_bytes, batch.size_rows, batch.durable_latency_ms)
    )]
    pub fn write(
        &self,
        batch: RecordBatch,
    ) -> impl Future<Output = Result<(), WriteError>> + Send + 'static {
        let state = Arc::clone(&self.state);

        async move {
            let started = state.clock.now();

            Span::current()
                .record("catalog.id", tracing::field::display(&state.catalog))
                .record("table.ident", tracing::field::display(&state.table_ident))
                .record("batch.size_bytes", get_record_batch_memory_size(&batch))
                .record("batch.size_rows", batch.num_rows());

            if batch.num_rows() == 0 {
                return Err(WriteError::EmptyBatch);
            }

            if batch.schema() != state.table_schema {
                return Err(WriteError::InvalidSchema);
            }

            let mut handle = {
                let producer = state.producer.read().await;
                let Some(producer) = producer.as_ref() else {
                    return Err(if state.fenced.load(Ordering::Acquire) {
                        WriteError::Fenced
                    } else {
                        WriteError::Write
                    });
                };

                producer.produce(batch).await.map_err(|_| {
                    if state.fenced.load(Ordering::Acquire) {
                        WriteError::Fenced
                    } else {
                        WriteError::Write
                    }
                })?
            };

            match handle.watcher.await_durable().await {
                Ok(()) => {}
                Err(se_wal::Error::Fenced) => {
                    state.evict().await;
                    return Err(WriteError::Fenced);
                }
                Err(se_wal::Error::Closed) if state.fenced.load(Ordering::Acquire) => {
                    return Err(WriteError::Fenced);
                }
                Err(_) => return Err(WriteError::Flush),
            }

            let latency = (state.clock.now() - started).to_std().unwrap_or_default();
            Span::current().record("batch.durable_latency_ms", latency.as_secs_f64() * 1000.0);

            Ok(())
        }
    }
}

impl TableState {
    async fn evict(self: &Arc<Self>) {
        self.fenced.store(true, Ordering::Release);

        if let Some(ingestor) = self.ingestor.upgrade() {
            let mut tables = ingestor.tables.write().await;
            if let Some(slots) = tables.as_mut() {
                let key = (self.catalog.clone(), self.table_ident.clone());
                if slots
                    .get(&key)
                    .and_then(|slot| slot.get())
                    .is_some_and(|current| Arc::ptr_eq(current, self))
                {
                    slots.remove(&key);
                }
            }
        }

        let producer = self.producer.write().await.take();
        if let Some(producer) = producer {
            debug!(
                catalog.id = %self.catalog,
                table.ident = %self.table_ident,
                "evicting fenced ingestion producer"
            );
            let _ = producer.close().await;
        }
    }
}
