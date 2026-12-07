//! Storage Engine ingestion pipeline.

use std::{
    collections::HashMap,
    future::Future,
    sync::{
        Arc, RwLock as StdRwLock, Weak,
        atomic::{AtomicBool, AtomicI64, Ordering},
    },
    time::Duration,
};

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use chrono::{DateTime, TimeDelta, Utc};
use datafusion_common::utils::memory::get_record_batch_memory_size;
use iceberg::{NamespaceIdent, TableIdent, arrow::schema_to_arrow_schema, spec::TableMetadata};
use object_store::ObjectStore;
use se_common::{clock::SystemClock, rand::SeRand};
use se_metadata::CatalogId;
use se_metadata_client::{MetadataClient, WalClient};
pub use se_wal::Error as WalError;
use se_wal::{CompressionType, Producer, ProducerOptions};
use tokio::sync::{Mutex, RwLock};
use tracing::{Span, debug, instrument};
use uuid::Uuid;

pub const DEFAULT_SCHEMA_CACHE_TTL: Duration = Duration::from_secs(60);

const MISMATCH_REFRESH_COOLDOWN: TimeDelta = TimeDelta::seconds(1);
const TRANSIENT_REFRESH_RETRY_DELAY: TimeDelta = TimeDelta::seconds(5);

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

type TableSlots = HashMap<(CatalogId, TableIdent), Arc<TableSlot>>;

struct IngestorState {
    metadata: Arc<dyn MetadataClient>,
    object_store: Arc<dyn ObjectStore>,
    clock: Arc<dyn SystemClock>,
    rng: Arc<SeRand>,
    ttl: TimeDelta,
    closed: AtomicBool,
    tables: RwLock<Option<TableSlots>>,
}

#[derive(Default)]
struct TableSlot {
    state: Mutex<Option<Arc<TableState>>>,
}

struct TableState {
    ingestor: Weak<IngestorState>,
    catalog: CatalogId,
    table_ident: TableIdent,
    table_uuid: Uuid,
    clock: Arc<dyn SystemClock>,
    fenced: AtomicBool,
    refresh_lock: Mutex<RefreshTracker>,
    generation: StdRwLock<Arc<SchemaGeneration>>,
}

#[derive(Default)]
struct RefreshTracker {
    last_unchanged_mismatch_at: Option<DateTime<Utc>>,
}

struct SchemaGeneration {
    current_schema_id: i32,
    table_schema: SchemaRef,
    expires_at_ms: AtomicI64,
    producer: RwLock<Option<Producer>>,
}

impl Ingestor {
    /// Creates an ingestor using the metadata service and shared object storage.
    pub fn new(
        metadata: Arc<dyn MetadataClient>,
        object_store: Arc<dyn ObjectStore>,
        rng: Arc<SeRand>,
        clock: Arc<dyn SystemClock>,
    ) -> Self {
        Self::with_schema_ttl(metadata, object_store, DEFAULT_SCHEMA_CACHE_TTL, rng, clock)
    }

    /// Creates an ingestor with a custom schema cache TTL.
    pub fn with_schema_ttl(
        metadata: Arc<dyn MetadataClient>,
        object_store: Arc<dyn ObjectStore>,
        schema_ttl: Duration,
        rng: Arc<SeRand>,
        clock: Arc<dyn SystemClock>,
    ) -> Self {
        Self {
            inner: Arc::new(IngestorState {
                metadata,
                object_store,
                clock,
                rng,
                ttl: TimeDelta::from_std(schema_ttl).unwrap_or(TimeDelta::MAX),
                closed: AtomicBool::new(false),
                tables: RwLock::new(Some(HashMap::new())),
            }),
        }
    }

    /// Creates or reuses an ingestor for an existing table, refreshing its schema when expired.
    #[instrument(skip_all, fields(catalog.id = %catalog, table.ident), err)]
    pub async fn for_table(
        &self,
        catalog: CatalogId,
        namespace: NamespaceIdent,
        table_name: String,
    ) -> Result<TableIngestor> {
        let table_ident = TableIdent::new(namespace, table_name);
        Span::current().record("table.ident", tracing::field::display(&table_ident));

        self.resolve_table_slot(catalog, table_ident, false).await
    }

    /// Re-resolves table metadata immediately and updates or replaces the cached table ingestor.
    #[instrument(skip_all, fields(catalog.id = %catalog, table.ident), err)]
    pub async fn refresh_table(
        &self,
        catalog: CatalogId,
        namespace: NamespaceIdent,
        table_name: String,
    ) -> Result<TableIngestor> {
        let table_ident = TableIdent::new(namespace, table_name);
        Span::current().record("table.ident", tracing::field::display(&table_ident));

        self.resolve_table_slot(catalog, table_ident, true).await
    }

    /// Stops accepting tables and writes, then flushes and closes every initialized producer.
    pub async fn close(&self) -> Result<()> {
        self.inner.closed.store(true, Ordering::Release);
        let Some(slots) = self.inner.tables.write().await.take() else {
            return Ok(());
        };

        let mut first_error = None;
        for ((catalog, table), slot) in slots {
            let mut slot_guard = slot.state.lock().await;
            let Some(state) = slot_guard.take() else {
                continue;
            };
            let _refresh_guard = state.refresh_lock.lock().await;
            let generation = state.current_generation();
            let Some(producer) = generation.producer.write().await.take() else {
                continue;
            };

            debug!(catalog.id = %catalog, table.ident = %table, "closing ingestion producer");
            if let Err(error) = producer.close().await {
                first_error.get_or_insert(error);
            }
        }

        first_error.map_or(Ok(()), |error| Err(Error::Wal(error)))
    }

    async fn resolve_table_slot(
        &self,
        catalog: CatalogId,
        table_ident: TableIdent,
        force: bool,
    ) -> Result<TableIngestor> {
        let slot = {
            let mut tables = self.inner.tables.write().await;
            if self.inner.is_closed() {
                return Err(Error::Closed);
            }
            tables
                .as_mut()
                .ok_or(Error::Closed)?
                .entry((catalog.clone(), table_ident.clone()))
                .or_insert_with(|| Arc::new(TableSlot::default()))
                .clone()
        };

        let mut slot_guard = slot.state.lock().await;
        if self.inner.is_closed() {
            return Err(Error::Closed);
        }

        if !force
            && let Some(existing) = slot_guard.as_ref()
            && !existing.is_fenced()
            && !existing.is_expired_at(self.inner.clock.now())
        {
            return Ok(TableIngestor {
                state: existing.clone(),
            });
        }

        let metadata = match self.inner.resolve_metadata(&catalog, &table_ident).await {
            Ok(metadata) => metadata,
            Err(error) => {
                if matches!(error, Error::TableNotFound(_) | Error::TableUnavailable(_)) {
                    if let Some(old) = slot_guard.take() {
                        old.fence_and_close().await;
                    }
                    self.inner
                        .remove_slot_if_same(&catalog, &table_ident, &slot)
                        .await;
                }
                return Err(error);
            }
        };

        if self.inner.is_closed() {
            return Err(Error::Closed);
        }

        if let Some(existing) = slot_guard.as_ref()
            && !existing.is_fenced()
            && existing.table_uuid == metadata.uuid()
        {
            match existing.apply_resolved(&self.inner, &metadata, force).await {
                Ok(_) => {
                    return Ok(TableIngestor {
                        state: existing.clone(),
                    });
                }
                Err(Error::Wal(se_wal::Error::Fenced)) => {
                    let old = slot_guard.take();
                    if let Some(old) = old {
                        old.fence_and_close().await;
                    }
                }
                Err(error) => return Err(error),
            }
        }

        if let Some(old) = slot_guard.take() {
            old.fence_and_close().await;
        }

        if self.inner.is_closed() {
            return Err(Error::Closed);
        }

        let state = self
            .inner
            .build_table_state(catalog, table_ident, &metadata)?;
        *slot_guard = Some(state.clone());

        Ok(TableIngestor { state })
    }
}

impl std::fmt::Debug for Ingestor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Ingestor").finish_non_exhaustive()
    }
}

impl std::fmt::Debug for TableIngestor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let generation = self.state.current_generation();
        f.debug_struct("TableIngestor")
            .field("current_schema_id", &generation.current_schema_id)
            .field("table_schema", &generation.table_schema)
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

    /// Returns the latest resolved Iceberg schema ID for this table.
    pub fn current_schema_id(&self) -> i32 {
        self.state.current_generation().current_schema_id
    }

    /// Returns the latest resolved Arrow table schema used to validate and write batches.
    pub fn table_schema(&self) -> SchemaRef {
        self.state.current_generation().table_schema.clone()
    }

    /// Returns whether the cached table schema has reached its refresh TTL.
    pub fn is_expired(&self) -> bool {
        self.state.is_expired_at(self.state.clock.now())
    }

    /// Re-resolves table metadata from the metadata service, rotating the producer if the schema evolved.
    pub async fn refresh(&self) -> Result<()> {
        let ingestor = self.state.ingestor.upgrade().ok_or(Error::Closed)?;
        if ingestor.is_closed() {
            return Err(Error::Closed);
        }
        if self.state.is_fenced() {
            return Err(Error::TableUnavailable(self.state.table_ident.clone()));
        }

        let metadata = match ingestor
            .resolve_metadata(&self.state.catalog, &self.state.table_ident)
            .await
        {
            Ok(metadata) => metadata,
            Err(error @ (Error::TableNotFound(_) | Error::TableUnavailable(_))) => {
                self.state.evict().await;
                return Err(error);
            }
            Err(error) => return Err(error),
        };

        if metadata.uuid() != self.state.table_uuid {
            self.state.evict().await;
            return Err(Error::TableUnavailable(self.state.table_ident.clone()));
        }

        match self.state.apply_resolved(&ingestor, &metadata, true).await {
            Ok(_) => Ok(()),
            Err(Error::Wal(se_wal::Error::Fenced)) => {
                self.state.evict().await;
                Err(Error::TableUnavailable(self.state.table_ident.clone()))
            }
            Err(error) => Err(error),
        }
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

            if state.is_fenced() {
                return Err(WriteError::Fenced);
            }

            let mut handle = loop {
                let generation = state.current_generation();
                let now = state.clock.now();

                let generation = if generation.is_expired(now) {
                    state
                        .refresh_for_write(false, batch.schema() == generation.table_schema)
                        .await?;
                    state.current_generation()
                } else {
                    generation
                };

                let generation = if batch.schema() != generation.table_schema {
                    state.refresh_for_write(true, false).await?;
                    let updated = state.current_generation();
                    if batch.schema() != updated.table_schema {
                        return Err(WriteError::InvalidSchema);
                    }
                    updated
                } else {
                    generation
                };

                let producer_guard = generation.producer.read().await;
                let Some(producer) = producer_guard.as_ref() else {
                    if state.is_fenced() {
                        return Err(WriteError::Fenced);
                    }
                    if !Arc::ptr_eq(&generation, &state.current_generation()) {
                        drop(producer_guard);
                        continue;
                    }
                    return Err(WriteError::Write);
                };

                break producer.produce(batch).await.map_err(|_| {
                    if state.is_fenced() {
                        WriteError::Fenced
                    } else {
                        WriteError::Write
                    }
                })?;
            };

            match handle.watcher.await_durable().await {
                Ok(()) => {}
                Err(se_wal::Error::Fenced) => {
                    state.evict().await;
                    return Err(WriteError::Fenced);
                }
                Err(se_wal::Error::Closed) if state.is_fenced() => {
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

impl IngestorState {
    fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    fn expires_at(&self, now: DateTime<Utc>) -> DateTime<Utc> {
        now + self.ttl
    }

    async fn resolve_metadata(
        &self,
        catalog: &CatalogId,
        table_ident: &TableIdent,
    ) -> Result<TableMetadata> {
        self.metadata
            .resolve_table(catalog, table_ident)
            .await
            .map_err(|error| match error {
                se_metadata_client::Error::TableNotFound(table) => Error::TableNotFound(table),
                se_metadata_client::Error::TableUnavailable(table) => {
                    Error::TableUnavailable(table)
                }
                error => Error::Metadata(error),
            })
    }

    fn new_producer(
        &self,
        catalog: &CatalogId,
        table_ident: &TableIdent,
        table_uuid: Uuid,
        table_schema: SchemaRef,
        schema_id: i32,
    ) -> Result<Producer> {
        debug!(table.uuid = %table_uuid, schema_id, "creating table producer");

        Ok(Producer::new(
            ProducerOptions {
                data_path_prefix: format!("/catalogs/{catalog}/tables/{table_uuid}/wal"),
                batch_compression: CompressionType::Zstd,
                ..ProducerOptions::default()
            },
            catalog.clone(),
            table_uuid,
            self.object_store.clone(),
            Arc::new(WalClient::new(
                self.metadata.clone(),
                catalog.clone(),
                table_uuid,
                table_ident.clone(),
            )),
            table_schema,
            schema_id,
            self.rng.clone(),
            self.clock.clone(),
        )?)
    }

    fn build_table_state(
        self: &Arc<Self>,
        catalog: CatalogId,
        table_ident: TableIdent,
        metadata: &TableMetadata,
    ) -> Result<Arc<TableState>> {
        let current_schema_id = metadata.current_schema_id();
        let table_schema = Arc::new(schema_to_arrow_schema(metadata.current_schema())?);
        let table_uuid = metadata.uuid();
        let producer = self.new_producer(
            &catalog,
            &table_ident,
            table_uuid,
            table_schema.clone(),
            current_schema_id,
        )?;
        let expires_at = self.expires_at(self.clock.now());

        Ok(Arc::new(TableState {
            ingestor: Arc::downgrade(self),
            catalog,
            table_ident,
            table_uuid,
            clock: self.clock.clone(),
            fenced: AtomicBool::new(false),
            refresh_lock: Mutex::new(RefreshTracker::default()),
            generation: StdRwLock::new(Arc::new(SchemaGeneration {
                current_schema_id,
                table_schema,
                expires_at_ms: AtomicI64::new(expires_at.timestamp_millis()),
                producer: RwLock::new(Some(producer)),
            })),
        }))
    }

    async fn remove_slot_if_same(
        &self,
        catalog: &CatalogId,
        table_ident: &TableIdent,
        expected: &Arc<TableSlot>,
    ) {
        let mut tables = self.tables.write().await;
        if let Some(slots) = tables.as_mut() {
            let key = (catalog.clone(), table_ident.clone());
            if slots
                .get(&key)
                .is_some_and(|current| Arc::ptr_eq(current, expected))
            {
                slots.remove(&key);
            }
        }
    }
}

impl TableState {
    fn is_fenced(&self) -> bool {
        self.fenced.load(Ordering::Acquire)
    }

    fn current_generation(&self) -> Arc<SchemaGeneration> {
        // PANIC: generation RwLock only guards Arc pointer clones and swaps.
        self.generation
            .read()
            .expect("schema generation lock")
            .clone()
    }

    fn is_expired_at(&self, now: DateTime<Utc>) -> bool {
        self.current_generation().is_expired(now)
    }

    async fn apply_resolved(
        &self,
        ingestor: &Arc<IngestorState>,
        metadata: &TableMetadata,
        clear_cooldown: bool,
    ) -> Result<bool> {
        let mut tracker = self.refresh_lock.lock().await;
        self.apply_resolved_locked(&mut tracker, ingestor, metadata, clear_cooldown)
            .await
    }

    async fn apply_resolved_locked(
        &self,
        tracker: &mut RefreshTracker,
        ingestor: &Arc<IngestorState>,
        metadata: &TableMetadata,
        clear_cooldown: bool,
    ) -> Result<bool> {
        if ingestor.is_closed() {
            return Err(Error::Closed);
        }
        if self.is_fenced() {
            return Err(Error::TableUnavailable(self.table_ident.clone()));
        }

        let current = self.current_generation();
        let next_schema_id = metadata.current_schema_id();
        let now = ingestor.clock.now();
        let expires_at = ingestor.expires_at(now);

        if current.current_schema_id == next_schema_id {
            current.extend_expiration(expires_at);
            if clear_cooldown {
                tracker.last_unchanged_mismatch_at = None;
            }
            return Ok(false);
        }

        let next_schema = Arc::new(schema_to_arrow_schema(metadata.current_schema())?);
        let next_producer = ingestor.new_producer(
            &self.catalog,
            &self.table_ident,
            self.table_uuid,
            next_schema.clone(),
            next_schema_id,
        )?;
        let next_generation = Arc::new(SchemaGeneration {
            current_schema_id: next_schema_id,
            table_schema: next_schema,
            expires_at_ms: AtomicI64::new(expires_at.timestamp_millis()),
            producer: RwLock::new(Some(next_producer)),
        });

        let mut old_producer_guard = current.producer.write().await;
        if let Some(old_producer) = old_producer_guard.as_ref() {
            debug!(
                catalog.id = %self.catalog,
                table.ident = %self.table_ident,
                old_schema_id = current.current_schema_id,
                new_schema_id = next_schema_id,
                "rotating ingestion producer for evolved schema"
            );
            if let Err(se_wal::Error::Fenced) = old_producer.flush().await {
                if let Some(aborted) = next_generation.producer.write().await.take() {
                    let _ = aborted.close().await;
                }
                return Err(Error::Wal(se_wal::Error::Fenced));
            }
        }

        let old_producer = old_producer_guard.take();
        {
            // PANIC: generation RwLock only guards Arc pointer swaps.
            *self.generation.write().expect("schema generation lock") = next_generation;
        }
        tracker.last_unchanged_mismatch_at = None;
        drop(old_producer_guard);

        if let Some(old_producer) = old_producer
            && let Err(se_wal::Error::Fenced) = old_producer.close().await
        {
            return Err(Error::Wal(se_wal::Error::Fenced));
        }

        Ok(true)
    }

    async fn refresh_for_write(
        self: &Arc<Self>,
        on_mismatch: bool,
        allow_transient_error: bool,
    ) -> Result<(), WriteError> {
        let state = Arc::clone(self);
        tokio::spawn(async move {
            state
                .refresh_for_write_inner(on_mismatch, allow_transient_error)
                .await
        })
        .await
        .map_err(|_| WriteError::Write)?
    }

    async fn refresh_for_write_inner(
        self: &Arc<Self>,
        on_mismatch: bool,
        allow_transient_error: bool,
    ) -> Result<(), WriteError> {
        let Some(ingestor) = self.ingestor.upgrade() else {
            return Ok(());
        };
        if ingestor.is_closed() {
            return Ok(());
        }

        let before = self.current_generation();
        let outcome = {
            let mut tracker = self.refresh_lock.lock().await;
            if ingestor.is_closed() {
                return Ok(());
            }
            if self.is_fenced() {
                return Err(WriteError::Fenced);
            }

            let now = self.clock.now();
            let after = self.current_generation();

            if !on_mismatch && !after.is_expired(now) {
                return Ok(());
            }
            if on_mismatch && after.current_schema_id != before.current_schema_id {
                return Ok(());
            }
            if on_mismatch
                && tracker
                    .last_unchanged_mismatch_at
                    .is_some_and(|last| now < last + MISMATCH_REFRESH_COOLDOWN)
            {
                return Ok(());
            }

            match ingestor
                .resolve_metadata(&self.catalog, &self.table_ident)
                .await
            {
                Ok(metadata) if metadata.uuid() != self.table_uuid => None,
                Ok(metadata) => match self
                    .apply_resolved_locked(&mut tracker, &ingestor, &metadata, false)
                    .await
                {
                    Ok(changed) => {
                        if on_mismatch && !changed {
                            tracker.last_unchanged_mismatch_at = Some(self.clock.now());
                        }
                        Some(Ok(()))
                    }
                    Err(Error::Wal(se_wal::Error::Fenced)) => None,
                    Err(_) => Some(Err(WriteError::Write)),
                },
                Err(Error::TableNotFound(_) | Error::TableUnavailable(_)) => None,
                Err(Error::Metadata(_)) if allow_transient_error => {
                    self.current_generation()
                        .extend_expiration(self.clock.now() + TRANSIENT_REFRESH_RETRY_DELAY);
                    Some(Ok(()))
                }
                Err(_) => Some(Err(if on_mismatch {
                    WriteError::InvalidSchema
                } else {
                    WriteError::Write
                })),
            }
        };

        match outcome {
            Some(result) => result,
            None => {
                self.evict().await;
                Err(WriteError::Fenced)
            }
        }
    }

    async fn fence_and_close(&self) {
        self.fenced.store(true, Ordering::Release);
        let _refresh_guard = self.refresh_lock.lock().await;
        let producer = self.current_generation().producer.write().await.take();
        if let Some(producer) = producer {
            debug!(
                catalog.id = %self.catalog,
                table.ident = %self.table_ident,
                "closing superseded ingestion producer"
            );
            let _ = producer.close().await;
        }
    }

    async fn evict(self: &Arc<Self>) {
        self.fenced.store(true, Ordering::Release);

        if let Some(ingestor) = self.ingestor.upgrade() {
            let slot = {
                let tables = ingestor.tables.read().await;
                tables
                    .as_ref()
                    .and_then(|slots| slots.get(&(self.catalog.clone(), self.table_ident.clone())))
                    .cloned()
            };

            if let Some(slot) = slot {
                let mut slot_guard = slot.state.lock().await;
                if slot_guard
                    .as_ref()
                    .is_some_and(|current| Arc::ptr_eq(current, self))
                {
                    slot_guard.take();
                    ingestor
                        .remove_slot_if_same(&self.catalog, &self.table_ident, &slot)
                        .await;
                }
            }
        }

        let _refresh_guard = self.refresh_lock.lock().await;
        let producer = self.current_generation().producer.write().await.take();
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

impl SchemaGeneration {
    fn is_expired(&self, now: DateTime<Utc>) -> bool {
        now.timestamp_millis() >= self.expires_at_ms.load(Ordering::Acquire)
    }

    fn extend_expiration(&self, candidate: DateTime<Utc>) {
        self.expires_at_ms
            .fetch_max(candidate.timestamp_millis(), Ordering::AcqRel);
    }
}
