//! Streaming and disk-spilling deduplication and Iceberg sorting via DataFusion execution plans.

use std::{
    any::Any,
    collections::VecDeque,
    fmt,
    sync::{Arc, Mutex},
};

use datafusion::{
    arrow::{
        array::{
            Array, ArrayRef, BinaryArray, BinaryBuilder, BooleanArray, BooleanBufferBuilder,
            RecordBatch, UInt64Array,
        },
        compute::{BatchCoalescer, SortOptions, filter_record_batch},
        datatypes::{DataType, Field, Schema as ArrowSchema, SchemaRef},
        row::{RowConverter, Rows, SortField},
    },
    error::{DataFusionError, Result as DfResult},
    execution::{
        SendableRecordBatchStream, TaskContext, memory_pool::FairSpillPool,
        runtime_env::RuntimeEnvBuilder,
    },
    physical_expr::{EquivalenceProperties, LexOrdering, PhysicalSortExpr, expressions::Column},
    physical_plan::{
        DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
        execution_plan::{Boundedness, EmissionType},
        sorts::sort::SortExec,
        stream::RecordBatchStreamAdapter,
        streaming::{PartitionStream, StreamingTableExec},
    },
    prelude::SessionConfig,
};
use futures::{StreamExt, stream};
use iceberg::{
    arrow::record_batch_projector::RecordBatchProjector,
    spec::{NullOrder, Schema, SortDirection, SortOrder},
    transform::{BoxedTransformFunction, create_transform_function},
};
use se_metadata_client::Heartbeat;
use tokio_util::sync::CancellationToken;

use crate::{
    Error, Result,
    read::{ErrorSlot, WalBatchStream},
    write::WRITE_BATCH_ROWS,
};

const DEFAULT_SORT_MEMORY_LIMIT_BYTES: usize = 128 * 1024 * 1024;
const MAX_COALESCE_BATCH_BYTES: usize = 8 * 1024 * 1024;
const PK_COL_NAME: &str = "__se_pk_bytes";
const SEQ_COL_NAME: &str = "__se_wal_row_seq";
const SORT_KEY_COL_NAME: &str = "__se_sort_key";

struct OneShotPartitionStream {
    schema: SchemaRef,
    stream: Mutex<Option<SendableRecordBatchStream>>,
}

struct DeduplicateExec {
    input: Arc<dyn ExecutionPlan>,
    pk_col_idx: usize,
    heartbeat: Heartbeat,
    error_slot: ErrorSlot,
    ct: CancellationToken,
    properties: Arc<PlanProperties>,
}

struct MapBatchesExec<F> {
    input: Arc<dyn ExecutionPlan>,
    schema: SchemaRef,
    mapper: Arc<F>,
    properties: Arc<PlanProperties>,
}

struct IcebergSortKeyEncoder {
    projector: RecordBatchProjector,
    transforms: Vec<BoxedTransformFunction>,
    options: Vec<SortOptions>,
    converter: Mutex<Option<RowConverter>>,
}

struct PkKeyEncoder {
    projector: RecordBatchProjector,
    converter: Option<Mutex<RowConverter>>,
}

/// Streams an append WAL range, sorting with disk-spill support when the table defines a sort order.
pub(crate) fn plan_append_stream(
    wal_stream: WalBatchStream,
    table_schema: &Schema,
    sort_order: &SortOrder,
    heartbeat: Heartbeat,
    ct: CancellationToken,
) -> Result<(SendableRecordBatchStream, ErrorSlot)> {
    let WalBatchStream {
        arrow_schema,
        stream,
        error_slot,
    } = wal_stream;

    if sort_order.is_unsorted() {
        let coalesced = coalesce_stream(arrow_schema, stream, heartbeat, error_slot.clone(), ct);
        return Ok((coalesced, error_slot));
    }

    let num_table_cols = arrow_schema.fields().len();
    let encoder = Arc::new(IcebergSortKeyEncoder::new(table_schema, sort_order)?);
    let sort_schema = append_fields(
        &arrow_schema,
        [Field::new(SORT_KEY_COL_NAME, DataType::Binary, false)],
    );
    let sort_col_idx = num_table_cols;

    let slot = error_slot.clone();
    let keyed_schema = sort_schema.clone();
    let keyed_stream = stream::try_unfold(
        (stream, 0_u64, encoder, slot),
        move |(mut input, mut next_seq, encoder, slot)| {
            let keyed_schema = keyed_schema.clone();
            async move {
                let Some(batch) = input.next().await else {
                    return Ok(None);
                };
                let batch = batch?;
                let rows = batch.num_rows();
                let seq_array = build_seq_array(next_seq, rows);
                next_seq += rows as u64;

                let sort_key = encoder
                    .encode_batch(batch.columns(), &seq_array)
                    .map_err(|err| slot.record(err))?;

                let mut cols = batch.columns().to_vec();
                cols.push(Arc::new(sort_key));
                let out = RecordBatch::try_new(keyed_schema, cols)?;
                Ok(Some((out, (input, next_seq, encoder, slot))))
            }
        },
    );

    let source = streaming_source(
        sort_schema,
        Box::pin(RecordBatchStreamAdapter::new(
            append_fields(
                &arrow_schema,
                [Field::new(SORT_KEY_COL_NAME, DataType::Binary, false)],
            ),
            keyed_stream,
        )),
    )?;
    let sort_exec = Arc::new(SortExec::new(
        single_binary_ordering(SORT_KEY_COL_NAME, sort_col_idx, false),
        source,
    ));
    let projected = Arc::new(MapBatchesExec::new(
        sort_exec,
        arrow_schema.clone(),
        move |batch: RecordBatch| {
            RecordBatch::try_new(
                arrow_schema.clone(),
                batch.columns()[..num_table_cols].to_vec(),
            )
            .map_err(DataFusionError::from)
        },
    ));

    let task_ctx = build_task_context(1)?;
    let sorted_stream = projected.execute(0, task_ctx)?;
    Ok((
        coalesce_stream(
            projected.schema(),
            sorted_stream,
            heartbeat,
            error_slot.clone(),
            ct,
        ),
        error_slot,
    ))
}

/// Streams deduplicated last-write-wins rows with trailing encoded primary-key bytes.
pub(crate) fn plan_upsert_stream(
    wal_stream: WalBatchStream,
    table_schema: &Schema,
    ids: &[i32],
    sort_order: &SortOrder,
    heartbeat: Heartbeat,
    ct: CancellationToken,
) -> Result<(SendableRecordBatchStream, ErrorSlot)> {
    let WalBatchStream {
        arrow_schema,
        stream,
        error_slot,
    } = wal_stream;

    let num_table_cols = arrow_schema.fields().len();
    let pk_col_idx = num_table_cols;
    let seq_col_idx = num_table_cols + 1;

    let stage1_schema = append_fields(
        &arrow_schema,
        [
            Field::new(PK_COL_NAME, DataType::Binary, false),
            Field::new(SEQ_COL_NAME, DataType::UInt64, false),
        ],
    );
    let output_schema = append_fields(
        &arrow_schema,
        [Field::new(PK_COL_NAME, DataType::Binary, false)],
    );

    let pk_encoder = Arc::new(Mutex::new(PkKeyEncoder::new(table_schema, ids)?));
    let slot = error_slot.clone();
    let s1_schema = stage1_schema.clone();
    let keyed_stream = stream::try_unfold(
        (stream, 0_u64, pk_encoder, slot),
        move |(mut input, mut next_seq, pk_encoder, slot)| {
            let s1_schema = s1_schema.clone();
            async move {
                let Some(batch) = input.next().await else {
                    return Ok(None);
                };
                let batch = batch?;
                let rows = batch.num_rows();
                let pk_array = {
                    // PANIC: PkKeyEncoder mutex is never poisoned across non-panicking conversion.
                    let mut guard = pk_encoder.lock().expect("pk encoder mutex");
                    guard.encode_batch(&batch).map_err(|err| slot.record(err))?
                };
                let seq_array = build_seq_array(next_seq, rows);
                next_seq += rows as u64;

                let mut cols = batch.columns().to_vec();
                cols.push(Arc::new(pk_array));
                cols.push(seq_array);
                let out = RecordBatch::try_new(s1_schema, cols)?;
                Ok(Some((out, (input, next_seq, pk_encoder, slot))))
            }
        },
    );

    let source = streaming_source(
        stage1_schema.clone(),
        Box::pin(RecordBatchStreamAdapter::new(stage1_schema, keyed_stream)),
    )?;

    let Some(dedup_ordering) = LexOrdering::new(vec![
        PhysicalSortExpr {
            expr: Arc::new(Column::new(PK_COL_NAME, pk_col_idx)),
            options: SortOptions {
                descending: false,
                nulls_first: false,
            },
        },
        PhysicalSortExpr {
            expr: Arc::new(Column::new(SEQ_COL_NAME, seq_col_idx)),
            options: SortOptions {
                descending: true,
                nulls_first: false,
            },
        },
    ]) else {
        return Err(Error::InvalidIndexState);
    };

    let dedup_sort = Arc::new(SortExec::new(dedup_ordering, source));
    let dedup_exec: Arc<dyn ExecutionPlan> = Arc::new(DeduplicateExec::new(
        dedup_sort,
        pk_col_idx,
        heartbeat.clone(),
        error_slot.clone(),
        ct.clone(),
    ));

    if sort_order.is_unsorted() {
        let out_schema = output_schema.clone();
        let projected = Arc::new(MapBatchesExec::new(
            dedup_exec,
            out_schema.clone(),
            move |batch: RecordBatch| {
                RecordBatch::try_new(out_schema.clone(), batch.columns()[..=pk_col_idx].to_vec())
                    .map_err(DataFusionError::from)
            },
        ));
        let task_ctx = build_task_context(1)?;
        let stream = projected.execute(0, task_ctx)?;
        return Ok((
            coalesce_stream(output_schema, stream, heartbeat, error_slot.clone(), ct),
            error_slot,
        ));
    }

    let sort_encoder = Arc::new(IcebergSortKeyEncoder::new(table_schema, sort_order)?);
    let stage2_schema = append_fields(
        &output_schema,
        [Field::new(SORT_KEY_COL_NAME, DataType::Binary, false)],
    );
    let sort_key_idx = num_table_cols + 1;
    let slot2 = error_slot.clone();
    let s2_schema = stage2_schema.clone();
    let with_sort_key = Arc::new(MapBatchesExec::new(
        dedup_exec,
        s2_schema.clone(),
        move |batch: RecordBatch| {
            let table_cols = &batch.columns()[..num_table_cols];
            let pk_col = batch.column(pk_col_idx).clone();
            let seq_col = batch.column(seq_col_idx);
            let sort_key = sort_encoder
                .encode_batch(table_cols, seq_col)
                .map_err(|err| slot2.record(err))?;

            let mut cols = Vec::with_capacity(num_table_cols + 2);
            cols.extend_from_slice(table_cols);
            cols.push(pk_col);
            cols.push(Arc::new(sort_key));
            RecordBatch::try_new(s2_schema.clone(), cols).map_err(DataFusionError::from)
        },
    ));

    let order_sort = Arc::new(SortExec::new(
        single_binary_ordering(SORT_KEY_COL_NAME, sort_key_idx, false),
        with_sort_key,
    ));
    let out_schema = output_schema.clone();
    let projected = Arc::new(MapBatchesExec::new(
        order_sort,
        out_schema.clone(),
        move |batch: RecordBatch| {
            RecordBatch::try_new(out_schema.clone(), batch.columns()[..=pk_col_idx].to_vec())
                .map_err(DataFusionError::from)
        },
    ));

    let task_ctx = build_task_context(2)?;
    let stream = projected.execute(0, task_ctx)?;
    Ok((
        coalesce_stream(output_schema, stream, heartbeat, error_slot.clone(), ct),
        error_slot,
    ))
}

/// Converts projected identifier columns into canonical memcmp-ordered primary-key byte vectors.
pub(crate) fn row_keys_from_columns(columns: &[ArrayRef]) -> Result<Vec<Vec<u8>>> {
    if columns.iter().any(|column| column.null_count() != 0) {
        return Err(Error::InvalidIndexState);
    }

    let converter = RowConverter::new(
        columns
            .iter()
            .map(|column| SortField::new(column.data_type().clone()))
            .collect(),
    )?;

    Ok(converter
        .convert_columns(columns)?
        .iter()
        .map(|row| row.as_ref().to_vec())
        .collect())
}

impl fmt::Debug for OneShotPartitionStream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OneShotPartitionStream").finish()
    }
}

impl PartitionStream for OneShotPartitionStream {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, _ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        // PANIC: PartitionStream mutex is only locked once when DataFusion starts the stream.
        let stream = self.stream.lock().expect("partition stream mutex").take();

        match stream {
            Some(stream) => stream,
            None => Box::pin(RecordBatchStreamAdapter::new(
                self.schema.clone(),
                stream::once(async {
                    Err(DataFusionError::Internal(
                        "WAL partition stream executed more than once".into(),
                    ))
                }),
            )),
        }
    }
}

impl DeduplicateExec {
    fn new(
        input: Arc<dyn ExecutionPlan>,
        pk_col_idx: usize,
        heartbeat: Heartbeat,
        error_slot: ErrorSlot,
        ct: CancellationToken,
    ) -> Self {
        let schema = input.schema();
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(schema),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        Self {
            input,
            pk_col_idx,
            heartbeat,
            error_slot,
            ct,
            properties,
        }
    }
}

impl fmt::Debug for DeduplicateExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DeduplicateExec")
            .field("pk_col_idx", &self.pk_col_idx)
            .finish()
    }
}

impl DisplayAs for DeduplicateExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "DeduplicateExec: pk_col={}", self.pk_col_idx)
    }
}

impl ExecutionPlan for DeduplicateExec {
    fn name(&self) -> &str {
        "DeduplicateExec"
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(Self::new(
            children[0].clone(),
            self.pk_col_idx,
            self.heartbeat.clone(),
            self.error_slot.clone(),
            self.ct.clone(),
        )))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DfResult<SendableRecordBatchStream> {
        let schema = self.schema();
        let input = self.input.execute(partition, context)?;
        let pk_col_idx = self.pk_col_idx;
        let heartbeat = self.heartbeat.clone();
        let error_slot = self.error_slot.clone();
        let ct = self.ct.clone();

        let dedup = stream::try_unfold(
            (input, Option::<Vec<u8>>::None),
            move |(mut stream, mut last_key)| {
                let heartbeat = heartbeat.clone();
                let error_slot = error_slot.clone();
                let ct = ct.clone();
                async move {
                    loop {
                        let Some(batch) = ct
                            .run_until_cancelled(stream.next())
                            .await
                            .ok_or_else(|| error_slot.record(Error::Cancelled))?
                        else {
                            return Ok(None);
                        };
                        let batch = batch?;
                        beat_stream(&heartbeat, &error_slot, &ct).await?;
                        if batch.num_rows() == 0 {
                            continue;
                        }

                        let pk_col = batch
                            .column(pk_col_idx)
                            .as_any()
                            .downcast_ref::<BinaryArray>()
                            .ok_or_else(|| {
                                DataFusionError::Internal("expected BinaryArray primary key".into())
                            })?;

                        let mut mask = BooleanBufferBuilder::new(batch.num_rows());
                        let mut kept = 0_usize;
                        for row in 0..batch.num_rows() {
                            let key = pk_col.value(row);
                            if last_key.as_deref() != Some(key) {
                                match &mut last_key {
                                    Some(buf) => {
                                        buf.clear();
                                        buf.extend_from_slice(key);
                                    }
                                    None => last_key = Some(key.to_vec()),
                                }
                                mask.append(true);
                                kept += 1;
                            } else {
                                mask.append(false);
                            }
                        }

                        if kept == batch.num_rows() {
                            return Ok(Some((batch, (stream, last_key))));
                        }
                        if kept > 0 {
                            let filter = BooleanArray::new(mask.finish(), None);
                            let filtered = filter_record_batch(&batch, &filter)?;
                            return Ok(Some((filtered, (stream, last_key))));
                        }
                    }
                }
            },
        );

        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, dedup)))
    }
}

impl<F> MapBatchesExec<F>
where
    F: Fn(RecordBatch) -> DfResult<RecordBatch> + Send + Sync + 'static,
{
    fn new(input: Arc<dyn ExecutionPlan>, schema: SchemaRef, mapper: F) -> Self {
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(schema.clone()),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        Self {
            input,
            schema,
            mapper: Arc::new(mapper),
            properties,
        }
    }
}

impl<F> fmt::Debug for MapBatchesExec<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MapBatchesExec").finish()
    }
}

impl<F> DisplayAs for MapBatchesExec<F> {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "MapBatchesExec")
    }
}

impl<F> ExecutionPlan for MapBatchesExec<F>
where
    F: Fn(RecordBatch) -> DfResult<RecordBatch> + Send + Sync + 'static,
{
    fn name(&self) -> &str {
        "MapBatchesExec"
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(Self {
            input: children[0].clone(),
            schema: self.schema.clone(),
            mapper: self.mapper.clone(),
            properties: self.properties.clone(),
        }))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DfResult<SendableRecordBatchStream> {
        let input = self.input.execute(partition, context)?;
        let mapper = self.mapper.clone();
        let mapped = input.map(move |batch| mapper(batch?));
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema.clone(),
            mapped,
        )))
    }
}

impl IcebergSortKeyEncoder {
    fn new(table_schema: &Schema, sort_order: &SortOrder) -> Result<Self> {
        let source_ids: Vec<i32> = sort_order
            .fields
            .iter()
            .map(|field| field.source_id)
            .collect();
        let projector =
            RecordBatchProjector::from_iceberg_schema(Arc::new(table_schema.clone()), &source_ids)?;

        let mut transforms = Vec::with_capacity(sort_order.fields.len());
        let mut options = Vec::with_capacity(sort_order.fields.len());
        for field in &sort_order.fields {
            transforms.push(create_transform_function(&field.transform)?);
            options.push(SortOptions {
                descending: field.direction == SortDirection::Descending,
                nulls_first: field.null_order == NullOrder::First,
            });
        }

        Ok(Self {
            projector,
            transforms,
            options,
            converter: Mutex::new(None),
        })
    }

    fn encode_batch(&self, table_columns: &[ArrayRef], seq_col: &ArrayRef) -> Result<BinaryArray> {
        let source_columns = self.projector.project_column(table_columns)?;
        let mut columns = Vec::with_capacity(self.transforms.len() + 1);
        for (transform, column) in self.transforms.iter().zip(source_columns) {
            columns.push(transform.transform(column)?);
        }
        columns.push(seq_col.clone());

        // PANIC: RowConverter mutex is never poisoned across non-panicking conversion.
        let mut guard = self.converter.lock().expect("sort converter mutex");
        if guard.is_none() {
            let mut sort_fields: Vec<SortField> = columns[..self.options.len()]
                .iter()
                .zip(&self.options)
                .map(|(col, opts)| SortField::new_with_options(col.data_type().clone(), *opts))
                .collect();
            // Preserve deterministic WAL arrival order across equal sort keys and spilled runs.
            sort_fields.push(SortField::new(DataType::UInt64));
            *guard = Some(RowConverter::new(sort_fields)?);
        }

        // PANIC: converter was initialized immediately above.
        let rows = guard
            .as_ref()
            .expect("sort converter")
            .convert_columns(&columns)?;
        Ok(rows_to_binary_array(&rows))
    }
}

impl PkKeyEncoder {
    fn new(table_schema: &Schema, ids: &[i32]) -> Result<Self> {
        let projector =
            RecordBatchProjector::from_iceberg_schema(Arc::new(table_schema.clone()), ids)?;
        Ok(Self {
            projector,
            converter: None,
        })
    }

    fn encode_batch(&mut self, batch: &RecordBatch) -> Result<BinaryArray> {
        let columns = self.projector.project_column(batch.columns())?;
        if columns.iter().any(|column| column.null_count() != 0) {
            return Err(Error::InvalidIndexState);
        }

        if self.converter.is_none() {
            let fields = columns
                .iter()
                .map(|col| SortField::new(col.data_type().clone()))
                .collect();
            self.converter = Some(Mutex::new(RowConverter::new(fields)?));
        }

        // PANIC: converter was initialized immediately above and is never poisoned.
        let guard = self
            .converter
            .as_ref()
            .expect("pk converter initialized")
            .lock()
            .expect("pk converter mutex");
        let rows = guard.convert_columns(&columns)?;
        Ok(rows_to_binary_array(&rows))
    }
}

fn rows_to_binary_array(rows: &Rows) -> BinaryArray {
    let mut builder = BinaryBuilder::with_capacity(rows.num_rows(), rows.size());
    for row in rows {
        builder.append_value(row.as_ref());
    }
    builder.finish()
}

fn append_fields<const N: usize>(base: &SchemaRef, extra: [Field; N]) -> SchemaRef {
    let mut fields: Vec<Arc<Field>> = base.fields().iter().cloned().collect();
    fields.extend(extra.into_iter().map(Arc::new));
    Arc::new(ArrowSchema::new_with_metadata(
        fields,
        base.metadata().clone(),
    ))
}

fn build_seq_array(start: u64, len: usize) -> ArrayRef {
    Arc::new(UInt64Array::from_iter_values(start..start + len as u64))
}

fn single_binary_ordering(name: &str, idx: usize, descending: bool) -> LexOrdering {
    // PANIC: A single-column vec is always non-empty, so LexOrdering::new always returns Some.
    LexOrdering::new(vec![PhysicalSortExpr {
        expr: Arc::new(Column::new(name, idx)),
        options: SortOptions {
            descending,
            nulls_first: false,
        },
    }])
    .expect("non-empty ordering")
}

fn streaming_source(
    schema: SchemaRef,
    stream: SendableRecordBatchStream,
) -> Result<Arc<dyn ExecutionPlan>> {
    let partition: Arc<dyn PartitionStream> = Arc::new(OneShotPartitionStream {
        schema: schema.clone(),
        stream: Mutex::new(Some(stream)),
    });
    Ok(Arc::new(StreamingTableExec::try_new(
        schema,
        vec![partition],
        None,
        Vec::new(),
        false,
        None,
    )?))
}

fn build_task_context(num_sorts: usize) -> Result<Arc<TaskContext>> {
    let memory_limit = DEFAULT_SORT_MEMORY_LIMIT_BYTES;
    let per_sort_budget = memory_limit / num_sorts.max(1);
    let sort_batch_rows = (per_sort_budget / 4096).clamp(64, 2048);
    let spill_reservation = (per_sort_budget / 4).clamp(64 * 1024, 8 * 1024 * 1024);
    let in_place_threshold = (per_sort_budget / 4).clamp(64 * 1024, 16 * 1024 * 1024);

    let session_config = SessionConfig::new()
        .with_batch_size(sort_batch_rows)
        .with_sort_spill_reservation_bytes(spill_reservation)
        .with_sort_in_place_threshold_bytes(in_place_threshold);
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::new(FairSpillPool::new(memory_limit)))
        .build_arc()?;

    Ok(Arc::new(
        TaskContext::default()
            .with_session_config(session_config)
            .with_runtime(runtime),
    ))
}

fn coalesce_stream(
    schema: SchemaRef,
    input: SendableRecordBatchStream,
    heartbeat: Heartbeat,
    error_slot: ErrorSlot,
    ct: CancellationToken,
) -> SendableRecordBatchStream {
    let coalescer = BatchCoalescer::new(schema.clone(), WRITE_BATCH_ROWS);
    let out = stream::try_unfold(
        (
            input,
            coalescer,
            VecDeque::<RecordBatch>::new(),
            0_usize,
            false,
        ),
        move |(mut stream, mut coalescer, mut ready_queue, mut buffered_bytes, mut finished)| {
            let heartbeat = heartbeat.clone();
            let error_slot = error_slot.clone();
            let ct = ct.clone();
            async move {
                loop {
                    if let Some(batch) = ready_queue.pop_front() {
                        return Ok(Some((
                            batch,
                            (stream, coalescer, ready_queue, buffered_bytes, finished),
                        )));
                    }
                    if let Some(batch) = coalescer.next_completed_batch() {
                        buffered_bytes =
                            buffered_bytes.saturating_sub(batch.get_array_memory_size());
                        return Ok(Some((
                            batch,
                            (stream, coalescer, ready_queue, buffered_bytes, finished),
                        )));
                    }
                    if finished {
                        return Ok(None);
                    }
                    match ct
                        .run_until_cancelled(stream.next())
                        .await
                        .ok_or_else(|| error_slot.record(Error::Cancelled))?
                    {
                        Some(Ok(batch)) => {
                            beat_stream(&heartbeat, &error_slot, &ct).await?;
                            if batch.num_rows() > 0 {
                                buffered_bytes =
                                    buffered_bytes.saturating_add(batch.get_array_memory_size());
                                coalescer.push_batch(batch)?;
                                if buffered_bytes >= MAX_COALESCE_BATCH_BYTES {
                                    coalescer.finish_buffered_batch()?;
                                    buffered_bytes = 0;
                                }
                            }
                        }
                        Some(Err(err)) => return Err(err),
                        None => {
                            coalescer.finish_buffered_batch()?;
                            buffered_bytes = 0;
                            finished = true;
                        }
                    }
                }
            }
        },
    );

    Box::pin(RecordBatchStreamAdapter::new(schema, out))
}

async fn beat_stream(
    heartbeat: &Heartbeat,
    error_slot: &ErrorSlot,
    ct: &CancellationToken,
) -> DfResult<()> {
    heartbeat
        .beat(ct)
        .await
        .map_err(|err| error_slot.record(err.into()))
}
