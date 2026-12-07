use std::{num::NonZeroU64, ops::RangeInclusive, sync::Arc};

use arrow_array::{
    ArrayRef, Int64Array, RecordBatch, TimestampMicrosecondArray, builder::LargeBinaryBuilder,
};
use arrow_schema::Schema as ArrowSchema;
use clap::ValueEnum;
use iceberg::{
    arrow::schema_to_arrow_schema,
    spec::{
        NestedField, NullOrder, PrimitiveType, Schema, SortDirection, SortField, SortOrder,
        Transform, Type,
    },
};
use rand::{Rng, RngExt};
use se_common::{clock::SystemClock, rand::SeRand};
use se_iceberg::schema::TableMode;

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum SortColumn {
    Key,
    Ts,
}

pub struct DataGenerator {
    keys_cardinality: NonZeroU64,
    row_data_size_range: RangeInclusive<u64>,
    batch_size_range: RangeInclusive<u64>,
    schema: Schema,
    sort_order: SortOrder,
    arrow_schema: Arc<ArrowSchema>,
    clock: Arc<dyn SystemClock>,
    rng: Arc<SeRand>,
}

impl DataGenerator {
    pub fn new(
        mode: TableMode,
        sort: Option<SortColumn>,
        keys_cardinality: NonZeroU64,
        row_data_size_range: RangeInclusive<u64>,
        batch_size_range: RangeInclusive<u64>,
        rng: Arc<SeRand>,
        clock: Arc<dyn SystemClock>,
    ) -> iceberg::Result<Self> {
        let mut schema = Schema::builder().with_fields([
            NestedField::required(1, "key", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::required(2, "data", Type::Primitive(PrimitiveType::Binary)).into(),
            NestedField::required(3, "ts", Type::Primitive(PrimitiveType::Timestamptz)).into(),
        ]);
        if mode == TableMode::Upsert {
            schema = schema.with_identifier_field_ids([1]);
        }
        let schema = schema.build()?;
        let sort_order = match sort {
            Some(column) => SortOrder::builder()
                .with_sort_field(SortField {
                    source_id: match column {
                        SortColumn::Key => 1,
                        SortColumn::Ts => 3,
                    },
                    transform: Transform::Identity,
                    direction: SortDirection::Ascending,
                    null_order: NullOrder::First,
                })
                .build(&schema)?,
            None => SortOrder::unsorted_order(),
        };
        let arrow_schema = Arc::new(schema_to_arrow_schema(&schema)?);

        Ok(Self {
            keys_cardinality,
            row_data_size_range,
            batch_size_range,
            schema,
            sort_order,
            arrow_schema,
            clock,
            rng,
        })
    }

    pub fn schema(&self) -> &Schema {
        &self.schema
    }

    pub fn sort_order(&self) -> &SortOrder {
        &self.sort_order
    }

    pub fn arrow_schema(&self) -> Arc<ArrowSchema> {
        self.arrow_schema.clone()
    }

    pub fn next_batch(&self) -> RecordBatch {
        let mut rng = self.rng.rng();
        // PANIC: CLI batch sizes are u64 and this process must support allocating that many rows.
        let row_count = usize::try_from(rng.random_range(self.batch_size_range.clone()))
            .expect("batch size exceeds addressable memory");
        let timestamp = self.clock.now().timestamp_micros();
        let mut keys = Vec::with_capacity(row_count);
        let mut data = LargeBinaryBuilder::new();

        for _ in 0..row_count {
            // Reinterpreting u64 as i64 preserves distinct key values across the full cardinality.
            keys.push(rng.random_range(0..self.keys_cardinality.get()) as i64);
            // PANIC: The configured data size must fit in the process address space.
            let size = usize::try_from(rng.random_range(self.row_data_size_range.clone()))
                .expect("row data size exceeds addressable memory");
            let mut bytes = vec![0; size];
            rng.fill_bytes(&mut bytes);
            data.append_value(bytes);
        }

        let columns: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from(keys)),
            Arc::new(data.finish()),
            Arc::new(
                TimestampMicrosecondArray::from(vec![timestamp; row_count]).with_timezone_utc(),
            ),
        ];
        // PANIC: All arrays have the same row count and match the converted Iceberg schema.
        RecordBatch::try_new(self.arrow_schema.clone(), columns)
            .expect("generated columns must match the Iceberg schema")
    }
}
