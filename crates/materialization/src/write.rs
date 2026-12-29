//! Streaming Parquet data-file writing with rollover and row-location tracking.

use std::sync::Arc;

use datafusion::arrow::array::RecordBatch;
use iceberg::{
    io::FileIO,
    spec::{DataFile, DataFileFormat, Schema},
    table::Table,
    writer::{
        CurrentFileStatus, IcebergWriter, IcebergWriterBuilder,
        base_writer::data_file_writer::{DataFileWriter, DataFileWriterBuilder},
        file_writer::{
            ParquetWriterBuilder,
            location_generator::{DefaultFileNameGenerator, DefaultLocationGenerator},
            rolling_writer::RollingFileWriterBuilder,
        },
    },
};
use se_common::{id::IdGenerator, rand::SeRand};
use se_metadata::DataFileMetadata;

use crate::Result;

pub(crate) const WRITE_BATCH_ROWS: usize = 8192;

pub(crate) struct DataFileStreamWriter {
    writer: TableDataFileWriter,
    partition_spec_id: i32,
    sort_order_id: i64,
}

type TableDataFileWriter =
    DataFileWriter<ParquetWriterBuilder, DefaultLocationGenerator, DefaultFileNameGenerator>;

impl DataFileStreamWriter {
    /// Opens a rolling Parquet writer configured from the table's metadata and target schema.
    pub(crate) async fn new(table: &Table, table_schema: &Schema, rng: &SeRand) -> Result<Self> {
        let metadata = table.metadata();
        let sort_order = metadata.default_sort_order();
        let table_properties = metadata.table_properties();
        let file_io: FileIO = table.file_io().clone();
        let file_prefix = rng.rng().gen_uuid().to_string();

        let builder = DataFileWriterBuilder::new(RollingFileWriterBuilder::new(
            ParquetWriterBuilder::from_table_properties(
                &table_properties,
                Arc::new(table_schema.clone()),
            )?,
            table_properties.write_target_file_size_bytes()?,
            file_io,
            DefaultLocationGenerator::with_data_location(format!(
                "{}/data",
                metadata.location().trim_end_matches('/')
            )),
            DefaultFileNameGenerator::new(file_prefix, None, DataFileFormat::Parquet),
        ));

        Ok(Self {
            writer: builder.build(None).await?,
            partition_spec_id: metadata.default_partition_spec_id(),
            sort_order_id: sort_order.order_id,
        })
    }

    /// Writes a non-empty batch and returns the target file path and starting row index.
    pub(crate) async fn write(&mut self, batch: RecordBatch) -> Result<(String, u64)> {
        let rows = batch.num_rows();
        self.writer.write(batch).await?;
        let path = self.writer.current_file_path();
        let start_row = (self.writer.current_row_num() - rows) as u64;
        Ok((path, start_row))
    }

    /// Closes any active Parquet file and returns Iceberg data-file metadata for all written files.
    pub(crate) async fn close(mut self) -> Result<Vec<DataFileMetadata>> {
        let files = self.writer.close().await?;
        files
            .into_iter()
            .map(|file| to_data_file_metadata(file, self.partition_spec_id, self.sort_order_id))
            .collect()
    }
}

fn to_data_file_metadata(
    file: DataFile,
    partition_spec_id: i32,
    sort_order_id: i64,
) -> Result<DataFileMetadata> {
    Ok(DataFileMetadata {
        path: file.file_path().to_owned(),
        format: file.file_format(),
        size: file.file_size_in_bytes(),
        num_rows: file.record_count(),
        partition_spec_id,
        partition: Default::default(),
        sort_order_id: Some(sort_order_id),
        column_sizes: file
            .column_sizes()
            .iter()
            .map(|(id, value)| (*id, *value))
            .collect(),
        value_counts: file
            .value_counts()
            .iter()
            .map(|(id, value)| (*id, *value))
            .collect(),
        null_value_counts: file
            .null_value_counts()
            .iter()
            .map(|(id, value)| (*id, *value))
            .collect(),
        nan_value_counts: file
            .nan_value_counts()
            .iter()
            .map(|(id, value)| (*id, *value))
            .collect(),
        lower_bounds: file
            .lower_bounds()
            .iter()
            .map(|(id, value)| Ok((*id, value.to_bytes()?.into_vec())))
            .collect::<iceberg::Result<_>>()?,
        upper_bounds: file
            .upper_bounds()
            .iter()
            .map(|(id, value)| Ok((*id, value.to_bytes()?.into_vec())))
            .collect::<iceberg::Result<_>>()?,
    })
}
