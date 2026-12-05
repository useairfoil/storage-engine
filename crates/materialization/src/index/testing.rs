use std::collections::BTreeMap;

use iceberg::spec::DataFileFormat;
use se_metadata::{
    DataFileMetadata, DeletionVectorMetadata, DeletionVectorReplacement, MaterializationResult,
    RebaseResult, WalRange,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{
    PreparedDelta, PreparedDeltaChunk, PreparedRebaseDelta, RowLocation, VectorState,
    keys::{
        epoch_key, format_version_key, prepared_delta_chunk_key, prepared_delta_key,
        prepared_rebase_delta_key, row_key, state_key, vector_key,
    },
    values::{EpochValue, FormatVersionValue, IndexStateValue, Value, decode, encode},
};
use crate::{
    Error, INDEX_FORMAT_VERSION, Result,
    sort::{reset_test_spill_count, set_test_sort_memory_limit, test_spill_count},
};

pub struct SortSpillGuard;

#[derive(Serialize, Deserialize)]
pub struct GoldenFixture {
    pub keys: BTreeMap<String, String>,
    pub values: BTreeMap<String, String>,
}

#[derive(Serialize)]
struct DecodedFixture {
    format_version: FormatVersionValue,
    epoch: EpochValue,
    state: IndexStateValue,
    row_location: RowLocation,
    vector_state: VectorState,
    prepared_delta: PreparedDelta,
    prepared_delta_chunk: PreparedDeltaChunk,
    prepared_rebase_delta: PreparedRebaseDelta,
}

/// Decodes every persisted value from a frozen golden fixture into JSON for snapshot verification.
pub fn decode_golden_fixture(fixture: &GoldenFixture) -> Result<serde_json::Value> {
    let decoded = DecodedFixture {
        format_version: decode_hex(&fixture.values, "format_version")?,
        epoch: decode_hex(&fixture.values, "epoch")?,
        state: decode_hex(&fixture.values, "state")?,
        row_location: decode_hex(&fixture.values, "row_location")?,
        vector_state: decode_hex(&fixture.values, "vector_state")?,
        prepared_delta: decode_hex(&fixture.values, "prepared_delta")?,
        prepared_delta_chunk: decode_hex(&fixture.values, "prepared_delta_chunk")?,
        prepared_rebase_delta: decode_hex(&fixture.values, "prepared_rebase_delta")?,
    };

    serde_json::to_value(decoded)
        .map_err(|_| Error::InvalidEncoding("failed to serialize golden fixture"))
}

/// Encodes representative keys and values for every persisted table index record type.
pub fn build_golden_fixture() -> Result<GoldenFixture> {
    let attempt_id = Uuid::from_u128(4);
    let rebase_attempt_id = Uuid::from_u128(5);
    let delta_id = Uuid::from_u128(6);
    let rebase_delta_id = Uuid::from_u128(7);
    let row_bytes = vec![0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x2a];
    let target_file = "data/part-0001.parquet";

    let keys = BTreeMap::from([
        ("format_version".into(), hex::encode(format_version_key())),
        ("epoch".into(), hex::encode(epoch_key())),
        ("state".into(), hex::encode(state_key())),
        ("row".into(), hex::encode(row_key(&row_bytes))),
        ("vector".into(), hex::encode(vector_key(target_file))),
        (
            "prepared_delta".into(),
            hex::encode(prepared_delta_key(attempt_id)),
        ),
        (
            "prepared_delta_chunk".into(),
            hex::encode(prepared_delta_chunk_key(attempt_id, 0)),
        ),
        (
            "prepared_rebase_delta".into(),
            hex::encode(prepared_rebase_delta_key(rebase_attempt_id)),
        ),
    ]);

    let location = RowLocation {
        file: target_file.into(),
        row: 42,
    };
    let deletion_vector = DeletionVectorMetadata {
        puffin_path: "dv/0001.puffin".into(),
        target_file: target_file.into(),
        cardinality: 3,
        file_size: 256,
        offset: 16,
        length: 64,
    };
    let vector_state = VectorState {
        metadata: deletion_vector.clone(),
        bitmap: vec![0x3a, 0x30, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00],
    };
    let data_file = DataFileMetadata {
        path: target_file.into(),
        format: DataFileFormat::Parquet,
        size: 16_384,
        num_rows: 1_000,
        partition_spec_id: 0,
        partition: BTreeMap::from([(-1, None), (1, Some(vec![0x01, 0x02])), (2, Some(vec![]))]),
        sort_order_id: Some(-2),
        column_sizes: BTreeMap::from([(1, 8_192), (2, 4_096)]),
        value_counts: BTreeMap::from([(1, 1_000), (2, 1_000)]),
        null_value_counts: BTreeMap::from([(1, 0), (2, 5)]),
        nan_value_counts: BTreeMap::from([(1, 0), (2, 1)]),
        lower_bounds: BTreeMap::from([(1, vec![0x00, 0x01])]),
        upper_bounds: BTreeMap::from([(1, vec![0xfe, 0xff])]),
    };

    let minimal_file = |path: &str, format: DataFileFormat| DataFileMetadata {
        path: path.into(),
        format,
        size: 1_024,
        num_rows: 10,
        partition_spec_id: 0,
        partition: BTreeMap::new(),
        sort_order_id: None,
        column_sizes: BTreeMap::new(),
        value_counts: BTreeMap::new(),
        null_value_counts: BTreeMap::new(),
        nan_value_counts: BTreeMap::new(),
        lower_bounds: BTreeMap::new(),
        upper_bounds: BTreeMap::new(),
    };

    let prepared_delta = PreparedDelta {
        result: MaterializationResult {
            range: WalRange { start: 10, end: 25 },
            schema_id: -7,
            index_delta: Some(delta_id),
            data_files: vec![
                minimal_file("data/part-0001.avro", DataFileFormat::Avro),
                minimal_file("data/part-0001.orc", DataFileFormat::Orc),
                data_file,
                minimal_file("data/part-0001.puffin", DataFileFormat::Puffin),
            ],
            deletion_vectors: vec![DeletionVectorReplacement {
                previous: Some(DeletionVectorMetadata {
                    puffin_path: "dv/0000.puffin".into(),
                    cardinality: 1,
                    ..deletion_vector.clone()
                }),
                current: deletion_vector,
            }],
        },
        identifiers: vec![(1, "long".into()), (2, "string".into())],
        chunk_count: 1,
    };

    let prepared_delta_chunk = PreparedDeltaChunk {
        rows: vec![(row_bytes, location.clone())],
        vectors: vec![vector_state.clone()],
    };

    let prepared_rebase_delta = PreparedRebaseDelta {
        result: RebaseResult {
            rebase_id: rebase_attempt_id,
            index_delta: rebase_delta_id,
            deletion_vectors: vec![DeletionVectorReplacement {
                previous: None,
                current: vector_state.metadata.clone(),
            }],
        },
        applied_through: 25,
        expected_rebase_seq: 1,
        removed_vectors: vec!["data/part-0000.parquet".into()],
        chunk_count: 1,
    };

    let values = BTreeMap::from([
        (
            "format_version".into(),
            encode_hex(&FormatVersionValue {
                version: INDEX_FORMAT_VERSION,
            })?,
        ),
        ("epoch".into(), encode_hex(&EpochValue { epoch: 9 })?),
        (
            "state".into(),
            encode_hex(&IndexStateValue {
                applied_through: 25,
                rebase_seq: 2,
                identifiers: Some(vec![(1, "long".into()), (2, "string".into())]),
            })?,
        ),
        ("row_location".into(), encode_hex(&location)?),
        ("vector_state".into(), encode_hex(&vector_state)?),
        ("prepared_delta".into(), encode_hex(&prepared_delta)?),
        (
            "prepared_delta_chunk".into(),
            encode_hex(&prepared_delta_chunk)?,
        ),
        (
            "prepared_rebase_delta".into(),
            encode_hex(&prepared_rebase_delta)?,
        ),
    ]);

    Ok(GoldenFixture { keys, values })
}

/// Overrides the DataFusion sort memory pool limit for spill tests until dropped.
pub fn force_sort_memory_limit(bytes: usize) -> SortSpillGuard {
    reset_test_spill_count();
    set_test_sort_memory_limit(Some(bytes));
    SortSpillGuard
}

/// Returns the cumulative number of DataFusion sort spill events since `force_sort_memory_limit`.
pub fn observed_spill_count() -> usize {
    test_spill_count()
}

impl Drop for SortSpillGuard {
    fn drop(&mut self) {
        set_test_sort_memory_limit(None);
    }
}

fn decode_hex<T: Value>(values: &BTreeMap<String, String>, name: &str) -> Result<T> {
    let encoded = values
        .get(name)
        .ok_or(Error::InvalidEncoding("missing golden fixture value"))?;
    let bytes = hex::decode(encoded).map_err(|_| Error::InvalidEncoding("invalid hex"))?;
    decode(&bytes)
}

fn encode_hex<T: Value>(value: &T) -> Result<String> {
    Ok(hex::encode(encode(value)?))
}
