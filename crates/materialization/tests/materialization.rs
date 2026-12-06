use std::{
    collections::{BTreeMap, HashMap},
    sync::Arc,
};

use arrow_array::{Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema as ArrowSchema};
use iceberg::{
    TableIdent,
    io::FileIO,
    puffin::{CompressionCodec, PuffinReader},
    spec::{
        DataFileFormat, FormatVersion, NestedField, NullOrder, PrimitiveType, Schema,
        SortDirection, SortField, SortOrder, TableMetadataBuilder, Transform, Type,
        UnboundPartitionSpec,
    },
    table::Table,
};
use object_store::memory::InMemory;
use parquet::arrow::{
    ArrowWriter, PARQUET_FIELD_ID_META_KEY, arrow_reader::ParquetRecordBatchReaderBuilder,
};
use se_common::{
    clock::{MockSystemClock, SystemClock},
    id::IdGenerator,
    rand::SeRand,
};
use se_materialization::{
    TableIndex, append, rebase,
    testing::{force_sort_memory_limit, observed_spill_count},
    upsert,
};
use se_metadata::{
    AcceptedIndexDelta, CatalogId, DataFileMetadata, ExternalDataFile, IndexDelta,
    IndexRebaseDelta, MaterializationResult, PendingRebase, TaskToken, WalRange,
};
use se_metadata_client::{Error as MetadataError, Heartbeat};
use se_wal::{BatchAck, BatchCommit, InMemoryWal, Producer, ProducerOptions};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

#[tokio::test]
async fn writes_only_assigned_rows_with_sorting_rollover_and_iceberg_metrics()
-> Result<(), Box<dyn std::error::Error>> {
    let store = Arc::new(InMemory::new());
    let wal = Arc::new(InMemoryWal::default());
    // Deliberately omit Parquet field IDs from the producer's schema.
    let source = Arc::new(ArrowSchema::new(vec![Field::new(
        "key",
        DataType::Int64,
        true,
    )]));
    let rng = Arc::new(SeRand::new(42));
    let clock: Arc<dyn SystemClock> = Arc::new(MockSystemClock::with_time(1_000));
    let ct = CancellationToken::new();
    let producer = Producer::new(
        ProducerOptions::default(),
        CatalogId::from(Uuid::from_u128(1)),
        Default::default(),
        store.clone(),
        wal.clone(),
        source.clone(),
        0,
        rng.clone(),
        clock,
    )?;
    let mut input = (0_i64..16385).rev().map(Some).collect::<Vec<_>>();
    input.push(None);
    for values in [
        vec![Some(-99)],
        input[..8193].to_vec(),
        input[8193..].to_vec(),
        vec![Some(99999)],
    ] {
        producer
            .produce(RecordBatch::try_new(
                source.clone(),
                vec![Arc::new(Int64Array::from(values))],
            )?)
            .await?;
        producer.flush().await?;
    }
    producer.close().await?;
    let before = wal.batches().await;
    let epoch = wal.claim_reader().await?;
    for sorted in [false, true] {
        for target_size in [1, 536870912] {
            let table = table(sorted, false, target_size)?;
            let range = WalRange { start: 1, end: 3 };
            let result = append::run(
                &table,
                wal.clone(),
                store.clone(),
                range,
                0,
                Heartbeat::new(|| async { Ok(()) }),
                rng.clone(),
                ct.clone(),
            )
            .await?;
            assert_eq!(result.range, range);
            assert_eq!(result.schema_id, 0);
            insta::allow_duplicates! {
                insta::assert_debug_snapshot!(result.deletion_vectors, @"[]");
            }
            assert_eq!(result.data_files.len() > 1, target_size == 1);
            let mut recovered = Vec::new();
            for file in result.data_files {
                let bytes = table.file_io().new_input(&file.path)?.read().await?;
                assert_eq!(file.size, bytes.len() as u64);
                assert_eq!(file.partition_spec_id, 0);
                assert_eq!(file.sort_order_id, Some(i64::from(sorted)));
                let reader = ParquetRecordBatchReaderBuilder::try_new(bytes)?;
                assert_eq!(
                    reader
                        .parquet_schema()
                        .column(0)
                        .self_type()
                        .get_basic_info()
                        .id(),
                    1
                );
                let mut values = Vec::new();
                for batch in reader.build()? {
                    let batch = batch?;
                    let keys = batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .ok_or("wrong column type")?;
                    values.extend(keys.iter());
                }
                assert_eq!(file.num_rows, values.len() as u64);
                assert_eq!(file.value_counts.get(&1), Some(&file.num_rows));
                assert_eq!(
                    file.null_value_counts.get(&1),
                    Some(&(values.iter().filter(|v| v.is_none()).count() as u64))
                );
                assert_eq!(
                    file.lower_bounds.get(&1),
                    values
                        .iter()
                        .flatten()
                        .min()
                        .map(|v| v.to_le_bytes().to_vec())
                        .as_ref()
                );
                assert_eq!(
                    file.upper_bounds.get(&1),
                    values
                        .iter()
                        .flatten()
                        .max()
                        .map(|v| v.to_le_bytes().to_vec())
                        .as_ref()
                );
                recovered.extend(values);
            }
            let mut expected = input.clone();
            if sorted {
                expected.sort();
            }
            assert_eq!(recovered, expected);
            insta::allow_duplicates! {
                insta::assert_debug_snapshot!(table.metadata().current_snapshot_id(), @"None");
            }
        }
    }
    let error = append::run(
        &table(false, false, 536870912)?,
        wal.clone(),
        store.clone(),
        WalRange { start: 1, end: 3 },
        0,
        Heartbeat::new(|| async { Err(MetadataError::TaskFenced) }),
        rng,
        ct,
    )
    .await
    .err()
    .ok_or("materialization ignored a fenced heartbeat")?;
    insta::assert_snapshot!(error, @"task heartbeat failed: task attempt is no longer active");
    assert_eq!(wal.batches().await, before);
    // A materializer must not claim ownership or fence an existing reader either.
    wal.ack_through(epoch, 0).await?;
    Ok(())
}

#[tokio::test]
async fn rejects_unavailable_ranges_and_mismatched_schemas()
-> Result<(), Box<dyn std::error::Error>> {
    let table = table(false, false, 536870912)?;
    let wal = Arc::new(InMemoryWal::default());
    let store = Arc::new(InMemory::new());
    let rng = Arc::new(SeRand::new(42));
    let ct = CancellationToken::new();
    for range in [WalRange { start: 2, end: 2 }, WalRange { start: 0, end: 1 }] {
        let error = append::run(
            &table,
            wal.clone(),
            store.clone(),
            range,
            0,
            Heartbeat::new(|| async { Ok(()) }),
            rng.clone(),
            ct.clone(),
        )
        .await
        .err()
        .ok_or("invalid range accepted")?;
        insta::allow_duplicates! {
            insta::assert_snapshot!(error, @"invalid or unavailable WAL range");
        }
    }
    let range = WalRange { start: 0, end: 1 };
    let error = append::run(
        &table,
        wal.clone(),
        store.clone(),
        range,
        99,
        Heartbeat::new(|| async { Ok(()) }),
        rng.clone(),
        ct.clone(),
    )
    .await
    .err()
    .ok_or("missing schema accepted")?;
    insta::assert_snapshot!(error, @"table schema missing: 99");
    wal.commit(se_wal::BatchMetadata {
        schema_id: 7,
        location: "does-not-exist".into(),
        timestamp: MockSystemClock::with_time(1_000).now(),
        wal_size_bytes: 0,
    })
    .await?;
    let error = append::run(
        &table,
        wal,
        store,
        range,
        0,
        Heartbeat::new(|| async { Ok(()) }),
        rng,
        ct,
    )
    .await
    .err()
    .ok_or("mismatched schema accepted")?;
    insta::assert_snapshot!(error, @"WAL batch 0 does not match the assigned schema");
    Ok(())
}

#[tokio::test]
async fn upserts_require_a_recovered_index() -> Result<(), Box<dyn std::error::Error>> {
    let error = append::run(
        &table(false, true, 536870912)?,
        Arc::new(InMemoryWal::default()),
        Arc::new(InMemory::new()),
        WalRange { start: 0, end: 1 },
        0,
        Heartbeat::new(|| async { Ok(()) }),
        Arc::new(SeRand::new(42)),
        CancellationToken::new(),
    )
    .await
    .err()
    .ok_or("upsert accepted without an index")?;
    insta::assert_snapshot!(error, @"upsert materialization requires a recovered table index");
    Ok(())
}

#[tokio::test]
async fn staged_upserts_recover_only_accepted_deltas_and_keep_cumulative_vectors()
-> Result<(), Box<dyn std::error::Error>> {
    let table = upsert_table(536870912)?;
    let store = Arc::new(InMemory::new());
    let wal = Arc::new(InMemoryWal::default());
    let rng = Arc::new(SeRand::new(42));
    let clock: Arc<dyn SystemClock> = Arc::new(MockSystemClock::with_time(1_000));
    let ct = CancellationToken::new();
    let source = Arc::new(ArrowSchema::new(vec![
        Field::new("key", DataType::Int64, false),
        Field::new("tenant", DataType::Utf8, false),
        Field::new("value", DataType::Int64, false),
    ]));
    let producer = Producer::new(
        ProducerOptions::default(),
        CatalogId::from(Uuid::from_u128(1)),
        table.metadata().uuid(),
        store.clone(),
        wal.clone(),
        source.clone(),
        0,
        rng.clone(),
        clock.clone(),
    )?;
    for values in [
        vec![(2, "b", 20), (1, "a", 10), (2, "b", 21)],
        vec![(3, "c", 30), (1, "a", 11), (2, "x", 22)],
        vec![(3, "c", 31), (1, "a", 12), (1, "a", 13)],
        vec![(2, "b", 23), (3, "c", 32)],
        vec![(2, "x", 24)],
    ] {
        producer
            .produce(RecordBatch::try_new(
                source.clone(),
                vec![
                    Arc::new(Int64Array::from(
                        values.iter().map(|r| r.0).collect::<Vec<_>>(),
                    )),
                    Arc::new(StringArray::from(
                        values.iter().map(|r| r.1).collect::<Vec<_>>(),
                    )),
                    Arc::new(Int64Array::from(
                        values.iter().map(|r| r.2).collect::<Vec<_>>(),
                    )),
                ],
            )?)
            .await?;
        producer.flush().await?;
    }
    producer.close().await?;
    let heartbeat = Heartbeat::new(|| async { Ok(()) });
    let token = upsert_token(&table, &rng)?;
    let index = TableIndex::open("index", store.clone(), 1, rng.clone(), clock.clone()).await?;
    let rejected = upsert::run(
        &table,
        wal.clone(),
        store.clone(),
        &token,
        WalRange { start: 0, end: 2 },
        0,
        &index,
        &heartbeat,
        rng.clone(),
        ct.clone(),
    )
    .await?;
    assert_eq!(index.applied_through().await?, 0);
    assert_eq!(
        upsert::run(
            &table,
            wal.clone(),
            store.clone(),
            &token,
            WalRange { start: 0, end: 2 },
            0,
            &index,
            &heartbeat,
            rng.clone(),
            ct.clone(),
        )
        .await?,
        rejected
    );
    index.close().await?;

    // A prepared but unaccepted attempt must not influence the replacement attempt.
    let token = upsert_token(&table, &rng)?;
    let index = TableIndex::open("index", store.clone(), 2, rng.clone(), clock.clone()).await?;
    let first = upsert::run(
        &table,
        wal.clone(),
        store.clone(),
        &token,
        WalRange { start: 0, end: 2 },
        0,
        &index,
        &heartbeat,
        rng.clone(),
        ct.clone(),
    )
    .await?;
    insta::assert_debug_snapshot!(first.deletion_vectors, @"[]");
    assert_eq!(first.data_files.iter().map(|f| f.num_rows).sum::<u64>(), 4);
    assert_eq!(
        physical_rows(&table, &first).await?,
        vec![
            (1, "a".into(), 11),
            (2, "b".into(), 21),
            (2, "x".into(), 22),
            (3, "c".into(), 30)
        ]
    );
    index.close().await?;

    // Metadata accepted `first`, but the process died before index application.
    let index = TableIndex::open("index", store.clone(), 3, rng.clone(), clock.clone()).await?;
    index
        .recover(&AcceptedIndexDelta::Materialize(delta_ref(&first)?))
        .await?;
    index
        .recover(&AcceptedIndexDelta::Materialize(delta_ref(&first)?))
        .await?;
    assert_eq!(index.applied_through().await?, 2);
    let second = upsert::run(
        &table,
        wal.clone(),
        store.clone(),
        &upsert_token(&table, &rng)?,
        WalRange { start: 2, end: 3 },
        0,
        &index,
        &heartbeat,
        rng.clone(),
        ct.clone(),
    )
    .await?;
    assert_eq!(
        physical_rows(&table, &second).await?,
        vec![(1, "a".into(), 13), (3, "c".into(), 31)]
    );
    assert_eq!(second.deletion_vectors.len(), 1);
    assert_eq!(
        second.deletion_vectors[0].current.target_file,
        first.data_files[0].path
    );
    assert_eq!(
        vector_positions(&table, &second.deletion_vectors[0].current).await?,
        vec![0, 3]
    );
    index.close().await?;

    let index = TableIndex::open("index", store.clone(), 4, rng.clone(), clock.clone()).await?;
    index
        .recover(&AcceptedIndexDelta::Materialize(delta_ref(&second)?))
        .await?;
    let third = upsert::run(
        &table,
        wal.clone(),
        store.clone(),
        &upsert_token(&table, &rng)?,
        WalRange { start: 3, end: 4 },
        0,
        &index,
        &heartbeat,
        rng.clone(),
        ct.clone(),
    )
    .await?;
    assert_eq!(third.deletion_vectors.len(), 2);
    let first_vector = third
        .deletion_vectors
        .iter()
        .find(|v| v.current.target_file == first.data_files[0].path)
        .ok_or("missing cumulative vector")?;
    assert_eq!(
        first_vector.previous.as_ref(),
        Some(&second.deletion_vectors[0].current)
    );
    assert_eq!(
        vector_positions(&table, &first_vector.current).await?,
        vec![0, 1, 3]
    );
    let second_vector = third
        .deletion_vectors
        .iter()
        .find(|v| v.current.target_file == second.data_files[0].path)
        .ok_or("missing second target")?;
    assert_eq!(
        vector_positions(&table, &second_vector.current).await?,
        vec![1]
    );
    index.apply(&delta_ref(&third)?).await?;
    let fourth = upsert::run(
        &table,
        wal.clone(),
        store.clone(),
        &upsert_token(&table, &rng)?,
        WalRange { start: 4, end: 5 },
        0,
        &index,
        &heartbeat,
        rng,
        ct,
    )
    .await?;
    assert_eq!(fourth.deletion_vectors.len(), 1);
    assert_eq!(
        fourth.deletion_vectors[0].previous.as_ref(),
        Some(&first_vector.current)
    );
    assert_eq!(
        vector_positions(&table, &fourth.deletion_vectors[0].current).await?,
        vec![0, 1, 2, 3]
    );
    index.apply(&delta_ref(&fourth)?).await?;
    index.apply(&delta_ref(&fourth)?).await?;
    assert_eq!(index.applied_through().await?, 5);
    assert_eq!(wal.batches().await.len(), 5);
    index.close().await?;
    Ok(())
}

#[tokio::test]
async fn upsert_locations_follow_sorted_rows_across_file_boundaries()
-> Result<(), Box<dyn std::error::Error>> {
    let table = upsert_table(1)?;
    let store = Arc::new(InMemory::new());
    let wal = Arc::new(InMemoryWal::default());
    let rng = Arc::new(SeRand::new(42));
    let clock: Arc<dyn SystemClock> = Arc::new(MockSystemClock::with_time(1_000));
    let ct = CancellationToken::new();
    let source = Arc::new(iceberg::arrow::schema_to_arrow_schema(
        table.metadata().current_schema(),
    )?);
    let producer = Producer::new(
        ProducerOptions::default(),
        CatalogId::from(Uuid::from_u128(1)),
        table.metadata().uuid(),
        store.clone(),
        wal.clone(),
        source.clone(),
        0,
        rng.clone(),
        clock.clone(),
    )?;
    for keys in [(0..8200).collect::<Vec<i64>>(), vec![8199, 8, 7, 0]] {
        producer
            .produce(RecordBatch::try_new(
                source.clone(),
                vec![
                    Arc::new(Int64Array::from(keys.clone())),
                    Arc::new(StringArray::from(vec!["tenant"; keys.len()])),
                    Arc::new(Int64Array::from(
                        keys.iter().map(|key| 8200 - key).collect::<Vec<_>>(),
                    )),
                ],
            )?)
            .await?;
        producer.flush().await?;
    }
    producer.close().await?;
    let heartbeat = Heartbeat::new(|| async { Ok(()) });
    let index = TableIndex::open("index", store.clone(), 1, rng.clone(), clock).await?;
    let first = upsert::run(
        &table,
        wal.clone(),
        store.clone(),
        &upsert_token(&table, &rng)?,
        WalRange { start: 0, end: 1 },
        0,
        &index,
        &heartbeat,
        rng.clone(),
        ct.clone(),
    )
    .await?;
    assert_eq!(
        first
            .data_files
            .iter()
            .map(|file| file.num_rows)
            .collect::<Vec<_>>(),
        vec![8192, 8]
    );
    index.apply(&delta_ref(&first)?).await?;
    let second = upsert::run(
        &table,
        wal,
        store,
        &upsert_token(&table, &rng)?,
        WalRange { start: 1, end: 2 },
        0,
        &index,
        &heartbeat,
        rng,
        ct,
    )
    .await?;
    assert_eq!(second.deletion_vectors.len(), 2);
    for (file, expected) in first.data_files.iter().zip([vec![0, 8191], vec![0, 7]]) {
        let vector = second
            .deletion_vectors
            .iter()
            .find(|vector| vector.current.target_file == file.path)
            .ok_or("missing rollover target")?;
        assert_eq!(vector_positions(&table, &vector.current).await?, expected);
    }
    index.close().await?;
    Ok(())
}

#[tokio::test]
async fn newer_index_writers_fence_old_attempts_and_preserve_prepared_state()
-> Result<(), Box<dyn std::error::Error>> {
    let table = table(false, true, 536870912)?;
    let store = Arc::new(InMemory::new());
    let wal = Arc::new(InMemoryWal::default());
    let rng = Arc::new(SeRand::new(42));
    let clock: Arc<dyn SystemClock> = Arc::new(MockSystemClock::with_time(1_000));
    let source = Arc::new(ArrowSchema::new(vec![Field::new(
        "key",
        DataType::Int64,
        false,
    )]));
    let producer = Producer::new(
        ProducerOptions::default(),
        CatalogId::from(Uuid::from_u128(1)),
        table.metadata().uuid(),
        store.clone(),
        wal.clone(),
        source.clone(),
        0,
        rng.clone(),
        clock.clone(),
    )?;
    producer
        .produce(RecordBatch::try_new(
            source,
            vec![Arc::new(Int64Array::from(vec![7, 9]))],
        )?)
        .await?;
    producer.close().await?;
    let heartbeat = Heartbeat::new(|| async { Ok(()) });
    let old = TableIndex::open("index", store.clone(), 1, rng.clone(), clock.clone()).await?;
    let prepared = upsert::run(
        &table,
        wal,
        store.clone(),
        &upsert_token(&table, &rng)?,
        WalRange { start: 0, end: 1 },
        0,
        &old,
        &heartbeat,
        rng.clone(),
        CancellationToken::new(),
    )
    .await?;
    let newer = TableIndex::open("index", store.clone(), 2, rng.clone(), clock.clone()).await?;
    let error = old
        .apply(&delta_ref(&prepared)?)
        .await
        .err()
        .ok_or("expired writer applied a delta")?;
    match error {
        se_materialization::Error::SlateDb(_) | se_materialization::Error::IndexFenced => (),
        error => return Err(error.into()),
    }
    let _ = old.close().await;
    newer
        .recover(&AcceptedIndexDelta::Materialize(delta_ref(&prepared)?))
        .await?;
    assert_eq!(newer.applied_through().await?, 1);
    newer.close().await?;
    let error = TableIndex::open("index", store.clone(), 1, rng.clone(), clock.clone())
        .await
        .err()
        .ok_or("older epoch reopened index")?;
    insta::assert_snapshot!(error,@"table index writer epoch is no longer current");
    let recovered = TableIndex::open("index", store, 3, rng, clock).await?;
    assert_eq!(recovered.applied_through().await?, 1);
    recovered.close().await?;
    Ok(())
}

#[tokio::test]
async fn spills_deduplication_and_sorting_to_disk_and_chunks_staged_deltas()
-> Result<(), Box<dyn std::error::Error>> {
    let store = Arc::new(InMemory::new());
    let wal = Arc::new(InMemoryWal::default());
    let table = upsert_table(536_870_912)?;
    let rng = Arc::new(SeRand::new(99));
    let clock: Arc<dyn SystemClock> = Arc::new(MockSystemClock::with_time(1_000));
    let ct = CancellationToken::new();
    let heartbeat = Heartbeat::new(|| async { Ok(()) });
    let source = Arc::new(ArrowSchema::new(vec![
        Field::new("key", DataType::Int64, false),
        Field::new("tenant", DataType::Utf8, false),
        Field::new("value", DataType::Int64, false),
    ]));

    let producer = Producer::new(
        ProducerOptions::default(),
        CatalogId::from(Uuid::from_u128(1)),
        table.metadata().uuid(),
        store.clone(),
        wal.clone(),
        source.clone(),
        0,
        rng.clone(),
        clock.clone(),
    )?;

    // Ingest >4,096 distinct keys (~6,000 keys) with overwrites and wide tenant strings (>3 MiB)
    // across 12 batches so DataFusion spills under a 1.5 MiB memory pool AND TableIndex splits
    // staged updates across multiple PreparedDeltaChunk records.
    let mut expected = BTreeMap::<i64, (String, i64)>::new();
    for wave in 0..12_i64 {
        let keys: Vec<i64> = (0..650).map(|i| (wave * 500 + i) % 6_000).collect();
        let tenants: Vec<String> = keys
            .iter()
            .map(|k| format!("tenant-{k:05}-{}", "x".repeat(220)))
            .collect();
        let values: Vec<i64> = keys
            .iter()
            .enumerate()
            .map(|(idx, k)| 100_000 - (wave * 10_000 + idx as i64) + k)
            .collect();
        for ((&k, t), &v) in keys.iter().zip(&tenants).zip(&values) {
            expected.insert(k, (t.clone(), v));
        }

        producer
            .produce(RecordBatch::try_new(
                source.clone(),
                vec![
                    Arc::new(Int64Array::from(keys)),
                    Arc::new(StringArray::from(tenants)),
                    Arc::new(Int64Array::from(values)),
                ],
            )?)
            .await?;
        producer.flush().await?;
    }

    // Follow-up overwrite wave targeting keys spread across the initial spilled checkpoint.
    let overwrite_keys: Vec<i64> = (0..6_000).step_by(50).collect();
    let overwrite_tenants: Vec<String> = overwrite_keys
        .iter()
        .map(|k| format!("tenant-{k:05}-{}", "x".repeat(220)))
        .collect();
    let overwrite_values: Vec<i64> = overwrite_keys.iter().map(|k| -k).collect();
    for ((&k, t), &v) in overwrite_keys
        .iter()
        .zip(&overwrite_tenants)
        .zip(&overwrite_values)
    {
        expected.insert(k, (t.clone(), v));
    }
    producer
        .produce(RecordBatch::try_new(
            source,
            vec![
                Arc::new(Int64Array::from(overwrite_keys.clone())),
                Arc::new(StringArray::from(overwrite_tenants)),
                Arc::new(Int64Array::from(overwrite_values)),
            ],
        )?)
        .await?;
    producer.flush().await?;
    producer.close().await?;

    let index = TableIndex::open(
        "spilled-index",
        store.clone(),
        1,
        rng.clone(),
        clock.clone(),
    )
    .await?;
    let first = {
        let _guard = force_sort_memory_limit(2 * 1024 * 1024);
        let res = upsert::run(
            &table,
            wal.clone(),
            store.clone(),
            &upsert_token(&table, &rng)?,
            WalRange { start: 0, end: 12 },
            0,
            &index,
            &heartbeat,
            rng.clone(),
            ct.clone(),
        )
        .await?;
        assert!(
            observed_spill_count() > 0,
            "expected DataFusion external sort to spill under 2 MiB memory budget"
        );
        res
    };

    // Inspect raw SlateDB before apply: multiple 0x07 chunk records must exist for the 6,000 keys.
    index.close().await?;
    let raw_db = slatedb::Db::open("spilled-index", store.clone()).await?;
    let mut chunk_scan = raw_db.scan(&[0x07_u8][..]..&[0x08_u8][..]).await?;
    let mut chunk_records = 0_usize;
    while chunk_scan.next().await?.is_some() {
        chunk_records += 1;
    }
    assert!(
        chunk_records >= 2,
        "expected >= 2 staged delta chunks, got {chunk_records}"
    );
    raw_db.close().await?;

    // Reopen, apply chunked delta, and verify rows match Iceberg sort order + LWW oracle.
    let index = TableIndex::open(
        "spilled-index",
        store.clone(),
        2,
        rng.clone(),
        clock.clone(),
    )
    .await?;
    index.apply(&delta_ref(&first)?).await?;

    let first_rows = physical_rows(&table, &first).await?;
    for pair in first_rows.windows(2) {
        assert!(pair[0].2 <= pair[1].2, "Iceberg sort order violated");
    }

    // Apply follow-up overwrites against the chunk-applied index and verify exact DV cardinality.
    let second = upsert::run(
        &table,
        wal,
        store.clone(),
        &upsert_token(&table, &rng)?,
        WalRange { start: 12, end: 13 },
        0,
        &index,
        &heartbeat,
        rng,
        ct,
    )
    .await?;
    insta::assert_yaml_snapshot!(
        (
            first_rows.len(),
            second.deletion_vectors.len(),
            second.deletion_vectors[0].current.cardinality,
        ),
        @"
    - 6000
    - 1
    - 120
    "
    );
    index.apply(&delta_ref(&second)?).await?;
    index.close().await?;

    // Verify apply cleaned up all staged delta headers (0x05..0x07) and chunks (0x07).
    let raw_db = slatedb::Db::open("spilled-index", store).await?;
    assert!(
        raw_db
            .scan(&[0x05_u8][..]..&[0x08_u8][..])
            .await?
            .next()
            .await?
            .is_none(),
        "expected applied delta headers and chunks to be reclaimed"
    );
    raw_db.close().await?;

    let deleted_positions: std::collections::HashSet<u64> =
        vector_positions(&table, &second.deletion_vectors[0].current)
            .await?
            .into_iter()
            .collect();
    let mut actual = BTreeMap::new();
    for (pos, (k, t, v)) in first_rows.into_iter().enumerate() {
        if !deleted_positions.contains(&(pos as u64)) {
            actual.insert(k, (t, v));
        }
    }
    for (k, t, v) in physical_rows(&table, &second).await? {
        actual.insert(k, (t, v));
    }
    assert_eq!(actual, expected);

    Ok(())
}

fn upsert_token(table: &Table, rng: &SeRand) -> Result<TaskToken, Box<dyn std::error::Error>> {
    let worker_id = rng.rng().gen_uuid();
    let attempt_id = rng.rng().gen_uuid();
    Ok(TaskToken {
        worker_id,
        catalog_id: CatalogId::from(Uuid::from_u128(1)),
        table_uuid: table.metadata().uuid(),
        table_ident: table.identifier().clone(),
        attempt_id,
    })
}

fn delta_ref(result: &MaterializationResult) -> Result<IndexDelta, Box<dyn std::error::Error>> {
    Ok(IndexDelta {
        id: result.index_delta.ok_or("missing delta ID")?,
        range: result.range,
    })
}

async fn physical_rows(
    table: &Table,
    result: &MaterializationResult,
) -> Result<Vec<(i64, String, i64)>, Box<dyn std::error::Error>> {
    let mut rows = Vec::new();
    for file in &result.data_files {
        for batch in ParquetRecordBatchReaderBuilder::try_new(
            table.file_io().new_input(&file.path)?.read().await?,
        )?
        .build()?
        {
            let batch = batch?;
            let keys = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or("key type")?;
            let tenants = batch
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or("tenant type")?;
            let values = batch
                .column(2)
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or("value type")?;
            for row in 0..batch.num_rows() {
                rows.push((
                    keys.value(row),
                    tenants.value(row).into(),
                    values.value(row),
                ));
            }
        }
    }
    Ok(rows)
}

async fn vector_positions(
    table: &Table,
    vector: &se_metadata::DeletionVectorMetadata,
) -> Result<Vec<u64>, Box<dyn std::error::Error>> {
    let input = table.file_io().new_input(&vector.puffin_path)?;
    assert_eq!(input.metadata().await?.size, vector.file_size);
    let reader = PuffinReader::new(input);
    let metadata = &reader.file_metadata().await?.blobs()[0];
    assert_eq!(
        (metadata.offset(), metadata.length()),
        (vector.offset, vector.length)
    );
    assert_eq!(metadata.compression_codec(), CompressionCodec::None);
    let blob = reader.blob(metadata).await?;
    assert_eq!(
        blob.properties().get("referenced-data-file"),
        Some(&vector.target_file)
    );
    assert_eq!(
        blob.properties().get("cardinality"),
        Some(&vector.cardinality.to_string())
    );
    assert_eq!((blob.snapshot_id(), blob.sequence_number()), (-1, -1));
    let bytes = blob.data();
    assert_eq!(
        u32::from_be_bytes(bytes[..4].try_into()?) as usize,
        bytes.len() - 8
    );
    assert_eq!(&bytes[4..8], &[0xd1, 0xd3, 0x39, 0x64]);
    assert_eq!(
        u32::from_be_bytes(bytes[bytes.len() - 4..].try_into()?),
        crc32fast::hash(&bytes[4..bytes.len() - 4])
    );
    let bitmap = roaring::RoaringTreemap::deserialize_from(&bytes[8..bytes.len() - 4])?;
    assert_eq!(bitmap.len(), vector.cardinality);
    Ok(bitmap.iter().collect())
}

fn upsert_table(target_size: u64) -> iceberg::Result<Table> {
    let schema = Schema::builder()
        .with_fields([
            NestedField::required(1, "key", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::required(2, "tenant", Type::Primitive(PrimitiveType::String)).into(),
            NestedField::required(3, "value", Type::Primitive(PrimitiveType::Long)).into(),
        ])
        .with_identifier_field_ids([1, 2])
        .build()?;
    let metadata = TableMetadataBuilder::new(
        schema,
        UnboundPartitionSpec::default(),
        SortOrder {
            order_id: 1,
            fields: vec![SortField {
                source_id: 3,
                transform: Transform::Identity,
                direction: SortDirection::Ascending,
                null_order: NullOrder::First,
            }],
        },
        "memory://upsert".into(),
        FormatVersion::V3,
        HashMap::from([(
            "write.target-file-size-bytes".into(),
            target_size.to_string(),
        )]),
    )?
    .build()?
    .metadata;
    Table::builder()
        .runtime(iceberg::Runtime::try_current()?)
        .identifier(TableIdent::from_strs(["test", "upsert"])?)
        .metadata(metadata)
        .file_io(FileIO::new_with_memory())
        .build()
}

fn table(sorted: bool, upsert: bool, target_size: u64) -> iceberg::Result<Table> {
    let schema = Schema::builder()
        .with_fields([if upsert {
            NestedField::required(17, "key", Type::Primitive(PrimitiveType::Long)).into()
        } else {
            NestedField::optional(17, "key", Type::Primitive(PrimitiveType::Long)).into()
        }])
        .with_identifier_field_ids(if upsert { vec![17] } else { vec![] })
        .build()?;
    let order = if sorted {
        SortOrder {
            order_id: 1,
            fields: vec![SortField {
                source_id: 17,
                transform: Transform::Identity,
                direction: SortDirection::Ascending,
                null_order: NullOrder::First,
            }],
        }
    } else {
        SortOrder::unsorted_order()
    };
    let metadata = TableMetadataBuilder::new(
        schema,
        UnboundPartitionSpec::default(),
        order,
        "memory://table".into(),
        FormatVersion::V3,
        HashMap::from([(
            "write.target-file-size-bytes".into(),
            target_size.to_string(),
        )]),
    )?
    .build()?
    .metadata;
    Table::builder()
        .runtime(iceberg::Runtime::try_current()?)
        .identifier(TableIdent::from_strs(["test", "table"])?)
        .metadata(metadata)
        .file_io(FileIO::new_with_memory())
        .build()
}

#[tokio::test]
async fn rebases_upsert_index_for_compacted_files_with_in_flight_overwrites_and_partial_compaction()
-> Result<(), Box<dyn std::error::Error>> {
    let store = Arc::new(InMemory::new());
    let wal = Arc::new(InMemoryWal::default());
    let table = upsert_table(536_870_912)?;
    let rng = Arc::new(SeRand::new(7));
    let clock: Arc<dyn SystemClock> = Arc::new(MockSystemClock::with_time(1_000));
    let ct = CancellationToken::new();
    let heartbeat = Heartbeat::new(|| async { Ok(()) });
    let source = Arc::new(ArrowSchema::new(vec![
        Field::new("key", DataType::Int64, false),
        Field::new("tenant", DataType::Utf8, false),
        Field::new("value", DataType::Int64, false),
    ]));

    let producer = Producer::new(
        ProducerOptions::default(),
        CatalogId::from(Uuid::from_u128(1)),
        table.metadata().uuid(),
        store.clone(),
        wal.clone(),
        source.clone(),
        0,
        rng.clone(),
        clock.clone(),
    )?;

    // Batch 0: (1,"a",10), (2,"a",20), (3,"a",30) -> F1
    // Batch 1: (2,"a",200), (4,"a",40) -> F2 + DV1(F1 deleting key 2)
    // Batch 2 (unreconciled): (1,"a",100), (5,"a",50) -> F3 + DV1_v2(F1 deleting keys 1 & 2)
    // Batch 3 (after rebase): (3,"a",300) -> F4 + DV(F_compacted deleting BOTH key 1 & key 3)
    for (keys, tenants, values) in [
        (vec![1_i64, 2, 3], vec!["a", "a", "a"], vec![10_i64, 20, 30]),
        (vec![2, 4], vec!["a", "a"], vec![200, 40]),
        (vec![1, 5], vec!["a", "a"], vec![100, 50]),
        (vec![3], vec!["a"], vec![300]),
    ] {
        producer
            .produce(RecordBatch::try_new(
                source.clone(),
                vec![
                    Arc::new(Int64Array::from(keys)),
                    Arc::new(StringArray::from(tenants)),
                    Arc::new(Int64Array::from(values)),
                ],
            )?)
            .await?;
        producer.flush().await?;
    }
    producer.close().await?;

    let index = TableIndex::open("pk-index", store.clone(), 1, rng.clone(), clock.clone()).await?;
    let mut accepted_wal_deltas = Vec::new();

    // Materialize batches 0, 1, 2 (0 & 1 reconciled at S_base, batch 2 unreconciled).
    let mut materialized_files = Vec::new();
    for start in 0..3_u64 {
        let token = upsert_token(&table, &rng)?;
        let res = upsert::run(
            &table,
            wal.clone(),
            store.clone(),
            &token,
            WalRange {
                start,
                end: start + 1,
            },
            0,
            &index,
            &heartbeat,
            rng.clone(),
            ct.clone(),
        )
        .await?;
        let delta = delta_ref(&res)?;
        index.apply(&delta).await?;
        accepted_wal_deltas.push(delta);
        materialized_files.push(res);
    }

    let f1_path = materialized_files[0].data_files[0].path.clone();

    // Write an externally compacted Parquet file for F1 (at S_base, only key 2 was deleted,
    // so compacted file has [(3,"a",30), (1,"a",10)] in reversed column order: value, tenant, key).
    let compacted_path = "memory://upsert/data/external-compacted.parquet".to_owned();
    let compacted_schema = Arc::new(ArrowSchema::new(vec![
        Field::new("value", DataType::Int64, false).with_metadata(HashMap::from([(
            PARQUET_FIELD_ID_META_KEY.into(),
            "3".into(),
        )])),
        Field::new("tenant_renamed", DataType::Utf8, false).with_metadata(HashMap::from([(
            PARQUET_FIELD_ID_META_KEY.into(),
            "2".into(),
        )])),
        Field::new("key_renamed", DataType::Int64, false).with_metadata(HashMap::from([(
            PARQUET_FIELD_ID_META_KEY.into(),
            "1".into(),
        )])),
    ]));
    let compacted_batch = RecordBatch::try_new(
        compacted_schema.clone(),
        vec![
            Arc::new(Int64Array::from(vec![30_i64, 10])),
            Arc::new(StringArray::from(vec!["a", "a"])),
            Arc::new(Int64Array::from(vec![3_i64, 1])),
        ],
    )?;
    let mut parquet_buf = Vec::new();
    {
        let mut writer = ArrowWriter::try_new(&mut parquet_buf, compacted_schema, None)?;
        writer.write(&compacted_batch)?;
        writer.close()?;
    }
    let compacted_size = parquet_buf.len() as u64;
    table
        .file_io()
        .new_output(&compacted_path)?
        .write(parquet_buf.into())
        .await?;

    let pending_rebase = PendingRebase {
        id: Uuid::from_u128(999),
        base_revision: 2,
        base_snapshot_id: Some(10),
        target_snapshot_id: 11,
        target_schema_id: 0,
        removed_data_files: vec![f1_path],
        added_data_files: vec![ExternalDataFile {
            metadata: DataFileMetadata {
                path: compacted_path.clone(),
                format: DataFileFormat::Parquet,
                size: compacted_size,
                num_rows: 2,
                partition_spec_id: 0,
                partition: BTreeMap::new(),
                sort_order_id: None,
                column_sizes: BTreeMap::new(),
                value_counts: BTreeMap::new(),
                null_value_counts: BTreeMap::new(),
                nan_value_counts: BTreeMap::new(),
                lower_bounds: BTreeMap::new(),
                upper_bounds: BTreeMap::new(),
            },
            schema_id: 0,
        }],
        removed_delete_files: Vec::new(),
        added_delete_files: Vec::new(),
    };

    // Run rebase; exact attempt retry must return the exact same prepared RebaseResult.
    let rebase_token = upsert_token(&table, &rng)?;
    let rebase_res = rebase::run(
        &table,
        &rebase_token,
        &pending_rebase,
        3,
        &index,
        &heartbeat,
        rng.clone(),
        ct.clone(),
    )
    .await?;
    let retried_res = rebase::run(
        &table,
        &rebase_token,
        &pending_rebase,
        3,
        &index,
        &heartbeat,
        rng.clone(),
        ct.clone(),
    )
    .await?;
    assert_eq!(rebase_res, retried_res);

    // Row 1 in compacted file is key 1 (overwritten in unreconciled batch 2), so DV deletes [1].
    assert_eq!(rebase_res.deletion_vectors.len(), 1);
    let compacted_dv = &rebase_res.deletion_vectors[0];
    assert!(compacted_dv.previous.is_none());
    assert_eq!(compacted_dv.current.target_file, compacted_path);
    insta::assert_compact_debug_snapshot!(
        vector_positions(&table, &compacted_dv.current).await?,
        @"[1]"
    );

    // Simulate crash before local apply_rebase, reopen with newer epoch, and recover!
    index.close().await?;
    let recovered =
        TableIndex::open("pk-index", store.clone(), 2, rng.clone(), clock.clone()).await?;
    let rebase_delta = IndexRebaseDelta {
        id: rebase_res.index_delta,
        seq: 1,
        applied_through: 3,
    };
    recovered
        .recover(&AcceptedIndexDelta::Rebase(rebase_delta))
        .await?;
    assert_eq!(recovered.rebase_seq().await?, 1);

    // Now materialize batch 3 updating key 3 -> must target compacted_path and cumulatively delete [0, 1]!
    let next_token = upsert_token(&table, &rng)?;
    let batch3 = upsert::run(
        &table,
        wal.clone(),
        store.clone(),
        &next_token,
        WalRange { start: 3, end: 4 },
        0,
        &recovered,
        &heartbeat,
        rng,
        ct,
    )
    .await?;
    assert_eq!(batch3.deletion_vectors.len(), 1);
    let updated_dv = &batch3.deletion_vectors[0];
    assert_eq!(updated_dv.previous.as_ref(), Some(&compacted_dv.current));
    assert_eq!(updated_dv.current.target_file, compacted_path);
    insta::assert_compact_debug_snapshot!(
        vector_positions(&table, &updated_dv.current).await?,
        @"[0, 1]"
    );

    recovered.close().await?;
    Ok(())
}
