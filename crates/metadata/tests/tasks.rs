mod common;

use std::{
    collections::{BTreeMap, HashMap},
    sync::Arc,
};

use chrono::DateTime;
use common::TestEnvironment;
use futures::{TryStreamExt, future::try_join_all};
use iceberg::spec::DataFileFormat;
use object_store::{ObjectStore, ObjectStoreExt, memory::InMemory};
use se_common::clock::SystemClock;
use se_metadata::{
    AcceptedIndexDelta, CHECKPOINT_INTERVAL_PROPERTY, CatalogId, ClaimedTask, DataFileMetadata,
    DeletionVectorMetadata, DeletionVectorReplacement, Error, IndexDelta,
    MAX_MATERIALIZATION_BATCHES, MAX_MATERIALIZATION_BYTES, MaterializationResult, Metadata,
    TaskClaim, TaskCompletion, WalRange,
};
use slatedb::Db;
use uuid::Uuid;

#[tokio::test]
async fn coalesces_same_schema_batches_and_preserves_concurrent_writes()
-> Result<(), Box<dyn std::error::Error>> {
    let mut env = TestEnvironment::new().await?;
    let catalog = CatalogId::from(Uuid::from_u128(1));
    let table = Uuid::from_u128(42);
    let worker = Uuid::from_u128(1);
    let other_worker = Uuid::from_u128(2);

    let ident = env.resolve(&catalog, table).await?;

    for schema in [3, 3, 7] {
        append_wal(&env.metadata, &catalog, table, schema, "wal").await?;
    }

    // First task coalesces the two schema-3 batches and stops before schema 7.
    env.clock.set(17_000);
    let first = env
        .metadata
        .claim_task(worker)
        .await?
        .ok_or("missing first task")?;

    assert_eq!(first.token.table_ident, ident);
    insta::assert_debug_snapshot!(first.eligible_at, @"
    Some(
        1970-01-01T00:00:16Z,
    )
    ");
    insta::assert_debug_snapshot!(first.task, @"
    Materialize {
        epoch: 1,
        range: WalRange {
            start: 0,
            end: 2,
        },
        schema_id: 3,
        last_index_delta: None,
    }
    ");

    // Same worker gets the same live assignment; other workers are excluded.
    assert_eq!(env.metadata.claim_task(worker).await?, Some(first.clone()));
    insta::assert_debug_snapshot!(env.metadata.claim_task(other_worker).await?, @"None");

    // Resolving again does not disturb the active assignment.
    env.resolve(&catalog, table).await?;

    let first_file = sample_data_file("data/first.parquet");
    let first_vector = sample_deletion_vector("deletes/first.puffin", &first_file.path, 2);
    let mut first_result = common::empty_materialization_result(&first)?;
    first_result.data_files.push(first_file.clone());
    first_result
        .deletion_vectors
        .push(DeletionVectorReplacement {
            previous: None,
            current: first_vector.clone(),
        });

    env.metadata
        .complete_task(
            &first.token,
            TaskCompletion::Materialize(first_result.clone()),
        )
        .await?;
    env.resolve(&catalog, table).await?;

    let remaining_sequences: Vec<u64> = env
        .metadata
        .wal_read_after(&catalog, table, None, 10)
        .await?
        .into_iter()
        .map(|batch| batch.sequence)
        .collect();
    insta::assert_compact_debug_snapshot!(remaining_sequences, @"[2]");

    // Reconciliation and the next schema's materialization can proceed in parallel.
    env.clock.set(32_000);
    let publication = env
        .metadata
        .claim_task(Uuid::from_u128(99))
        .await?
        .ok_or("missing publication")?;
    assert!(matches!(publication.task, ClaimedTask::Reconcile(_)));

    let second = env
        .metadata
        .claim_task(worker)
        .await?
        .ok_or("missing second task")?;
    insta::assert_debug_snapshot!(second.task, @"
    Materialize {
        epoch: 2,
        range: WalRange {
            start: 2,
            end: 3,
        },
        schema_id: 7,
        last_index_delta: None,
    }
    ");
    insta::assert_debug_snapshot!(env.metadata.claim_task(other_worker).await?, @"None");

    let second_file = sample_data_file("data/second.parquet");
    let next_vector = sample_deletion_vector("deletes/second.puffin", &first_file.path, 5);
    let mut second_result = common::empty_materialization_result(&second)?;
    second_result.index_delta = Some(second.token.attempt_id);
    second_result.data_files.push(second_file);
    second_result
        .deletion_vectors
        .push(DeletionVectorReplacement {
            previous: Some(first_vector),
            current: next_vector,
        });

    // A WAL append racing with completion must not be lost.
    tokio::try_join!(
        append_wal(&env.metadata, &catalog, table, 7, "arrived-during-task"),
        env.metadata
            .complete_task(&second.token, TaskCompletion::Materialize(second_result)),
    )?;

    env.clock.set(47_000);
    let third = env
        .metadata
        .claim_task(worker)
        .await?
        .ok_or("lost concurrent ingestion")?;
    assert_eq!(
        third.task,
        ClaimedTask::Materialize {
            epoch: 3,
            range: WalRange { start: 3, end: 4 },
            schema_id: 7,
            last_index_delta: Some(AcceptedIndexDelta::Materialize(IndexDelta {
                id: second.token.attempt_id,
                range: WalRange { start: 2, end: 3 },
            })),
        }
    );

    // Retrying an old completion neither acknowledges newer WAL nor releases a newer task.
    env.metadata
        .complete_task(
            &first.token,
            TaskCompletion::Materialize(first_result.clone()),
        )
        .await?;
    assert_eq!(env.metadata.claim_task(worker).await?, Some(third.clone()));

    env.reopen().await?;
    assert_eq!(env.metadata.claim_task(worker).await?, Some(third.clone()));
    env.metadata
        .complete_task(&first.token, TaskCompletion::Materialize(first_result))
        .await?;

    let state = env.metadata.debug_table(&catalog, table).await?;
    insta::assert_debug_snapshot!(state.files, @r#"
    [
        VersionedDataFile {
            metadata: DataFileMetadata {
                path: "data/first.parquet",
                format: Parquet,
                size: 1234,
                num_rows: 17,
                partition_spec_id: 2,
                partition: {
                    1000: Some(
                        [
                            5,
                            0,
                            0,
                            0,
                        ],
                    ),
                    1001: None,
                },
                sort_order_id: Some(
                    3,
                ),
                column_sizes: {
                    1: 120,
                },
                value_counts: {
                    1: 17,
                },
                null_value_counts: {
                    1: 2,
                },
                nan_value_counts: {
                    1: 0,
                },
                lower_bounds: {
                    1: [
                        4,
                        0,
                        0,
                        0,
                    ],
                },
                upper_bounds: {
                    1: [
                        99,
                        0,
                        0,
                        0,
                    ],
                },
            },
            schema_id: 3,
            added_revision: 1,
            removed_revision: None,
        },
        VersionedDataFile {
            metadata: DataFileMetadata {
                path: "data/second.parquet",
                format: Parquet,
                size: 1234,
                num_rows: 17,
                partition_spec_id: 2,
                partition: {
                    1000: Some(
                        [
                            5,
                            0,
                            0,
                            0,
                        ],
                    ),
                    1001: None,
                },
                sort_order_id: Some(
                    3,
                ),
                column_sizes: {
                    1: 120,
                },
                value_counts: {
                    1: 17,
                },
                null_value_counts: {
                    1: 2,
                },
                nan_value_counts: {
                    1: 0,
                },
                lower_bounds: {
                    1: [
                        4,
                        0,
                        0,
                        0,
                    ],
                },
                upper_bounds: {
                    1: [
                        99,
                        0,
                        0,
                        0,
                    ],
                },
            },
            schema_id: 7,
            added_revision: 2,
            removed_revision: None,
        },
    ]
    "#);
    insta::assert_debug_snapshot!(state.deletion_vectors, @r#"
    [
        VersionedDeletionVector {
            metadata: DeletionVectorMetadata {
                puffin_path: "deletes/first.puffin",
                target_file: "data/first.parquet",
                cardinality: 2,
                file_size: 90,
                offset: 10,
                length: 30,
            },
            added_revision: 1,
            removed_revision: Some(
                2,
            ),
        },
        VersionedDeletionVector {
            metadata: DeletionVectorMetadata {
                puffin_path: "deletes/second.puffin",
                target_file: "data/first.parquet",
                cardinality: 5,
                file_size: 90,
                offset: 10,
                length: 30,
            },
            added_revision: 2,
            removed_revision: None,
        },
    ]
    "#);
    insta::assert_compact_debug_snapshot!(
        (
            state.state.desired_revision,
            state.state.reconciled_revision,
            state.state.materialized_next,
        ),
        @"(2, 0, 3)"
    );

    env.metadata
        .complete_task(
            &third.token,
            TaskCompletion::Materialize(common::empty_materialization_result(&third)?),
        )
        .await?;

    let final_state = env.metadata.debug_table(&catalog, table).await?;
    insta::assert_compact_debug_snapshot!(
        (
            final_state.state.desired_revision,
            final_state.state.reconciled_revision,
            final_state.state.materialized_next,
        ),
        @"(3, 0, 4)"
    );
    assert_eq!(final_state.files, state.files);
    assert_eq!(final_state.deletion_vectors, state.deletion_vectors);
    insta::assert_debug_snapshot!(env.metadata.claim_task(worker).await?, @"None");
    insta::assert_debug_snapshot!(
        env.metadata.wal_read_after(&catalog, table, None, 10).await?,
        @"[]"
    );

    env.metadata.close().await?;

    Ok(())
}

#[tokio::test]
async fn rejects_invalid_file_and_deletion_vector_results_without_mutating_state()
-> Result<(), Box<dyn std::error::Error>> {
    let TestEnvironment {
        metadata,
        server,
        clock,
        ..
    } = TestEnvironment::new().await?;
    let catalog = CatalogId::from(Uuid::from_u128(1));
    let table = Uuid::from_u128(42);
    let worker = Uuid::from_u128(1);

    common::resolve(&metadata, &server, &catalog, table).await?;
    append_wal(&metadata, &catalog, table, 3, "wal/0").await?;
    append_wal(&metadata, &catalog, table, 7, "wal/1").await?;

    // Seed revision 1 with one data file (17 rows) and one deletion vector (cardinality 2).
    clock.set(16_000);
    let first = metadata
        .claim_task(worker)
        .await?
        .ok_or("missing first task")?;
    let first_file = sample_data_file("data/first.parquet");
    let first_vector = sample_deletion_vector("deletes/first.puffin", &first_file.path, 2);
    let mut first_result = common::empty_materialization_result(&first)?;
    first_result.data_files.push(first_file.clone());
    first_result
        .deletion_vectors
        .push(DeletionVectorReplacement {
            previous: None,
            current: first_vector.clone(),
        });
    metadata
        .complete_task(&first.token, TaskCompletion::Materialize(first_result))
        .await?;

    // Hold reconciliation on another worker and claim revision 2's materialization.
    clock.set(31_000);
    let _reconcile = metadata
        .claim_task(Uuid::from_u128(99))
        .await?
        .ok_or("missing reconciliation")?;
    let second = metadata
        .claim_task(worker)
        .await?
        .ok_or("missing second task")?;

    let second_file = sample_data_file("data/second.parquet");
    let valid = MaterializationResult {
        data_files: vec![second_file.clone()],
        deletion_vectors: vec![DeletionVectorReplacement {
            previous: Some(first_vector.clone()),
            current: sample_deletion_vector("deletes/second.puffin", &first_file.path, 5),
        }],
        ..common::empty_materialization_result(&second)?
    };

    let mut missing_previous = valid.clone();
    missing_previous.deletion_vectors[0].previous = None;

    let mut wrong_previous = valid.clone();
    wrong_previous.deletion_vectors[0].previous = Some(sample_deletion_vector(
        "deletes/stale.puffin",
        &first_file.path,
        2,
    ));

    let mut unknown_target = valid.clone();
    unknown_target.deletion_vectors[0].current.target_file = "missing.parquet".into();
    unknown_target.deletion_vectors[0].previous = None;

    let mut duplicate_data_file = valid.clone();
    duplicate_data_file.data_files.push(second_file);

    let mut duplicate_vector_target = valid.clone();
    duplicate_vector_target
        .deletion_vectors
        .push(duplicate_vector_target.deletion_vectors[0].clone());

    let mut reused_existing_path = valid.clone();
    reused_existing_path.data_files.push(first_file);

    let mut cardinality_exceeds_rows = valid.clone();
    cardinality_exceeds_rows.deletion_vectors[0]
        .current
        .cardinality = 18;

    let mut cardinality_decreases = valid.clone();
    cardinality_decreases.deletion_vectors[0]
        .current
        .cardinality = 1;

    let before = serde_json::to_value(metadata.debug_table(&catalog, table).await?)?;
    let mut outcomes = Vec::new();

    for (label, invalid) in [
        ("missing_previous", missing_previous),
        ("wrong_previous", wrong_previous),
        ("unknown_target", unknown_target),
        ("duplicate_data_file", duplicate_data_file),
        ("duplicate_vector_target", duplicate_vector_target),
        ("reused_existing_path", reused_existing_path),
        ("cardinality_exceeds_rows", cardinality_exceeds_rows),
        ("cardinality_decreases", cardinality_decreases),
    ] {
        let err = metadata
            .complete_task(&second.token, TaskCompletion::Materialize(invalid))
            .await
            .err();
        outcomes.push((label, format!("{err:?}")));
        assert_eq!(
            serde_json::to_value(metadata.debug_table(&catalog, table).await?)?,
            before
        );
    }

    insta::assert_debug_snapshot!(outcomes, @r#"
    [
        (
            "missing_previous",
            "Some(InvalidTaskResult)",
        ),
        (
            "wrong_previous",
            "Some(InvalidTaskResult)",
        ),
        (
            "unknown_target",
            "Some(InvalidTaskResult)",
        ),
        (
            "duplicate_data_file",
            "Some(InvalidTaskResult)",
        ),
        (
            "duplicate_vector_target",
            "Some(InvalidTaskResult)",
        ),
        (
            "reused_existing_path",
            "Some(InvalidTaskResult)",
        ),
        (
            "cardinality_exceeds_rows",
            "Some(InvalidTaskResult)",
        ),
        (
            "cardinality_decreases",
            "Some(InvalidTaskResult)",
        ),
    ]
    "#);

    metadata.close().await?;

    Ok(())
}

#[tokio::test]
async fn isolates_materialized_files_and_vectors_across_catalogs_and_tables()
-> Result<(), Box<dyn std::error::Error>> {
    let TestEnvironment {
        metadata,
        server,
        clock,
        ..
    } = TestEnvironment::new().await?;
    let catalog = CatalogId::from(Uuid::from_u128(1));
    let table = Uuid::from_u128(42);
    let worker = Uuid::from_u128(1);

    let file = sample_data_file("data/shared.parquet");
    let vector = sample_deletion_vector("deletes/shared.puffin", &file.path, 2);

    common::resolve(&metadata, &server, &catalog, table).await?;
    append_wal(&metadata, &catalog, table, 3, "wal/0").await?;
    clock.set(16_000);
    let first = metadata
        .claim_task(worker)
        .await?
        .ok_or("missing primary materialization")?;
    metadata
        .complete_task(
            &first.token,
            TaskCompletion::Materialize(MaterializationResult {
                data_files: vec![file.clone()],
                deletion_vectors: vec![DeletionVectorReplacement {
                    previous: None,
                    current: vector.clone(),
                }],
                ..common::empty_materialization_result(&first)?
            }),
        )
        .await?;

    // Hold primary table's reconciliation so it doesn't interfere with later claims.
    clock.set(21_000);
    let publication = metadata
        .claim_task(Uuid::from_u128(99))
        .await?
        .ok_or("missing publication")?;

    // Identical object paths in another catalog or another table have independent state.
    for (other_catalog, other_table) in [
        (CatalogId::from(Uuid::from_u128(2)), table),
        (catalog.clone(), Uuid::from_u128(43)),
    ] {
        metadata.heartbeat_task(&publication.token).await?;
        let primary_before = serde_json::to_value(metadata.debug_table(&catalog, table).await?)?;
        common::resolve(&metadata, &server, &other_catalog, other_table).await?;
        append_wal(&metadata, &other_catalog, other_table, 3, "wal").await?;
        clock.set(clock.now().timestamp_millis() + 15_000);

        let task = claim_materialization(&metadata, worker).await?;
        metadata
            .complete_task(
                &task.token,
                TaskCompletion::Materialize(MaterializationResult {
                    data_files: vec![file.clone()],
                    deletion_vectors: vec![DeletionVectorReplacement {
                        previous: None,
                        current: vector.clone(),
                    }],
                    ..common::empty_materialization_result(&task)?
                }),
            )
            .await?;

        let isolated = metadata.debug_table(&other_catalog, other_table).await?;
        insta::allow_duplicates! {
            insta::assert_compact_debug_snapshot!(
                (isolated.files.len(), isolated.deletion_vectors.len(), isolated.deletion_vectors[0].removed_revision),
                @"(1, 1, None)"
            );
        }
        assert_eq!(
            serde_json::to_value(metadata.debug_table(&catalog, table).await?)?,
            primary_before
        );
    }

    metadata.close().await?;

    Ok(())
}

#[tokio::test]
async fn fences_expired_attempts_renews_heartbeats_and_retries_failures()
-> Result<(), Box<dyn std::error::Error>> {
    let TestEnvironment {
        metadata,
        server,
        clock,
        ..
    } = TestEnvironment::new().await?;
    let catalog = CatalogId::from(Uuid::from_u128(1));
    let table = Uuid::from_u128(42);
    let worker_a = Uuid::from_u128(1);
    let worker_b = Uuid::from_u128(2);

    common::resolve(&metadata, &server, &catalog, table).await?;
    append_wal(&metadata, &catalog, table, 3, "wal").await?;

    clock.set(16_000);
    let first = metadata.claim_task(worker_a).await?.ok_or("missing task")?;
    insta::assert_debug_snapshot!(first.task, @"
    Materialize {
        epoch: 1,
        range: WalRange {
            start: 0,
            end: 1,
        },
        schema_id: 3,
        last_index_delta: None,
    }
    ");

    // Heartbeat 1ms before the 30s lease expiry keeps the assignment alive.
    clock.set(45_999);
    let renewed = metadata.heartbeat_task(&first.token).await?;
    assert_eq!(renewed.token, first.token);

    clock.set(46_000);
    insta::assert_debug_snapshot!(metadata.claim_task(worker_b).await?, @"None");

    // Once the renewed lease expires at 75_999, all calls from the stale attempt are fenced.
    clock.set(75_999);
    insta::assert_compact_debug_snapshot!(
        metadata.heartbeat_task(&first.token).await.err(),
        @"Some(TaskFenced)"
    );
    insta::assert_compact_debug_snapshot!(
        metadata
            .complete_task(
                &first.token,
                TaskCompletion::Materialize(common::empty_materialization_result(&first)?),
            )
            .await
            .err(),
        @"Some(TaskFenced)"
    );

    let second = metadata
        .claim_task(worker_b)
        .await?
        .ok_or("expired work not recovered")?;
    insta::assert_debug_snapshot!(second.task, @"
    Materialize {
        epoch: 2,
        range: WalRange {
            start: 0,
            end: 1,
        },
        schema_id: 3,
        last_index_delta: None,
    }
    ");
    insta::assert_compact_debug_snapshot!(
        metadata
            .fail_task(&first.token, se_metadata::TaskFailureCode::StorageError)
            .await
            .err(),
        @"Some(TaskFenced)"
    );

    // Explicit failure fences the attempt and enforces exponential backoff (10s on 2nd failure after expired lease).
    metadata
        .fail_task(&second.token, se_metadata::TaskFailureCode::StorageError)
        .await?;
    insta::assert_compact_debug_snapshot!(
        metadata
            .complete_task(
                &second.token,
                TaskCompletion::Materialize(common::empty_materialization_result(&second)?),
            )
            .await
            .err(),
        @"Some(TaskFenced)"
    );

    clock.set(85_998);
    insta::assert_debug_snapshot!(metadata.claim_task(worker_a).await?, @"None");

    clock.set(85_999);
    let third = metadata
        .claim_task(worker_a)
        .await?
        .ok_or("retry missing")?;
    insta::assert_debug_snapshot!(third.task, @"
    Materialize {
        epoch: 3,
        range: WalRange {
            start: 0,
            end: 1,
        },
        schema_id: 3,
        last_index_delta: None,
    }
    ");

    metadata
        .complete_task(
            &third.token,
            TaskCompletion::Materialize(common::empty_materialization_result(&third)?),
        )
        .await?;
    insta::assert_debug_snapshot!(metadata.claim_task(worker_a).await?, @"None");

    metadata.close().await?;

    Ok(())
}

#[tokio::test]
async fn concurrent_claims_enforce_worker_and_table_exclusivity()
-> Result<(), Box<dyn std::error::Error>> {
    let TestEnvironment {
        metadata,
        server,
        clock,
        ..
    } = TestEnvironment::new().await?;
    let catalog = CatalogId::from(Uuid::from_u128(1));

    for table in [42, 43] {
        common::resolve(&metadata, &server, &catalog, Uuid::from_u128(table)).await?;
        append_wal(&metadata, &catalog, Uuid::from_u128(table), 1, "wal").await?;
    }

    // Concurrent claims from the same worker return the same single assignment.
    clock.set(16_000);
    let same_worker = try_join_all((0..8).map(|_| metadata.claim_task(Uuid::from_u128(1)))).await?;
    for assignment in &same_worker {
        assert_eq!(assignment, &same_worker[0]);
    }
    let first = same_worker[0].as_ref().ok_or("missing first assignment")?;

    // Concurrent claims from other workers can only claim the one remaining table.
    let claims = try_join_all((2..10).map(|id| metadata.claim_task(Uuid::from_u128(id)))).await?;
    insta::assert_debug_snapshot!(claims.iter().flatten().count(), @"1");

    let other = claims
        .into_iter()
        .flatten()
        .next()
        .ok_or("missing other table")?;
    assert_ne!(first.token.table_uuid, other.token.table_uuid);

    // Recovering an expired table must not erase its former worker's newer assignment.
    clock.set(17_000);
    let third_table = Uuid::from_u128(44);
    common::resolve(&metadata, &server, &catalog, third_table).await?;
    append_wal(&metadata, &catalog, third_table, 1, "new-table").await?;

    clock.set(46_000);
    let newer = metadata
        .claim_task(Uuid::from_u128(1))
        .await?
        .ok_or("missing newer work")?;
    assert_eq!(newer.token.table_uuid, third_table);

    let recovered = metadata
        .claim_task(Uuid::from_u128(11))
        .await?
        .ok_or("missing expired work")?;
    assert_eq!(recovered.token.table_uuid, first.token.table_uuid);
    assert_eq!(metadata.claim_task(Uuid::from_u128(1)).await?, Some(newer));

    metadata.close().await?;

    Ok(())
}

#[tokio::test]
async fn rejects_wrong_ranges_schemas_and_worker_tokens_without_losing_work()
-> Result<(), Box<dyn std::error::Error>> {
    let TestEnvironment {
        metadata,
        server,
        clock,
        ..
    } = TestEnvironment::new().await?;
    let catalog = CatalogId::from(Uuid::from_u128(1));
    let table = Uuid::from_u128(42);

    common::resolve(&metadata, &server, &catalog, table).await?;
    append_wal(&metadata, &catalog, table, 3, "wal").await?;

    clock.set(16_000);
    let task = metadata
        .claim_task(Uuid::from_u128(1))
        .await?
        .ok_or("missing task")?;
    let valid = common::empty_materialization_result(&task)?;

    let mut wrong_range = valid.clone();
    wrong_range.range.end += 1;
    insta::assert_compact_debug_snapshot!(
        metadata
            .complete_task(&task.token, TaskCompletion::Materialize(wrong_range))
            .await
            .err(),
        @"Some(InvalidTaskResult)"
    );

    let mut wrong_schema = valid.clone();
    wrong_schema.schema_id += 1;
    insta::assert_compact_debug_snapshot!(
        metadata
            .complete_task(&task.token, TaskCompletion::Materialize(wrong_schema))
            .await
            .err(),
        @"Some(InvalidTaskResult)"
    );

    let mut wrong_worker = task.token.clone();
    wrong_worker.worker_id = Uuid::from_u128(99);
    insta::assert_compact_debug_snapshot!(
        metadata
            .complete_task(&wrong_worker, TaskCompletion::Materialize(valid.clone()))
            .await
            .err(),
        @"Some(TaskFenced)"
    );

    insta::assert_debug_snapshot!(
        metadata.wal_read_after(&catalog, table, None, 10).await?.len(),
        @"1"
    );

    metadata
        .complete_task(&task.token, TaskCompletion::Materialize(valid.clone()))
        .await?;

    // Retrying with an altered result after completion is rejected.
    let mut altered = valid;
    altered.schema_id += 1;
    insta::assert_compact_debug_snapshot!(
        metadata
            .complete_task(&task.token, TaskCompletion::Materialize(altered))
            .await
            .err(),
        @"Some(InvalidTaskResult)"
    );
    insta::assert_debug_snapshot!(metadata.claim_task(Uuid::from_u128(1)).await?, @"None");

    metadata.close().await?;

    Ok(())
}

#[tokio::test]
async fn last_index_delta_is_validated_and_propagated_across_claims()
-> Result<(), Box<dyn std::error::Error>> {
    let env = TestEnvironment::new().await?;
    let catalog = CatalogId::from(Uuid::from_u128(1));
    let table = Uuid::from_u128(42);
    let worker = Uuid::from_u128(1);

    env.resolve(&catalog, table).await?;
    // Different schemas produce three assignments: [0..2], [2..3], [3..4].
    for schema in [3, 3, 4, 5] {
        append_wal(&env.metadata, &catalog, table, schema, "wal").await?;
    }

    env.clock.set(16_000);
    let first = env
        .metadata
        .claim_task(worker)
        .await?
        .ok_or("missing first task")?;
    insta::assert_debug_snapshot!(
        env.metadata
            .debug_table(&catalog, table)
            .await?
            .state
            .last_index_delta,
        @"None"
    );

    // Index delta ID must match the assignment's attempt_id.
    let mut first_result = common::empty_materialization_result(&first)?;
    first_result.index_delta = Some(Uuid::nil());
    insta::assert_compact_debug_snapshot!(
        env.metadata
            .complete_task(&first.token, TaskCompletion::Materialize(first_result.clone()))
            .await
            .err(),
        @"Some(InvalidTaskResult)"
    );
    insta::assert_debug_snapshot!(
        env.metadata
            .debug_table(&catalog, table)
            .await?
            .state
            .last_index_delta,
        @"None"
    );

    first_result.index_delta = Some(first.token.attempt_id);
    env.metadata
        .complete_task(
            &first.token,
            TaskCompletion::Materialize(first_result.clone()),
        )
        .await?;

    env.clock.set(31_000);
    let _reconcile = env
        .metadata
        .claim_task(Uuid::from_u128(2))
        .await?
        .ok_or("missing reconciliation")?;
    let second = env
        .metadata
        .claim_task(worker)
        .await?
        .ok_or("missing second task")?;

    let first_delta = AcceptedIndexDelta::Materialize(IndexDelta {
        id: first.token.attempt_id,
        range: first_result.range,
    });
    assert_eq!(
        env.metadata
            .debug_table(&catalog, table)
            .await?
            .state
            .last_index_delta,
        Some(first_delta.clone())
    );
    assert_eq!(
        second.task,
        ClaimedTask::Materialize {
            epoch: 2,
            range: WalRange { start: 2, end: 3 },
            schema_id: 4,
            last_index_delta: Some(first_delta),
        }
    );

    let mut second_result = common::empty_materialization_result(&second)?;
    second_result.index_delta = Some(second.token.attempt_id);
    env.metadata
        .complete_task(
            &second.token,
            TaskCompletion::Materialize(second_result.clone()),
        )
        .await?;

    env.clock.set(46_000);
    let third = env
        .metadata
        .claim_task(worker)
        .await?
        .ok_or("missing third task")?;
    let second_delta = AcceptedIndexDelta::Materialize(IndexDelta {
        id: second.token.attempt_id,
        range: second_result.range,
    });
    assert_eq!(
        env.metadata
            .debug_table(&catalog, table)
            .await?
            .state
            .last_index_delta,
        Some(second_delta.clone())
    );
    assert_eq!(
        third.task,
        ClaimedTask::Materialize {
            epoch: 3,
            range: WalRange { start: 3, end: 4 },
            schema_id: 5,
            last_index_delta: Some(second_delta),
        }
    );

    env.metadata.close().await?;

    Ok(())
}

#[tokio::test]
async fn index_delta_receipts_survive_restarts_and_fence_stale_attempts()
-> Result<(), Box<dyn std::error::Error>> {
    let mut env = TestEnvironment::new().await?;
    let catalog = CatalogId::from(Uuid::from_u128(1));
    let table = Uuid::from_u128(42);
    let worker = Uuid::from_u128(1);

    env.resolve(&catalog, table).await?;
    for schema in [3, 3, 4] {
        append_wal(&env.metadata, &catalog, table, schema, "wal").await?;
    }

    env.clock.set(16_000);
    let first = env
        .metadata
        .claim_task(worker)
        .await?
        .ok_or("missing first task")?;
    let mut first_result = common::empty_materialization_result(&first)?;
    first_result.index_delta = Some(first.token.attempt_id);
    env.metadata
        .complete_task(
            &first.token,
            TaskCompletion::Materialize(first_result.clone()),
        )
        .await?;

    let expected = Some(AcceptedIndexDelta::Materialize(IndexDelta {
        id: first.token.attempt_id,
        range: first_result.range,
    }));

    env.clock.set(31_000);
    let _reconcile = env
        .metadata
        .claim_task(Uuid::from_u128(2))
        .await?
        .ok_or("missing reconciliation")?;
    let second = env
        .metadata
        .claim_task(worker)
        .await?
        .ok_or("missing second task")?;

    // Retrying an old completion is a no-op; mismatches on the receipt are rejected.
    let before = serde_json::to_value(env.metadata.debug_table(&catalog, table).await?)?;
    env.metadata
        .complete_task(
            &first.token,
            TaskCompletion::Materialize(first_result.clone()),
        )
        .await?;
    assert_eq!(
        serde_json::to_value(env.metadata.debug_table(&catalog, table).await?)?,
        before
    );

    let mut mismatch = first_result.clone();
    mismatch.index_delta = None;
    insta::assert_compact_debug_snapshot!(
        env.metadata
            .complete_task(&first.token, TaskCompletion::Materialize(mismatch))
            .await
            .err(),
        @"Some(InvalidTaskResult)"
    );

    let mut wrong_token = first.token.clone();
    wrong_token.worker_id = Uuid::nil();
    insta::assert_compact_debug_snapshot!(
        env.metadata
            .complete_task(&wrong_token, TaskCompletion::Materialize(first_result.clone()))
            .await
            .err(),
        @"Some(InvalidTaskResult)"
    );

    // Accepted deltas and completion receipts survive restart; expired attempts are fenced.
    env.clock.set(61_000);
    env.reopen().await?;
    env.metadata
        .complete_task(&first.token, TaskCompletion::Materialize(first_result))
        .await?;
    assert_eq!(
        env.metadata
            .debug_table(&catalog, table)
            .await?
            .state
            .last_index_delta,
        expected
    );
    insta::assert_compact_debug_snapshot!(
        env.metadata
            .complete_task(
                &second.token,
                TaskCompletion::Materialize(common::empty_materialization_result(&second)?),
            )
            .await
            .err(),
        @"Some(TaskFenced)"
    );

    // Recovering the expired task still sees the prior delta; completing without a delta is idempotent.
    let recovered = env
        .metadata
        .claim_task(worker)
        .await?
        .ok_or("missing recovered task")?;
    assert_eq!(
        recovered.task,
        ClaimedTask::Materialize {
            epoch: 3,
            range: WalRange { start: 2, end: 3 },
            schema_id: 4,
            last_index_delta: expected.clone(),
        }
    );

    let append_result = common::empty_materialization_result(&recovered)?;
    env.metadata
        .complete_task(
            &recovered.token,
            TaskCompletion::Materialize(append_result.clone()),
        )
        .await?;
    env.metadata
        .complete_task(&recovered.token, TaskCompletion::Materialize(append_result))
        .await?;
    assert_eq!(
        env.metadata
            .debug_table(&catalog, table)
            .await?
            .state
            .last_index_delta,
        expected
    );

    env.metadata.close().await?;

    Ok(())
}

#[tokio::test]
async fn completion_retry_waits_for_durable_acceptance() -> Result<(), Box<dyn std::error::Error>> {
    let TestEnvironment {
        store,
        secrets,
        rng,
        clock,
        server,
        metadata,
        ..
    } = TestEnvironment::new().await?;
    let catalog = CatalogId::from(Uuid::from_u128(1));
    let table = Uuid::from_u128(42);

    common::resolve(&metadata, &server, &catalog, table).await?;
    append_wal(&metadata, &catalog, table, 0, "wal").await?;

    clock.set(16_000);
    let assignment = metadata
        .claim_task(Uuid::from_u128(1))
        .await?
        .ok_or("missing task")?;
    metadata.close().await?;

    // Disable background flushing so a visible receipt is not necessarily durable yet.
    let db = Db::builder("metadata", store.clone())
        .with_settings(slatedb::config::Settings {
            flush_interval: None,
            ..Default::default()
        })
        .build()
        .await?;
    let metadata = Metadata::from_db(db, secrets.clone(), rng.clone(), clock.clone()).await?;
    let mut result = common::empty_materialization_result(&assignment)?;
    result.index_delta = Some(assignment.token.attempt_id);

    let completing = {
        let metadata = metadata.clone();
        let assignment = assignment.clone();
        let result = result.clone();
        tokio::spawn(async move {
            metadata
                .complete_task(&assignment.token, TaskCompletion::Materialize(result))
                .await
        })
    };

    let expected = Some(AcceptedIndexDelta::Materialize(IndexDelta {
        id: assignment.token.attempt_id,
        range: result.range,
    }));
    let mut visible = false;
    for _ in 0..10_000 {
        if metadata
            .debug_table(&catalog, table)
            .await?
            .state
            .last_index_delta
            == expected
        {
            visible = true;
            break;
        }
        tokio::task::yield_now().await;
    }
    assert!(
        visible && !completing.is_finished(),
        "fixture did not expose an acceptance awaiting durability"
    );

    // Retry must flush durability before returning Ok.
    metadata
        .complete_task(&assignment.token, TaskCompletion::Materialize(result))
        .await?;

    // Snapshot raw object-store state before graceful close to simulate a crash.
    let crashed = Arc::new(InMemory::new());
    let mut objects = store.list(None);
    while let Some(object) = objects.try_next().await? {
        let bytes = store.get(&object.location).await?.bytes().await?;
        crashed.put(&object.location, bytes.into()).await?;
    }

    let recovered =
        Metadata::from_db(Db::open("metadata", crashed).await?, secrets, rng, clock).await?;
    assert_eq!(
        recovered
            .debug_table(&catalog, table)
            .await?
            .state
            .last_index_delta,
        expected
    );
    insta::assert_debug_snapshot!(
        recovered.wal_read_after(&catalog, table, None, 10).await?,
        @"[]"
    );

    completing.await??;
    recovered.close().await?;
    metadata.close().await?;

    Ok(())
}

#[tokio::test]
async fn checkpoint_interval_batches_writes_and_survives_restarts()
-> Result<(), Box<dyn std::error::Error>> {
    for (value, seconds) in [(None, 60), (Some("15"), 15), (Some("900"), 900)] {
        let mut env = TestEnvironment::new().await?;
        let catalog = CatalogId::from(Uuid::from_u128(1));
        let table = Uuid::from_u128(42);
        let worker = Uuid::from_u128(1);
        let properties = value
            .map(|value: &str| HashMap::from([(CHECKPOINT_INTERVAL_PROPERTY.into(), value.into())]))
            .unwrap_or_default();

        env.resolve_with_properties(&catalog, table, properties)
            .await?;
        append_wal(&env.metadata, &catalog, table, 3, "first").await?;

        let first_due = 1_000 + seconds * 1_000;
        let task = env.metadata.claim_task(worker).await?;
        insta::allow_duplicates! {
            insta::assert_debug_snapshot!(task, @"None");
        }

        env.clock.set(first_due - 1);
        let task = env.metadata.claim_task(worker).await?;
        insta::allow_duplicates! {
            insta::assert_debug_snapshot!(task, @"None");
        }

        // More writes join the batch without pushing its deadline back, surviving restarts.
        append_wal(&env.metadata, &catalog, table, 3, "second").await?;
        env.reopen().await?;

        env.clock.set(first_due);
        let first = env
            .metadata
            .claim_task(worker)
            .await?
            .ok_or("missing first checkpoint")?;
        insta::allow_duplicates! {
            insta::assert_debug_snapshot!(first.task, @"
            Materialize {
                epoch: 1,
                range: WalRange {
                    start: 0,
                    end: 2,
                },
                schema_id: 3,
                last_index_delta: None,
            }
            ");
        }

        // Writes arriving during materialization also wait for the next checkpoint interval.
        append_wal(&env.metadata, &catalog, table, 7, "third").await?;
        env.metadata
            .complete_task(
                &first.token,
                TaskCompletion::Materialize(common::empty_materialization_result(&first)?),
            )
            .await?;

        let second_due = first_due + seconds * 1_000;
        let task = env.metadata.claim_task(worker).await?;
        insta::allow_duplicates! {
            insta::assert_debug_snapshot!(task, @"None");
        }

        // Publication is independent of checkpoint pacing.
        env.clock.set(second_due - 1);
        let publication = env
            .metadata
            .claim_task(Uuid::from_u128(2))
            .await?
            .ok_or("missing publication")?;
        assert!(matches!(publication.task, ClaimedTask::Reconcile(_)));

        let task = common::claim_foreground(&env.metadata, worker).await?;
        insta::allow_duplicates! {
            insta::assert_debug_snapshot!(task, @"None");
        }

        env.clock.set(second_due);
        let second = common::claim_foreground(&env.metadata, worker)
            .await?
            .ok_or("missing second checkpoint")?;
        insta::allow_duplicates! {
            insta::assert_debug_snapshot!(second.task, @"
            Materialize {
                epoch: 2,
                range: WalRange {
                    start: 2,
                    end: 3,
                },
                schema_id: 7,
                last_index_delta: None,
            }
            ");
        }

        env.metadata
            .complete_task(
                &second.token,
                TaskCompletion::Materialize(common::empty_materialization_result(&second)?),
            )
            .await?;
        env.metadata.close().await?;
    }

    Ok(())
}

#[tokio::test]
async fn checkpoint_interval_is_validated_and_refreshed_on_resolve()
-> Result<(), Box<dyn std::error::Error>> {
    let env = TestEnvironment::new().await?;
    let catalog = CatalogId::from(Uuid::from_u128(1));
    let table = Uuid::from_u128(42);

    let mut invalid_errors = Vec::new();
    for value in [
        "-1",
        "901",
        "1.5",
        "",
        "invalid",
        "18446744073709551616",
        "18446744073709551615",
        "9223372036854775",
    ] {
        let error = env
            .resolve_with_properties(
                &catalog,
                table,
                HashMap::from([(CHECKPOINT_INTERVAL_PROPERTY.into(), value.into())]),
            )
            .await
            .unwrap_err();
        assert!(matches!(
            error.downcast_ref::<Error>(),
            Some(Error::InvalidCheckpointInterval(_))
        ));
        invalid_errors.push(error.to_string());
    }

    insta::assert_debug_snapshot!(invalid_errors, @r#"
    [
        "invalid airfoil.checkpoint.interval-sec: \"-1\"; expected whole seconds between 0 and 900 inclusive",
        "invalid airfoil.checkpoint.interval-sec: \"901\"; expected whole seconds between 0 and 900 inclusive",
        "invalid airfoil.checkpoint.interval-sec: \"1.5\"; expected whole seconds between 0 and 900 inclusive",
        "invalid airfoil.checkpoint.interval-sec: \"\"; expected whole seconds between 0 and 900 inclusive",
        "invalid airfoil.checkpoint.interval-sec: \"invalid\"; expected whole seconds between 0 and 900 inclusive",
        "invalid airfoil.checkpoint.interval-sec: \"18446744073709551616\"; expected whole seconds between 0 and 900 inclusive",
        "invalid airfoil.checkpoint.interval-sec: \"18446744073709551615\"; expected whole seconds between 0 and 900 inclusive",
        "invalid airfoil.checkpoint.interval-sec: \"9223372036854775\"; expected whole seconds between 0 and 900 inclusive",
    ]
    "#);

    let mut refreshed = Vec::new();
    for value in [Some("15"), None, Some("900")] {
        let properties = value
            .map(|value: &str| HashMap::from([(CHECKPOINT_INTERVAL_PROPERTY.into(), value.into())]))
            .unwrap_or_default();
        env.resolve_with_properties(&catalog, table, properties)
            .await?;
        refreshed.push(
            env.metadata
                .debug_table(&catalog, table)
                .await?
                .state
                .checkpoint_interval_sec,
        );
    }

    insta::assert_compact_debug_snapshot!(refreshed, @"[15, 60, 900]");

    env.metadata.close().await?;

    Ok(())
}

#[tokio::test]
async fn retry_backoff_grows_exponentially_caps_at_five_minutes_and_resets_on_completion()
-> Result<(), Box<dyn std::error::Error>> {
    let env = TestEnvironment::new().await?;
    let catalog = CatalogId::from(Uuid::from_u128(1));
    let table = Uuid::from_u128(42);
    let worker = Uuid::from_u128(1);

    env.resolve(&catalog, table).await?;
    append_wal(&env.metadata, &catalog, table, 1, "wal/0").await?;

    let mut now_ms = 16_000;
    let mut delays_sec = Vec::new();

    for _ in 0..8 {
        env.clock.set(now_ms);
        let task = env
            .metadata
            .claim_task(worker)
            .await?
            .ok_or("missing materialization")?;
        env.metadata
            .fail_task(&task.token, se_metadata::TaskFailureCode::CatalogError)
            .await?;

        let eligible_at = env
            .metadata
            .table_status(&catalog, table)
            .await?
            .ingestion
            .materialization
            .eligible_at
            .ok_or("missing retry eligible_at")?;
        let delay_ms = eligible_at.timestamp_millis() - now_ms;
        delays_sec.push(delay_ms / 1_000);

        env.clock.set(now_ms + delay_ms - 1);
        assert!(env.metadata.claim_task(worker).await?.is_none());

        now_ms += delay_ms;
    }

    insta::assert_compact_debug_snapshot!(delays_sec, @"[5, 10, 20, 40, 80, 160, 300, 300]");

    // Completing materialization resets failure history so a subsequent failure starts at 5s again.
    env.clock.set(now_ms);
    let recovered = env
        .metadata
        .claim_task(worker)
        .await?
        .ok_or("missing recovery materialization")?;
    common::complete_empty_materialization(&env.metadata, &recovered).await?;

    append_wal(&env.metadata, &catalog, table, 1, "wal/1").await?;
    now_ms += 15_000;
    env.clock.set(now_ms);
    let next = common::claim_foreground(&env.metadata, worker)
        .await?
        .ok_or("missing next foreground task")?;
    // Advance past any pending reconciliation to isolate the fresh materialization attempt.
    let next = if matches!(next.task, ClaimedTask::Reconcile(_)) {
        env.metadata
            .fail_task(&next.token, se_metadata::TaskFailureCode::CatalogError)
            .await?;
        common::claim_foreground(&env.metadata, worker)
            .await?
            .ok_or("missing fresh materialization")?
    } else {
        next
    };
    env.metadata
        .fail_task(&next.token, se_metadata::TaskFailureCode::CatalogError)
        .await?;

    let reset_eligible_at = env
        .metadata
        .table_status(&catalog, table)
        .await?
        .ingestion
        .materialization
        .eligible_at
        .ok_or("missing reset eligible_at")?;
    insta::assert_compact_debug_snapshot!((reset_eligible_at.timestamp_millis() - now_ms) / 1_000, @"5");

    env.metadata.close().await?;

    Ok(())
}

#[tokio::test]
async fn caps_materialization_ranges_by_batch_count_and_bytes_and_drains_backlog_immediately()
-> Result<(), Box<dyn std::error::Error>> {
    let env = TestEnvironment::new().await?;
    let catalog = CatalogId::from(Uuid::from_u128(1));
    let table = Uuid::from_u128(42);
    let worker = Uuid::from_u128(1);
    let ident = env.resolve(&catalog, table).await?;

    // 1. Append MAX_MATERIALIZATION_BATCHES + 10 small batches; first range caps at 256 batches.
    for idx in 0..(MAX_MATERIALIZATION_BATCHES + 10) {
        env.metadata
            .wal_append(
                &catalog,
                table,
                &ident,
                1,
                &format!("wal/{idx}"),
                DateTime::UNIX_EPOCH,
                64,
            )
            .await?;
    }

    env.clock.set(16_000);
    let first = env
        .metadata
        .claim_task(worker)
        .await?
        .ok_or("missing first capped claim")?;
    let ClaimedTask::Materialize { range: r1, .. } = first.task else {
        return Err("expected Materialize".into());
    };
    assert_eq!(
        r1,
        WalRange {
            start: 0,
            end: MAX_MATERIALIZATION_BATCHES,
        }
    );
    common::complete_empty_materialization(&env.metadata, &first).await?;

    // Because the range hit the batch cap, the remaining 10 batches are eligible immediately at 16_000.
    let second = env
        .metadata
        .claim_task(worker)
        .await?
        .ok_or("missing immediate follow-up claim for capped backlog")?;
    let ClaimedTask::Materialize { range: r2, .. } = second.task else {
        return Err("expected Materialize".into());
    };
    assert_eq!(
        r2,
        WalRange {
            start: MAX_MATERIALIZATION_BATCHES,
            end: MAX_MATERIALIZATION_BATCHES + 10,
        }
    );
    common::complete_empty_materialization(&env.metadata, &second).await?;
    insta::assert_debug_snapshot!(env.metadata.claim_task(worker).await?, @"None");

    // 2. Append three 100 MiB batches and one oversized 300 MiB batch (> MAX_MATERIALIZATION_BYTES).
    let base = MAX_MATERIALIZATION_BATCHES + 10;
    let hundred_mib = 100 * 1024 * 1024;
    let oversized = MAX_MATERIALIZATION_BYTES + 44 * 1024 * 1024;
    for (offset, size) in [
        (0, hundred_mib),
        (1, hundred_mib),
        (2, hundred_mib),
        (3, oversized),
    ] {
        env.metadata
            .wal_append(
                &catalog,
                table,
                &ident,
                1,
                &format!("wal/bytes-{offset}"),
                DateTime::UNIX_EPOCH,
                size,
            )
            .await?;
    }

    // Hold reconciliation at 31_000 so worker claims materialization ranges cleanly.
    env.clock.set(31_000);
    let _reconcile = env
        .metadata
        .claim_task(Uuid::from_u128(99))
        .await?
        .ok_or("missing reconcile")?;

    let byte_first = env
        .metadata
        .claim_task(worker)
        .await?
        .ok_or("missing byte-capped claim")?;
    let ClaimedTask::Materialize { range: br1, .. } = byte_first.task else {
        return Err("expected Materialize".into());
    };
    assert_eq!(
        br1,
        WalRange {
            start: base,
            end: base + 2,
        }
    );
    common::complete_empty_materialization(&env.metadata, &byte_first).await?;

    // Byte-capped remainder is scheduled immediately at 31_000; 100 MiB + 300 MiB > cap so stops at 1 batch.
    let byte_second = env
        .metadata
        .claim_task(worker)
        .await?
        .ok_or("missing second byte-capped claim")?;
    let ClaimedTask::Materialize { range: br2, .. } = byte_second.task else {
        return Err("expected Materialize".into());
    };
    assert_eq!(
        br2,
        WalRange {
            start: base + 2,
            end: base + 3,
        }
    );
    common::complete_empty_materialization(&env.metadata, &byte_second).await?;

    // Single oversized batch (> MAX_MATERIALIZATION_BYTES) still claims a 1-batch range and never stalls.
    let byte_third = env
        .metadata
        .claim_task(worker)
        .await?
        .ok_or("missing oversized single-batch claim")?;
    let ClaimedTask::Materialize { range: br3, .. } = byte_third.task else {
        return Err("expected Materialize".into());
    };
    assert_eq!(
        br3,
        WalRange {
            start: base + 3,
            end: base + 4,
        }
    );
    common::complete_empty_materialization(&env.metadata, &byte_third).await?;
    insta::assert_debug_snapshot!(env.metadata.claim_task(worker).await?, @"None");

    env.metadata.close().await?;
    Ok(())
}

#[tokio::test]
async fn routes_upsert_materialization_to_sticky_workers_and_falls_back_when_idle()
-> Result<(), Box<dyn std::error::Error>> {
    let env = TestEnvironment::new().await?;
    let catalog = CatalogId::from(Uuid::from_u128(1));
    let table_a = Uuid::from_u128(10);
    let table_b = Uuid::from_u128(20);
    let worker_a = Uuid::from_u128(1);
    let worker_b = Uuid::from_u128(2);
    let worker_c = Uuid::from_u128(3);

    for table in [table_a, table_b] {
        env.resolve(&catalog, table).await?;
        append_wal(&env.metadata, &catalog, table, 1, "wal/0").await?;
    }

    // Seed sticky affinity: worker_a completes upsert on table_a; worker_b completes upsert on table_b.
    env.clock.set(16_000);
    let seed_a = env
        .metadata
        .claim_task(worker_a)
        .await?
        .ok_or("missing seed_a")?;
    assert_eq!(seed_a.token.table_uuid, table_a);
    let seed_b = env
        .metadata
        .claim_task(worker_b)
        .await?
        .ok_or("missing seed_b")?;
    assert_eq!(seed_b.token.table_uuid, table_b);

    for seed in [seed_a, seed_b] {
        let mut res = common::empty_materialization_result(&seed)?;
        res.index_delta = Some(seed.token.attempt_id);
        env.metadata
            .complete_task(&seed.token, TaskCompletion::Materialize(res))
            .await?;
    }

    // Drain both reconciliations and queue next checkpoint on both tables at the exact same timestamp.
    env.clock.set(22_000);
    let _rec1 = env.metadata.claim_task(Uuid::from_u128(90)).await?;
    let _rec2 = env.metadata.claim_task(Uuid::from_u128(91)).await?;

    for table in [table_a, table_b] {
        append_wal(&env.metadata, &catalog, table, 1, "wal/1").await?;
    }
    env.clock.set(38_000);

    // Even though table_a sorts before table_b in ReadyWorkKey, worker_b prefers its sticky table_b!
    let next_b = env
        .metadata
        .claim_task(worker_b)
        .await?
        .ok_or("missing sticky claim for worker_b")?;
    assert_eq!(next_b.token.table_uuid, table_b);

    // If worker_a is offline, an unsticky worker_c still claims table_a immediately without starvation.
    let fallback_a = env
        .metadata
        .claim_task(worker_c)
        .await?
        .ok_or("missing fallback claim for worker_c")?;
    assert_eq!(fallback_a.token.table_uuid, table_a);

    env.metadata.close().await?;
    Ok(())
}

async fn append_wal(
    metadata: &Metadata,
    catalog: &CatalogId,
    table: Uuid,
    schema_id: i32,
    location: &str,
) -> Result<(), Error> {
    let ident = common::table_ident(table);
    metadata
        .wal_append(
            catalog,
            table,
            &ident,
            schema_id,
            location,
            DateTime::UNIX_EPOCH,
            0,
        )
        .await
}

async fn claim_materialization(
    metadata: &Metadata,
    worker: Uuid,
) -> Result<TaskClaim, Box<dyn std::error::Error>> {
    let first = common::claim_foreground(metadata, Uuid::from_u128(98))
        .await?
        .ok_or("missing isolated task")?;
    if matches!(first.task, ClaimedTask::Reconcile(_)) {
        Ok(common::claim_foreground(metadata, worker)
            .await?
            .ok_or("missing isolated materialization")?)
    } else {
        Ok(first)
    }
}

fn sample_data_file(path: &str) -> DataFileMetadata {
    DataFileMetadata {
        path: path.into(),
        format: DataFileFormat::Parquet,
        size: 1234,
        num_rows: 17,
        partition_spec_id: 2,
        partition: BTreeMap::from([(1000, Some(vec![5, 0, 0, 0])), (1001, None)]),
        sort_order_id: Some(3),
        column_sizes: BTreeMap::from([(1, 120)]),
        value_counts: BTreeMap::from([(1, 17)]),
        null_value_counts: BTreeMap::from([(1, 2)]),
        nan_value_counts: BTreeMap::from([(1, 0)]),
        lower_bounds: BTreeMap::from([(1, vec![4, 0, 0, 0])]),
        upper_bounds: BTreeMap::from([(1, vec![99, 0, 0, 0])]),
    }
}

fn sample_deletion_vector(
    puffin_path: &str,
    target_file: &str,
    cardinality: u64,
) -> DeletionVectorMetadata {
    DeletionVectorMetadata {
        puffin_path: puffin_path.into(),
        target_file: target_file.into(),
        cardinality,
        file_size: 90,
        offset: 10,
        length: 30,
    }
}
