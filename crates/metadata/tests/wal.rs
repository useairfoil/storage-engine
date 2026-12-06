mod common;

use chrono::DateTime;
use common::TestEnvironment;
use se_metadata::{CatalogId, ClaimedTask, TaskCompletion};
use uuid::Uuid;

#[tokio::test]
async fn concurrent_wal_appends_assign_contiguous_sequences_and_preserve_metadata()
-> Result<(), Box<dyn std::error::Error>> {
    let TestEnvironment {
        metadata,
        server,
        clock,
        ..
    } = TestEnvironment::new().await?;
    let catalog = CatalogId::from(Uuid::from_u128(1));
    let table = Uuid::from_bytes([17; 16]);
    let timestamp = DateTime::from_timestamp(-2, 16_909_060).ok_or("invalid time")?;

    let ident = common::resolve(&metadata, &server, &catalog, table).await?;

    futures::future::try_join_all((0..16).map(|i| {
        let metadata = &metadata;
        let catalog = &catalog;
        let ident = &ident;

        async move {
            metadata
                .wal_append(
                    catalog,
                    table,
                    ident,
                    -17,
                    &format!("wal/{i}"),
                    timestamp,
                    1234,
                )
                .await
        }
    }))
    .await?;

    let batches = metadata.wal_read_after(&catalog, table, None, 32).await?;
    let sequences: Vec<u64> = batches.iter().map(|batch| batch.sequence).collect();
    insta::assert_compact_debug_snapshot!(
        sequences,
        @"[0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15]"
    );

    for batch in &batches {
        assert_eq!(batch.metadata.schema_id, -17);
        assert_eq!(batch.metadata.timestamp, timestamp);
        assert_eq!(batch.metadata.wal_size_bytes, 1234);
    }

    let mut locations: Vec<String> = batches
        .into_iter()
        .map(|batch| batch.metadata.location)
        .collect();
    locations.sort();
    insta::assert_debug_snapshot!(locations, @r#"
    [
        "wal/0",
        "wal/1",
        "wal/10",
        "wal/11",
        "wal/12",
        "wal/13",
        "wal/14",
        "wal/15",
        "wal/2",
        "wal/3",
        "wal/4",
        "wal/5",
        "wal/6",
        "wal/7",
        "wal/8",
        "wal/9",
    ]
    "#);

    // Appending while a materialization is claimed assigns the next contiguous sequence.
    clock.set(16_000);
    let _task = metadata
        .claim_task(Uuid::from_u128(1))
        .await?
        .ok_or("missing materialization task")?;

    metadata
        .wal_append(&catalog, table, &ident, 5, "new/\0\x01é", timestamp, 5678)
        .await?;

    let tail = metadata
        .wal_read_after(&catalog, table, Some(15), 2)
        .await?;
    insta::assert_debug_snapshot!(tail, @r#"
    [
        BatchDescriptor {
            sequence: 16,
            metadata: BatchMetadata {
                schema_id: 5,
                location: "new/\0\u{1}é",
                timestamp: 1969-12-31T23:59:58.016909060Z,
                wal_size_bytes: 5678,
            },
        },
    ]
    "#);

    // Respects the read limit.
    let limited = metadata.wal_read_after(&catalog, table, None, 3).await?;
    insta::assert_compact_debug_snapshot!(
        limited.iter().map(|batch| batch.sequence).collect::<Vec<_>>(),
        @"[0, 1, 2]"
    );

    metadata.close().await?;

    Ok(())
}

#[tokio::test]
async fn wal_cleanup_drains_materialized_batches_reschedules_and_is_idempotent()
-> Result<(), Box<dyn std::error::Error>> {
    let TestEnvironment {
        metadata,
        server,
        clock,
        ..
    } = TestEnvironment::new().await?;
    let catalog = CatalogId::from(Uuid::from_u128(1));
    let table = Uuid::from_u128(42);
    let materializer = Uuid::from_u128(1);
    let reconciler = Uuid::from_u128(2);
    let cleaner = Uuid::from_u128(3);

    let ident = common::resolve(&metadata, &server, &catalog, table).await?;

    for (schema, location) in [(1, "wal/0"), (1, "wal/1"), (2, "wal/2")] {
        metadata
            .wal_append(
                &catalog,
                table,
                &ident,
                schema,
                location,
                DateTime::UNIX_EPOCH,
                10,
            )
            .await?;
    }

    // Materialize the first two batches (schema 1) at t = 16_000.
    clock.set(16_000);
    let first_mat = metadata
        .claim_task(materializer)
        .await?
        .ok_or("missing first materialization")?;
    common::complete_empty_materialization(&metadata, &first_mat).await?;

    // Hold reconciliation and confirm WAL cleanup respects its 60s grace delay.
    clock.set(21_000);
    let reconcile = metadata
        .claim_task(reconciler)
        .await?
        .ok_or("missing reconciliation")?;
    assert!(matches!(reconcile.task, ClaimedTask::Reconcile(_)));

    // Hold the second materialization on the materializer worker so only cleanup can be claimed.
    clock.set(31_000);
    let second_mat = metadata
        .claim_task(materializer)
        .await?
        .ok_or("missing second materialization")?;
    assert!(matches!(second_mat.task, ClaimedTask::Materialize { .. }));

    // Keep active leases alive across the 60s WAL cleanup delay.
    clock.set(50_000);
    metadata.heartbeat_task(&reconcile.token).await?;
    metadata.heartbeat_task(&second_mat.token).await?;

    clock.set(75_999);
    metadata.heartbeat_task(&reconcile.token).await?;
    metadata.heartbeat_task(&second_mat.token).await?;
    insta::assert_debug_snapshot!(metadata.claim_task(cleaner).await?, @"None");

    clock.set(76_000);
    let first_cleanup = metadata
        .claim_task(cleaner)
        .await?
        .ok_or("missing first wal cleanup")?;
    insta::assert_debug_snapshot!(first_cleanup.task, @r#"
    GarbageCollectWal {
        batches: [
            WalDeletion {
                sequence: 0,
                metadata: BatchMetadata {
                    schema_id: 1,
                    location: "wal/0",
                    timestamp: 1970-01-01T00:00:00Z,
                    wal_size_bytes: 10,
                },
                queued_at: 1970-01-01T00:00:16Z,
            },
            WalDeletion {
                sequence: 1,
                metadata: BatchMetadata {
                    schema_id: 1,
                    location: "wal/1",
                    timestamp: 1970-01-01T00:00:00Z,
                    wal_size_bytes: 10,
                },
                queued_at: 1970-01-01T00:00:16Z,
            },
        ],
    }
    "#);

    // Queue another WAL deletion while the first cleanup is still in flight.
    common::complete_empty_materialization(&metadata, &second_mat).await?;

    metadata
        .complete_task(&first_cleanup.token, TaskCompletion::GarbageCollectWal)
        .await?;

    // Retrying with the exact token is idempotent; a mismatched worker token is rejected.
    metadata
        .complete_task(&first_cleanup.token, TaskCompletion::GarbageCollectWal)
        .await?;
    let mut forged = first_cleanup.token.clone();
    forged.worker_id = Uuid::from_u128(99);
    insta::assert_compact_debug_snapshot!(
        metadata
            .complete_task(&forged, TaskCompletion::GarbageCollectWal)
            .await
            .err(),
        @"Some(InvalidTaskResult)"
    );

    // The remaining deletion is immediately rescheduled for cleanup.
    let second_cleanup = metadata
        .claim_task(cleaner)
        .await?
        .ok_or("missing rescheduled wal cleanup")?;
    insta::assert_debug_snapshot!(second_cleanup.task, @r#"
    GarbageCollectWal {
        batches: [
            WalDeletion {
                sequence: 2,
                metadata: BatchMetadata {
                    schema_id: 2,
                    location: "wal/2",
                    timestamp: 1970-01-01T00:00:00Z,
                    wal_size_bytes: 10,
                },
                queued_at: 1970-01-01T00:01:16Z,
            },
        ],
    }
    "#);

    metadata
        .complete_task(&second_cleanup.token, TaskCompletion::GarbageCollectWal)
        .await?;
    insta::assert_debug_snapshot!(metadata.claim_task(cleaner).await?, @"None");

    metadata.close().await?;

    Ok(())
}
