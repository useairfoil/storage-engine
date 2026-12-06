mod common;

use std::collections::HashMap;

use chrono::DateTime;
use common::TestEnvironment;
use iceberg::{TableIdent, spec::FormatVersion};
use se_iceberg::testing::test_table;
use se_metadata::{
    CHECKPOINT_INTERVAL_PROPERTY, CatalogId, ClaimedTask, TablePatch, TaskCompletion,
    TaskFailureCode,
};
use uuid::Uuid;

#[tokio::test]
async fn delete_table_cancels_work_waits_for_active_leases_and_wipes_records()
-> Result<(), Box<dyn std::error::Error>> {
    let env = TestEnvironment::new().await?;
    let catalog = CatalogId::from(Uuid::from_u128(1));
    let table = Uuid::from_u128(42);
    let materializer = Uuid::from_u128(1);
    let reconciler = Uuid::from_u128(2);
    let deleter = Uuid::from_u128(3);

    let ident = env.resolve(&catalog, table).await?;
    env.metadata
        .wal_append(
            &catalog,
            table,
            &ident,
            1,
            "wal/0",
            DateTime::UNIX_EPOCH,
            10,
        )
        .await?;
    env.metadata
        .wal_append(
            &catalog,
            table,
            &ident,
            2,
            "wal/1",
            DateTime::UNIX_EPOCH,
            20,
        )
        .await?;

    // Complete first materialization so reconciliation and WAL cleanup are scheduled.
    env.clock.set(16_000);
    let first_mat = env
        .metadata
        .claim_task(materializer)
        .await?
        .ok_or("missing first materialization")?;
    common::complete_empty_materialization(&env.metadata, &first_mat).await?;

    // Claim reconciliation at 21_000 (expires 51_000) and second materialization at 31_000 (expires 61_000).
    env.clock.set(21_000);
    let reconcile = env
        .metadata
        .claim_task(reconciler)
        .await?
        .ok_or("missing reconciliation")?;

    env.clock.set(31_000);
    let second_mat = env
        .metadata
        .claim_task(materializer)
        .await?
        .ok_or("missing second materialization")?;

    // Delete table at 35_000: must wait until max active lease expiration (61_000).
    env.clock.set(35_000);
    env.metadata.delete_table(&catalog, table).await?;
    env.metadata.delete_table(&catalog, table).await?;

    // Resolving or appending while deleting is rejected.
    insta::assert_snapshot!(
        env.metadata.resolve_table(&catalog, &ident).await.unwrap_err(),
        @"table is being deleted: 00000000-0000-0000-0000-00000000002a"
    );
    insta::assert_snapshot!(
        env.metadata
            .wal_append(&catalog, table, &ident, 2, "wal/2", DateTime::UNIX_EPOCH, 30)
            .await
            .unwrap_err(),
        @"table is being deleted: 00000000-0000-0000-0000-00000000002a"
    );

    // Previously active workers are fenced and released.
    insta::assert_compact_debug_snapshot!(
        env.metadata.heartbeat_task(&reconcile.token).await.err(),
        @"Some(TaskFenced)"
    );
    insta::assert_compact_debug_snapshot!(
        env.metadata.heartbeat_task(&second_mat.token).await.err(),
        @"Some(TaskFenced)"
    );
    insta::assert_debug_snapshot!(env.metadata.claim_task(materializer).await?, @"None");
    insta::assert_debug_snapshot!(env.metadata.claim_task(reconciler).await?, @"None");

    // DeleteTable becomes eligible only once the longest in-flight lease expires at 61_000.
    env.clock.set(60_999);
    insta::assert_debug_snapshot!(env.metadata.claim_task(deleter).await?, @"None");

    env.clock.set(61_000);
    let delete_task = env
        .metadata
        .claim_task(deleter)
        .await?
        .ok_or("missing delete task")?;
    insta::assert_debug_snapshot!(delete_task.task, @"DeleteTable");

    env.metadata
        .complete_task(&delete_task.token, TaskCompletion::DeleteTable)
        .await?;
    // Retrying completion after deletion is idempotent.
    env.metadata
        .complete_task(&delete_task.token, TaskCompletion::DeleteTable)
        .await?;

    insta::assert_snapshot!(
        env.metadata.table_status(&catalog, table).await.err().unwrap(),
        @"table UUID has not been resolved: 00000000-0000-0000-0000-00000000002a"
    );
    insta::assert_debug_snapshot!(
        env.metadata.wal_read_after(&catalog, table, None, 10).await?,
        @"[]"
    );
    insta::assert_debug_snapshot!(env.metadata.claim_task(deleter).await?, @"None");

    // Re-resolving the same table starts with clean state.
    env.resolve(&catalog, table).await?;
    let fresh = env.metadata.table_status(&catalog, table).await?;
    insta::assert_compact_debug_snapshot!(
        (
            fresh.ingestion.wal.accepted_next_sequence,
            fresh.ingestion.wal.materialized_next_sequence,
            fresh.ingestion.iceberg.desired_revision,
            fresh.ingestion.iceberg.reconciled_revision,
        ),
        @"(0, 0, 0, 0)"
    );

    env.metadata.close().await?;

    Ok(())
}

#[tokio::test]
async fn non_lookup_halt_requires_manual_resume_and_allows_deletion()
-> Result<(), Box<dyn std::error::Error>> {
    let env = TestEnvironment::new().await?;
    let catalog = CatalogId::from(Uuid::from_u128(1));
    let table = Uuid::from_u128(42);
    let worker = Uuid::from_u128(1);

    insta::assert_snapshot!(
        env.metadata.resume_table(&catalog, table).await.unwrap_err(),
        @"table UUID has not been resolved: 00000000-0000-0000-0000-00000000002a"
    );

    let ident = env.resolve(&catalog, table).await?;
    env.metadata
        .wal_append(
            &catalog,
            table,
            &ident,
            1,
            "wal/0",
            DateTime::UNIX_EPOCH,
            10,
        )
        .await?;

    env.clock.set(16_000);
    let mat = env
        .metadata
        .claim_task(worker)
        .await?
        .ok_or("missing materialization")?;
    common::complete_empty_materialization(&env.metadata, &mat).await?;

    env.clock.set(21_000);
    let rec = env
        .metadata
        .claim_task(worker)
        .await?
        .ok_or("missing reconciliation")?;
    let ClaimedTask::Reconcile(rec_input) = rec.task.clone() else {
        return Err("expected reconciliation".into());
    };
    env.metadata
        .fail_task(&rec.token, TaskFailureCode::ReconciliationConflict)
        .await?;

    // Resolving a table halted for a non-lookup failure stays rejected instead of auto-resuming.
    insta::assert_snapshot!(
        env.metadata.resolve_table(&catalog, &ident).await.unwrap_err(),
        @"table is halted: 00000000-0000-0000-0000-00000000002a"
    );
    insta::assert_snapshot!(
        env.metadata
            .wal_append(&catalog, table, &ident, 1, "wal/1", DateTime::UNIX_EPOCH, 20)
            .await
            .unwrap_err(),
        @"table is halted: 00000000-0000-0000-0000-00000000002a"
    );
    insta::assert_debug_snapshot!(env.metadata.claim_task(worker).await?, @"None");

    // Manual resume clears the halt idempotently and re-enqueues the preserved reconciliation plan.
    env.clock.set(30_000);
    env.metadata.resume_table(&catalog, table).await?;
    env.metadata.resume_table(&catalog, table).await?;

    let resumed_rec = env
        .metadata
        .claim_task(worker)
        .await?
        .ok_or("missing resumed reconciliation")?;
    assert_eq!(resumed_rec.task, ClaimedTask::Reconcile(rec_input));

    // Resuming a deleting table is rejected.
    env.metadata.delete_table(&catalog, table).await?;
    insta::assert_snapshot!(
        env.metadata.resume_table(&catalog, table).await.unwrap_err(),
        @"table is being deleted: 00000000-0000-0000-0000-00000000002a"
    );

    env.metadata.close().await?;

    Ok(())
}

#[tokio::test]
async fn update_table_rebinds_fences_stale_workers_and_validates_uuid()
-> Result<(), Box<dyn std::error::Error>> {
    let env = TestEnvironment::new().await?;
    let catalog = CatalogId::from(Uuid::from_u128(1));
    let table = Uuid::from_u128(42);
    let other_uuid = Uuid::from_u128(99);
    let worker = Uuid::from_u128(1);

    let ident = env.resolve(&catalog, table).await?;
    let renamed = TableIdent::from_strs(["test", "renamed"])?;
    let wrong_table = TableIdent::from_strs(["test", "wrong"])?;

    // Unresolved UUIDs and UUID mismatches are rejected.
    env.server.put_table(test_table(
        wrong_table.clone(),
        other_uuid,
        FormatVersion::V2,
        HashMap::from([(CHECKPOINT_INTERVAL_PROPERTY.into(), "15".into())]),
    )?);
    insta::assert_snapshot!(
        env.metadata
            .update_table(
                &catalog,
                other_uuid,
                TablePatch {
                    table_ident: wrong_table.clone(),
                },
            )
            .await
            .unwrap_err(),
        @"table UUID has not been resolved: 00000000-0000-0000-0000-000000000063"
    );
    insta::assert_snapshot!(
        env.metadata
            .update_table(
                &catalog,
                table,
                TablePatch {
                    table_ident: wrong_table,
                },
            )
            .await
            .unwrap_err(),
        @"loaded table UUID 00000000-0000-0000-0000-000000000063 does not match tracked table UUID 00000000-0000-0000-0000-00000000002a"
    );

    // Proactively rebinding fences active workers carrying the stale ident and immediately reschedules.
    env.metadata
        .wal_append(
            &catalog,
            table,
            &ident,
            1,
            "wal/0",
            DateTime::UNIX_EPOCH,
            10,
        )
        .await?;
    env.clock.set(16_000);
    let stale_mat = env
        .metadata
        .claim_task(worker)
        .await?
        .ok_or("missing materialization")?;

    env.server.put_table(test_table(
        renamed.clone(),
        table,
        FormatVersion::V2,
        HashMap::from([(CHECKPOINT_INTERVAL_PROPERTY.into(), "30".into())]),
    )?);
    env.clock.set(20_000);
    env.metadata
        .update_table(
            &catalog,
            table,
            TablePatch {
                table_ident: renamed.clone(),
            },
        )
        .await?;

    // Stale worker cannot fail/halt the rebound table, and stale WAL appends are rejected.
    insta::assert_compact_debug_snapshot!(
        env.metadata
            .fail_task(&stale_mat.token, TaskFailureCode::TableNotFound)
            .await
            .err(),
        @"Some(TaskFenced)"
    );
    insta::assert_snapshot!(
        env.metadata
            .wal_append(&catalog, table, &ident, 1, "wal/1", DateTime::UNIX_EPOCH, 20)
            .await
            .unwrap_err(),
        @"table identifier test.00000000-0000-0000-0000-00000000002a does not match tracked table test.renamed"
    );

    let fresh_mat = env
        .metadata
        .claim_task(Uuid::from_u128(2))
        .await?
        .ok_or("missing rebound materialization")?;
    assert_eq!(fresh_mat.token.table_ident, renamed);
    common::complete_empty_materialization(&env.metadata, &fresh_mat).await?;

    // Rebinding a table halted for a non-lookup failure updates its ident while keeping it halted.
    env.clock.set(25_000);
    let rec = env
        .metadata
        .claim_task(worker)
        .await?
        .ok_or("missing reconciliation")?;
    env.metadata
        .fail_task(&rec.token, TaskFailureCode::ReconciliationConflict)
        .await?;

    let renamed_again = TableIdent::from_strs(["test", "renamed_again"])?;
    env.server.put_table(test_table(
        renamed_again.clone(),
        table,
        FormatVersion::V2,
        HashMap::from([(CHECKPOINT_INTERVAL_PROPERTY.into(), "45".into())]),
    )?);
    env.metadata
        .update_table(
            &catalog,
            table,
            TablePatch {
                table_ident: renamed_again.clone(),
            },
        )
        .await?;

    let status = env.metadata.table_status(&catalog, table).await?;
    insta::assert_yaml_snapshot!(
        (
            &status.table_ident,
            status.checkpoint_interval_sec,
            status.lifecycle,
            status.health,
        ),
        @r#"
    - namespace:
        - test
      name: renamed_again
    - 45
    - halted
    - failing
    "#
    );

    // Updating a deleting table is rejected.
    env.metadata.delete_table(&catalog, table).await?;
    insta::assert_snapshot!(
        env.metadata
            .update_table(
                &catalog,
                table,
                TablePatch {
                    table_ident: renamed_again,
                },
            )
            .await
            .unwrap_err(),
        @"table is being deleted: 00000000-0000-0000-0000-00000000002a"
    );

    env.metadata.close().await?;

    Ok(())
}
