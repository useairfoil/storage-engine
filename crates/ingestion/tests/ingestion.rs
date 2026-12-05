mod common;

use std::{collections::HashMap, sync::Arc, time::Duration};

use common::{TableResolution, TestContext, TestMetadata, batch, catalog, namespace};
use futures::TryStreamExt;
use iceberg::spec::{
    FormatVersion, NestedField, PartitionSpec, PrimitiveType, Schema, SortOrder,
    TableMetadataBuilder, Type,
};
use se_common::{clock::SystemClock, rand::SeRand};
use se_ingestion::{DEFAULT_SCHEMA_CACHE_TTL, Ingestor};
use se_metadata::CatalogId;
use se_wal::{Consumer, test_util::BlockedCommit};
use uuid::Uuid;

#[tokio::test]
async fn should_load_current_schema_share_producers_and_commit_before_acknowledging() {
    let ctx = TestContext::default();
    let first = ctx
        .ingestor
        .for_table(catalog(), namespace(), "table".into())
        .await
        .unwrap();
    let second = ctx
        .ingestor
        .clone()
        .for_table(catalog(), namespace(), "table".into())
        .await
        .unwrap();
    assert_eq!(first.current_schema_id(), 1);
    assert_eq!(first.table_schema().field(0).name(), "value");

    let a = batch(&ctx.metadata, vec!["one", "two"]);
    let b = batch(&ctx.metadata, vec!["three"]);
    let mut first_write = Box::pin(first.write(a.clone()));
    let mut second_write = Box::pin(second.write(b.clone()));
    tokio::select! {
        biased;
        // PANIC: Writes must remain pending until their file is committed.
        result = &mut first_write => panic!("write acknowledged early: {result:?}"),
        _ = async {} => {},
    }
    tokio::select! {
        biased;
        // PANIC: Writes must remain pending until their file is committed.
        result = &mut second_write => panic!("write acknowledged early: {result:?}"),
        _ = async {} => {},
    }
    let wal = ctx.wal(catalog());
    assert_eq!(wal.batches().await.len(), 0);

    ctx.ingestor.close().await.unwrap();
    first_write.await.unwrap();
    second_write.await.unwrap();
    let entries = wal.batches().await;
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].metadata.schema_id, 1);
    assert_eq!(entries[0].metadata.timestamp, ctx.clock.now());
    assert_eq!(
        entries[0].metadata.location.rsplit_once('/').unwrap().0,
        format!(
            "catalogs/00000000-0000-0000-0000-000000000001/tables/{}/wal",
            ctx.metadata.uuid()
        )
    );
    let consumer = Consumer::new(Arc::new(wal), ctx.store.clone(), None)
        .await
        .unwrap();
    let consumed = consumer
        .fetch_handle()
        .fetch(entries[0].clone())
        .await
        .unwrap();
    assert_eq!(consumed.batches, vec![a, b]);

    insta::assert_compact_debug_snapshot!(first.write(batch(&ctx.metadata, vec!["late"])).await.unwrap_err(), @"Write");
    insta::assert_compact_debug_snapshot!(ctx.ingestor.for_table(catalog(), namespace(), "table".into()).await.unwrap_err(), @"Closed");
    ctx.ingestor.close().await.unwrap();
}

#[tokio::test]
async fn should_validate_inputs_and_keep_catalog_wals_separate() {
    let ctx = TestContext::default();
    insta::assert_compact_debug_snapshot!(ctx.ingestor.for_table(catalog(), namespace(), "missing".into()).await.unwrap_err(), @r#"TableNotFound(TableIdent { namespace: NamespaceIdent(["namespace", "nested"]), name: "missing" })"#);
    let table = ctx
        .ingestor
        .for_table(catalog(), namespace(), "table".into())
        .await
        .unwrap();
    insta::assert_compact_debug_snapshot!(table.write(batch(&ctx.metadata, vec![])).await.unwrap_err(), @"EmptyBatch");
    // Use a nonempty batch with the historical schema to distinguish schema rejection from empty input.
    let old_schema = Arc::new(
        iceberg::arrow::schema_to_arrow_schema(ctx.metadata.schema_by_id(0).unwrap()).unwrap(),
    );
    let wrong = arrow_array::RecordBatch::try_new(
        old_schema,
        batch(&ctx.metadata, vec!["wrong"]).columns().to_vec(),
    )
    .unwrap();
    insta::assert_compact_debug_snapshot!(table.write(wrong).await.unwrap_err(), @"InvalidSchema");

    let other_catalog = CatalogId::from(Uuid::from_u128(2));
    let other = ctx
        .ingestor
        .for_table(other_catalog.clone(), namespace(), "table".into())
        .await
        .unwrap();
    insta::assert_debug_snapshot!((
        table.catalog_id().to_string(),
        table.table_ident().to_string(),
        other.catalog_id().to_string(),
        other.table_ident().to_string(),
    ), @r#"
    (
        "00000000-0000-0000-0000-000000000001",
        "namespace.nested.table",
        "00000000-0000-0000-0000-000000000002",
        "namespace.nested.table",
    )
    "#);
    let mut write = Box::pin(other.write(batch(&ctx.metadata, vec!["other"])));
    tokio::select! {
        biased;
        // PANIC: Writes must remain pending until shutdown flushes the producer.
        result = &mut write => panic!("write acknowledged early: {result:?}"),
        _ = async {} => {},
    }
    ctx.ingestor.close().await.unwrap();
    write.await.unwrap();
    assert_eq!(ctx.wal(catalog()).batches().await.len(), 0);
    assert_eq!(ctx.wal(other_catalog).batches().await.len(), 1);
}

#[tokio::test]
async fn should_wait_for_commit_and_propagate_commit_failure() {
    let ctx = TestContext::default();
    let commit = Arc::new(BlockedCommit::new(Err(se_wal::Error::Commit(
        "rejected".into(),
    ))));
    let client = Arc::new(TestMetadata::new(
        ctx.metadata.clone(),
        Some(commit.clone()),
    ));
    let ingestor = Ingestor::new(
        client,
        ctx.store.clone(),
        Arc::new(SeRand::new(7)),
        ctx.clock.clone(),
    );
    let table = ingestor
        .for_table(catalog(), namespace(), "table".into())
        .await
        .unwrap();
    let mut write = Box::pin(table.write(batch(&ctx.metadata, vec!["value"])));
    tokio::select! {
        biased;
        // PANIC: Writes must remain pending until their file is committed.
        result = &mut write => panic!("write acknowledged early: {result:?}"),
        _ = async {} => {},
    }
    let mut close = Box::pin(ingestor.close());
    tokio::select! {
        biased;
        // PANIC: Shutdown must wait for the batch commit to finish.
        result = &mut close => panic!("shutdown completed early: {result:?}"),
        _ = commit.entered.notified() => {},
    }
    tokio::select! {
        biased;
        // PANIC: Upload alone must not acknowledge a write while its commit is blocked.
        result = &mut write => panic!("write acknowledged early: {result:?}"),
        _ = async {} => {},
    }
    commit.release.add_permits(1);
    let (closed, written) = tokio::join!(close, write);
    insta::assert_compact_debug_snapshot!(closed.unwrap_err(), @r#"Wal(Commit("rejected"))"#);
    insta::assert_compact_debug_snapshot!(written.unwrap_err(), @"Flush");
    ctx.ingestor.close().await.unwrap();
}

#[tokio::test]
async fn should_evict_fenced_producer_and_re_resolve_recreated_table() {
    let ctx = TestContext::default();
    let old_uuid = ctx.metadata.uuid();
    let old_table = ctx
        .ingestor
        .for_table(catalog(), namespace(), "table".into())
        .await
        .unwrap();

    // Fence the old table UUID and verify flushing returns Fenced, evicts the cache, and deletes the upload.
    ctx.client.fence(catalog(), old_uuid);
    let mut write = Box::pin(old_table.write(batch(&ctx.metadata, vec!["stale"])));
    tokio::select! {
        biased;
        // PANIC: Write must wait for the producer flush interval.
        result = &mut write => panic!("write completed before flush: {result:?}"),
        _ = async {} => {},
    }
    ctx.clock.advance(Duration::from_secs(1)).await;
    insta::assert_compact_debug_snapshot!(write.await.unwrap_err(), @"Fenced");
    assert_eq!(
        ctx.store
            .list(None)
            .try_collect::<Vec<_>>()
            .await
            .unwrap()
            .len(),
        0
    );

    // Subsequent writes on the evicted TableIngestor fail immediately with Fenced.
    insta::assert_compact_debug_snapshot!(
        old_table.write(batch(&ctx.metadata, vec!["after-evict"])).await.unwrap_err(),
        @"Fenced"
    );

    // Because the slot was evicted, for_table re-resolves against metadata.
    ctx.client.set_resolution(TableResolution::NotFound);
    insta::assert_compact_debug_snapshot!(
        ctx.ingestor.for_table(catalog(), namespace(), "table".into()).await.unwrap_err(),
        @r#"TableNotFound(TableIdent { namespace: NamespaceIdent(["namespace", "nested"]), name: "table" })"#
    );

    ctx.client.set_resolution(TableResolution::Unavailable);
    insta::assert_compact_debug_snapshot!(
        ctx.ingestor.for_table(catalog(), namespace(), "table".into()).await.unwrap_err(),
        @r#"TableUnavailable(TableIdent { namespace: NamespaceIdent(["namespace", "nested"]), name: "table" })"#
    );

    // Recreating the table with a new UUID allows ingestion to seamlessly switch to the new table.
    let new_uuid = Uuid::from_u128(999);
    let new_schema = Schema::builder()
        .with_fields(vec![Arc::new(NestedField::required(
            1,
            "value",
            Type::Primitive(PrimitiveType::String),
        ))])
        .build()
        .unwrap();
    let recreated_metadata = TableMetadataBuilder::new(
        new_schema,
        PartitionSpec::unpartition_spec().into_unbound(),
        SortOrder::unsorted_order(),
        "s3://bucket/table-v2".into(),
        FormatVersion::V2,
        HashMap::new(),
    )
    .unwrap()
    .assign_uuid(new_uuid)
    .build()
    .unwrap()
    .metadata;
    ctx.client
        .set_resolution(TableResolution::Found(Box::new(recreated_metadata.clone())));

    let new_table = ctx
        .ingestor
        .for_table(catalog(), namespace(), "table".into())
        .await
        .unwrap();
    let fresh_batch = batch(&recreated_metadata, vec!["fresh"]);
    let mut fresh_write = Box::pin(new_table.write(fresh_batch));
    tokio::select! {
        biased;
        // PANIC: Write must wait for commit.
        result = &mut fresh_write => panic!("write acknowledged early: {result:?}"),
        _ = async {} => {},
    }

    ctx.ingestor.close().await.unwrap();
    fresh_write.await.unwrap();

    assert_eq!(
        ctx.wal_for_uuid(catalog(), old_uuid).batches().await.len(),
        0
    );
    let new_batches = ctx.wal_for_uuid(catalog(), new_uuid).batches().await;
    assert_eq!(new_batches.len(), 1);
    assert_eq!(
        new_batches[0].metadata.location.rsplit_once('/').unwrap().0,
        format!("catalogs/00000000-0000-0000-0000-000000000001/tables/{new_uuid}/wal")
    );
}

#[tokio::test]
async fn should_refresh_evolved_schema_on_mismatch_and_ttl() {
    let ctx = TestContext::default();
    let table = ctx
        .ingestor
        .for_table(catalog(), namespace(), "table".into())
        .await
        .unwrap();
    let initial_resolves = ctx.client.resolve_calls();

    // Buffer a v1 write before schema evolution.
    let v1_batch = batch(&ctx.metadata, vec!["v1"]);
    let mut v1_write = Box::pin(table.write(v1_batch.clone()));
    tokio::select! {
        biased;
        // PANIC: v1 write stays buffered until flush or producer rotation.
        result = &mut v1_write => panic!("v1 write acknowledged early: {result:?}"),
        _ = async {} => {},
    }

    // Evolve the same table UUID to schema_id 2 with an extra nullable column before TTL expires.
    let schema_v2 = Schema::builder()
        .with_fields(vec![
            Arc::new(NestedField::required(
                1,
                "value",
                Type::Primitive(PrimitiveType::String),
            )),
            Arc::new(NestedField::optional(
                2,
                "tag",
                Type::Primitive(PrimitiveType::String),
            )),
        ])
        .build()
        .unwrap();
    let metadata_v2 = ctx
        .metadata
        .clone()
        .into_builder(None)
        .add_current_schema(schema_v2)
        .unwrap()
        .build()
        .unwrap()
        .metadata;
    ctx.client
        .set_resolution(TableResolution::Found(Box::new(metadata_v2.clone())));

    let arrow_v2 =
        Arc::new(iceberg::arrow::schema_to_arrow_schema(metadata_v2.current_schema()).unwrap());
    let v2_batch = arrow_array::RecordBatch::try_new(
        arrow_v2,
        vec![
            Arc::new(arrow_array::StringArray::from(vec!["v2"])),
            Arc::new(arrow_array::StringArray::from(vec![Some("added")])),
        ],
    )
    .unwrap();

    // Writing a v2 batch triggers immediate schema-mismatch re-resolution, flushing v1 first
    // and rotating the producer to schema_id 2 in place.
    let mut v2_write = Box::pin(table.write(v2_batch.clone()));
    tokio::select! {
        biased;
        // PANIC: v2 write stays buffered in the rotated producer until flush.
        result = &mut v2_write => panic!("v2 write acknowledged early: {result:?}"),
        result = &mut v1_write => result.unwrap(),
    }
    for _ in 0..5 {
        tokio::select! {
            biased;
            // PANIC: v2 write stays buffered in the rotated producer until flush.
            result = &mut v2_write => panic!("v2 write acknowledged early: {result:?}"),
            _ = tokio::task::yield_now() => {},
        }
    }

    let resolves_after_v2 = ctx.client.resolve_calls();

    // Repeated invalid-schema batches within the cooldown do not spam metadata.resolve_table.
    let old_schema = Arc::new(
        iceberg::arrow::schema_to_arrow_schema(ctx.metadata.schema_by_id(0).unwrap()).unwrap(),
    );
    let bogus = arrow_array::RecordBatch::try_new(
        old_schema,
        vec![Arc::new(arrow_array::StringArray::from(vec!["bad"]))],
    )
    .unwrap();
    let first_bad = table.write(bogus.clone()).await.unwrap_err();
    let second_bad = table.write(bogus).await.unwrap_err();
    let resolves_after_cooldown_suppress = ctx.client.resolve_calls();

    // Evolve again to schema_id 3 and verify TTL expiry refreshes for_table automatically.
    let schema_v3 = Schema::builder()
        .with_fields(vec![
            Arc::new(NestedField::required(
                1,
                "value",
                Type::Primitive(PrimitiveType::String),
            )),
            Arc::new(NestedField::optional(
                2,
                "tag",
                Type::Primitive(PrimitiveType::String),
            )),
            Arc::new(NestedField::optional(
                3,
                "note",
                Type::Primitive(PrimitiveType::String),
            )),
        ])
        .build()
        .unwrap();
    let metadata_v3 = metadata_v2
        .into_builder(None)
        .add_current_schema(schema_v3)
        .unwrap()
        .build()
        .unwrap()
        .metadata;
    ctx.client
        .set_resolution(TableResolution::Found(Box::new(metadata_v3)));

    let cached_before_ttl = ctx
        .ingestor
        .for_table(catalog(), namespace(), "table".into())
        .await
        .unwrap()
        .current_schema_id();

    ctx.clock.advance(DEFAULT_SCHEMA_CACHE_TTL).await;
    v2_write.await.unwrap();

    let refreshed_after_ttl = ctx
        .ingestor
        .for_table(catalog(), namespace(), "table".into())
        .await
        .unwrap()
        .current_schema_id();

    ctx.ingestor.close().await.unwrap();

    let wal_schema_ids: Vec<i32> = ctx
        .wal(catalog())
        .batches()
        .await
        .into_iter()
        .map(|entry| entry.metadata.schema_id)
        .collect();

    insta::assert_yaml_snapshot!(
        (
            initial_resolves,
            resolves_after_v2,
            format!("{first_bad:?}"),
            format!("{second_bad:?}"),
            resolves_after_cooldown_suppress,
            cached_before_ttl,
            refreshed_after_ttl,
            wal_schema_ids,
        ),
        @r#"
    - 1
    - 2
    - InvalidSchema
    - InvalidSchema
    - 3
    - 2
    - 3
    - - 1
      - 2
    "#
    );
}
