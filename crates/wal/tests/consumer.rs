mod common;

use common::{TestContext, options, read_batches, record_batch};
use se_common::clock::SystemClock;
use se_wal::{CompressionType, ProducerOptions, ReadOnlyConsumer};

#[tokio::test]
async fn should_read_descriptors_and_resume_from_sequence() {
    let ctx = TestContext::new(options());
    ctx.producer
        .produce(record_batch(&["retained"]))
        .await
        .unwrap();
    ctx.producer.flush().await.unwrap();

    let mut observer = ReadOnlyConsumer::new(ctx.wal.clone(), ctx.store.clone(), None);
    let descriptors = observer.next_descriptors(1).await.unwrap();
    let batch = observer
        .fetch_handle()
        .fetch(descriptors[0].clone())
        .await
        .unwrap();

    assert_eq!(batch.batches, vec![record_batch(&["retained"])]);
    insta::assert_debug_snapshot!(observer.next_descriptors(1).await.unwrap(), @"[]");
    assert_eq!(ctx.wal.batches().await, descriptors);

    ctx.producer.produce(record_batch(&["new"])).await.unwrap();
    ctx.producer.flush().await.unwrap();
    let mut resumed = ReadOnlyConsumer::new(ctx.wal.clone(), ctx.store.clone(), Some(0));
    assert_eq!(resumed.next_descriptors(1).await.unwrap()[0].sequence, 1);
    ctx.producer.close().await.unwrap();
}

#[tokio::test]
async fn should_fetch_producer_stream_and_metadata_without_target_schema() {
    let ctx = TestContext::new(ProducerOptions {
        batch_compression: CompressionType::Zstd,
        ..options()
    });

    let expected = vec![record_batch(&["first", "second"]), record_batch(&["third"])];
    for batch in &expected {
        ctx.producer.produce(batch.clone()).await.unwrap();
    }
    ctx.producer.flush().await.unwrap();

    let entry = ctx.wal.batches().await.remove(0);
    let mut consumer = ReadOnlyConsumer::new(ctx.wal.clone(), ctx.store.clone(), None);

    let descriptor = consumer.next_descriptors(1).await.unwrap().remove(0);

    let batch = consumer.fetch_handle().fetch(descriptor).await.unwrap();

    assert_eq!(batch.sequence, 0);
    assert_eq!(batch.metadata, entry.metadata);
    assert_eq!(batch.metadata.timestamp, ctx.clock.now());
    assert_eq!(batch.batches, expected);
    assert_eq!(
        batch.batches,
        read_batches(ctx.store.as_ref(), &entry).await
    );
    insta::assert_debug_snapshot!(consumer.next_descriptors(1).await.unwrap(), @"[]");
    ctx.producer.close().await.unwrap();
}
