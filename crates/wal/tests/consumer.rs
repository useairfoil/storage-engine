mod common;

use common::{TestContext, object_count, options, read_batches, record_batch};
use se_common::clock::SystemClock;
use se_wal::{CompressionType, Consumer, ProducerOptions, ReadOnlyConsumer};

#[tokio::test]
async fn should_inspect_without_fencing_or_acknowledging_the_active_consumer() {
    let ctx = TestContext::new(options());
    ctx.producer
        .produce(record_batch(&["retained"]))
        .await
        .unwrap();
    ctx.producer.flush().await.unwrap();

    let mut active = Consumer::new(ctx.wal.clone(), ctx.store.clone(), None)
        .await
        .unwrap();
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
    active.ack_through(0).await.unwrap();
    insta::assert_debug_snapshot!(ctx.wal.batches().await, @"[]");

    ctx.producer.produce(record_batch(&["new"])).await.unwrap();
    ctx.producer.flush().await.unwrap();
    let mut resumed = ReadOnlyConsumer::new(ctx.wal.clone(), ctx.store.clone(), Some(0));
    assert_eq!(resumed.next_descriptors(1).await.unwrap()[0].sequence, 1);
    active.ack_through(1).await.unwrap();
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
    let mut consumer = Consumer::new(ctx.wal.clone(), ctx.store.clone(), None)
        .await
        .unwrap();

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
    consumer.close().await.unwrap();
    ctx.producer.close().await.unwrap();
}

#[tokio::test]
async fn should_ack_prefix_without_resetting_sequence_after_queue_empties() {
    let ctx = TestContext::new(options());
    for value in ["first", "second", "third"] {
        ctx.producer.produce(record_batch(&[value])).await.unwrap();
        ctx.producer.flush().await.unwrap();
    }
    let mut consumer = Consumer::new(ctx.wal.clone(), ctx.store.clone(), None)
        .await
        .unwrap();
    consumer.next_descriptors(3).await.unwrap();

    consumer.ack_through(1).await.unwrap();
    assert_eq!(
        ctx.wal
            .batches()
            .await
            .iter()
            .map(|entry| entry.sequence)
            .collect::<Vec<_>>(),
        vec![2]
    );
    consumer.ack_through(2).await.unwrap();
    assert_eq!(ctx.wal.batches().await.len(), 0);
    assert_eq!(object_count(ctx.store.as_ref()).await, 3);

    ctx.producer
        .produce(record_batch(&["fourth"]))
        .await
        .unwrap();
    ctx.producer.flush().await.unwrap();
    assert_eq!(consumer.next_descriptors(1).await.unwrap()[0].sequence, 3);
    consumer.close().await.unwrap();

    let mut recovered = Consumer::new(ctx.wal.clone(), ctx.store.clone(), None)
        .await
        .unwrap();
    assert_eq!(recovered.next_descriptors(1).await.unwrap()[0].sequence, 3);
    recovered.close().await.unwrap();
    ctx.producer.close().await.unwrap();
}

#[tokio::test]
async fn should_fence_previous_acks_without_fencing_reads_file_fetches_or_producers() {
    let ctx = TestContext::new(options());
    for value in ["first", "second"] {
        ctx.producer.produce(record_batch(&[value])).await.unwrap();
        ctx.producer.flush().await.unwrap();
    }
    let mut previous = Consumer::new(ctx.wal.clone(), ctx.store.clone(), None)
        .await
        .unwrap();
    let descriptor = previous.next_descriptors(1).await.unwrap().remove(0);
    let handle = previous.fetch_handle();
    previous.ack_through(0).await.unwrap();

    let mut current = Consumer::new(ctx.wal.clone(), ctx.store.clone(), Some(0))
        .await
        .unwrap();

    assert_eq!(previous.next_descriptors(1).await.unwrap()[0].sequence, 1);
    insta::assert_compact_debug_snapshot!(previous.ack_through(1).await.unwrap_err(), @"Fenced");
    insta::assert_compact_debug_snapshot!(previous.ack_through(1).await.unwrap_err(), @"Fenced");
    assert_eq!(ctx.wal.batches().await.len(), 1);
    assert_eq!(current.next_descriptors(1).await.unwrap()[0].sequence, 1);
    current.ack_through(1).await.unwrap();
    assert_eq!(ctx.wal.batches().await.len(), 0);

    let batch = handle.fetch(descriptor).await.unwrap();
    assert_eq!(batch.sequence, 0);
    assert_eq!(batch.batches, vec![record_batch(&["first"])]);

    ctx.producer
        .produce(record_batch(&["third"]))
        .await
        .unwrap();
    ctx.producer.flush().await.unwrap();
    assert_eq!(current.next_descriptors(1).await.unwrap()[0].sequence, 2);

    let replacement = Consumer::new(ctx.wal.clone(), ctx.store.clone(), Some(1))
        .await
        .unwrap();
    insta::assert_debug_snapshot!(current.next_descriptors(1).await.unwrap(), @"[]");
    insta::assert_compact_debug_snapshot!(current.ack_through(2).await.unwrap_err(), @"Fenced");
    previous.close().await.unwrap();
    current.close().await.unwrap();
    replacement.close().await.unwrap();
    ctx.producer.close().await.unwrap();
}
