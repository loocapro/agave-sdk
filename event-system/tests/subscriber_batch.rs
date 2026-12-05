#![cfg(target_os = "linux")]

mod common;

use {
    crate::common::{TEST_CONFIG, TEST_EVENT, TEST_STREAM_NAME, TestContextBuilder, TestEvent},
    agave_event_system::{
        publisher::PublishError,
        subscriber::{DecodedMessage, StreamExplorer, TryRecvError},
        wincode_dynamic::Value,
    },
    std::{assert_matches, num::NonZeroUsize},
};

// The stream's queue holds the configured capacity rounded up to a power of two.
const RING_CAPACITY: usize = TEST_CONFIG.capacity.next_power_of_two();

fn test_events() -> Vec<TestEvent> {
    (0..)
        .map(|value| TestEvent { value })
        .take(RING_CAPACITY)
        .collect()
}

#[test]
fn try_recv_batch_returns_up_to_max_consecutive_messages_of_one_lane() {
    let test_context = TestContextBuilder::new()
        .with_policy_enabling_all_streams()
        .build();
    let (mut publisher, mut subscriber) = test_context.create_stream_with_subscriber();
    let events = test_events();
    publisher.publish_batch(&events).unwrap();
    let max = NonZeroUsize::new(2).unwrap();

    let batch = subscriber.try_recv_batch(max).unwrap();
    let decoded: Vec<_> = (0..batch.len())
        .map(|index| batch.decode(index).unwrap().unwrap())
        .collect();
    assert_eq!(decoded, events[..max.get()]);
    assert!(batch.decode(max.get()).is_none());
    assert_eq!(batch.lane_metadata().lane(), 0);
    drop(batch);

    let batch = subscriber.try_recv_batch(NonZeroUsize::MAX).unwrap();
    assert_eq!(batch.len(), events[max.get()..].len());
    drop(batch);
    assert_matches!(
        subscriber
            .try_recv_batch(NonZeroUsize::MAX)
            .map(|_batch| ()),
        Err(TryRecvError::Empty)
    );
}

#[test]
fn try_recv_batch_holds_its_messages_until_it_is_dropped() {
    let test_context = TestContextBuilder::new()
        .with_policy_enabling_all_streams()
        .build();
    let (mut publisher, mut subscriber) = test_context.create_stream_with_subscriber();
    publisher.publish_batch(&test_events()).unwrap();

    let batch = subscriber.try_recv_batch(NonZeroUsize::MAX).unwrap();
    assert_matches!(
        publisher.publish(&TEST_EVENT),
        Err(PublishError::FailedToSend)
    );
    drop(batch);

    publisher.publish(&TEST_EVENT).unwrap();
}

#[test]
fn try_recv_batch_decodes_messages_dynamically() {
    let test_context = TestContextBuilder::new()
        .with_policy_enabling_all_streams()
        .build();
    let mut publisher = test_context
        .event_system
        .create_stream::<TestEvent>(TEST_STREAM_NAME, TEST_CONFIG)
        .unwrap()
        .try_create_publisher()
        .unwrap();
    let mut subscriber = StreamExplorer::new(test_context.event_system_path())
        .available_streams()
        .next()
        .unwrap()
        .try_connect_dynamic()
        .unwrap();
    publisher.publish(&TEST_EVENT).unwrap();

    let batch = subscriber.try_recv_batch(NonZeroUsize::MAX).unwrap();
    let Some(Ok(DecodedMessage::Struct { mut fields })) = batch.decode(0) else {
        panic!("TestEvent decodes as a struct");
    };
    assert_eq!(
        fields.next().unwrap().unwrap().value(),
        &Value::U64(TEST_EVENT.value)
    );
}
