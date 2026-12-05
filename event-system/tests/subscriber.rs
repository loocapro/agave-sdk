#![cfg(target_os = "linux")]

mod common;

use {
    crate::common::{TEST_CONFIG, TEST_EVENT, TestContextBuilder, TestEvent},
    agave_event_system::{
        StreamConfig, event,
        publisher::PublishError,
        subscriber::{RecvTimeoutError, StreamExplorer, TryRecvError},
    },
    rstest::rstest,
    std::{
        assert_matches,
        num::NonZeroUsize,
        time::{Duration, Instant},
    },
};

#[rstest]
fn recv_timeout_errors_when_no_message_is_published(
    #[values(Duration::ZERO, Duration::from_micros(10))] timeout: Duration,
) {
    let test_context = TestContextBuilder::new()
        .with_policy_enabling_all_streams()
        .build();
    let (_publisher, mut subscriber) = test_context.create_stream_with_subscriber::<TestEvent>();

    let wait_start = Instant::now();
    let recv_result = subscriber.recv_timeout(timeout).map(|_message| ());
    let waited = wait_start.elapsed();

    assert_matches!(recv_result, Err(RecvTimeoutError));
    assert!(
        waited >= timeout,
        "recv_timeout returned after {waited:?}, before the {timeout:?} timeout"
    );
}

#[test]
fn recv_timeout_returns_already_published_message() {
    const LONG_DURATION: Duration = Duration::from_secs(10);

    let test_context = TestContextBuilder::new()
        .with_policy_enabling_all_streams()
        .build();
    let (mut publisher, mut subscriber) = test_context.create_stream_with_subscriber();
    publisher.publish(&TEST_EVENT).unwrap();

    let received_event = subscriber
        .recv_timeout(LONG_DURATION)
        .expect("existing message is already in the stream")
        .decode()
        .unwrap();

    assert_eq!(received_event, TEST_EVENT);
}

#[test]
fn payload_is_the_encoded_event_that_the_message_decodes_from() {
    let test_context = TestContextBuilder::new()
        .with_policy_enabling_all_streams()
        .build();
    let (mut publisher, mut subscriber) = test_context.create_stream_with_subscriber();
    publisher.publish(&TEST_EVENT).unwrap();

    let message = subscriber.try_recv().unwrap();

    assert_eq!(
        message.payload(),
        wincode::serialize(&TEST_EVENT).unwrap().as_slice()
    );
    assert_eq!(message.decode().unwrap(), TEST_EVENT);
}

#[event(max_serialized_size = 32)]
#[derive(Debug, PartialEq)]
struct BoundedEvent {
    values: Vec<u8>,
}

#[test]
fn payload_of_a_variable_size_event_is_the_whole_cell() {
    let test_context = TestContextBuilder::new()
        .with_policy_enabling_all_streams()
        .build();
    let (mut publisher, mut subscriber) = test_context.create_stream_with_subscriber();
    let event = BoundedEvent {
        values: vec![1, 2, 3],
    };
    publisher.publish(&event).unwrap();

    let message = subscriber.try_recv().unwrap();
    let encoded_event = wincode::serialize(&event).unwrap();

    assert_eq!(message.payload().len(), 32);
    assert_eq!(&message.payload()[..encoded_event.len()], encoded_event);
    assert_eq!(message.decode().unwrap(), event);
}

#[test]
fn payload_is_available_to_dynamic_subscribers() {
    let test_context = TestContextBuilder::new()
        .with_policy_enabling_all_streams()
        .build();
    let config = StreamConfig {
        subscriber_slots: 2,
        ..TEST_CONFIG
    };
    let (factory, _typed_subscriber) =
        test_context.create_stream_factory_with_subscriber::<TestEvent>(config);
    let mut publisher = factory.try_create_publisher().unwrap();
    let mut dynamic_subscriber = StreamExplorer::new(test_context.event_system_path())
        .available_streams()
        .next()
        .unwrap()
        .try_connect_dynamic()
        .unwrap();
    publisher.publish(&TEST_EVENT).unwrap();

    let message = dynamic_subscriber.try_recv().unwrap();

    assert_eq!(
        message.payload(),
        wincode::serialize(&TEST_EVENT).unwrap().as_slice()
    );
}

#[test]
fn try_recv_batch_returns_consecutive_messages_of_one_lane() {
    let test_context = TestContextBuilder::new()
        .with_policy_enabling_all_streams()
        .build();
    let (mut publisher, mut subscriber) = test_context.create_stream_with_subscriber();
    let events: Vec<_> = (0..3).map(|value| TestEvent { value }).collect();
    publisher.publish_batch(&events).unwrap();

    let batch = subscriber
        .try_recv_batch(NonZeroUsize::new(2).unwrap())
        .unwrap();
    assert_eq!(batch.len(), 2);
    assert_eq!(batch.decode(0).unwrap().unwrap(), events[0]);
    assert_eq!(batch.decode(1).unwrap().unwrap(), events[1]);
    assert_eq!(
        batch.payload(1).unwrap(),
        wincode::serialize(&events[1]).unwrap().as_slice()
    );
    assert!(batch.decode(2).is_none());
    assert!(batch.payload(2).is_none());
    assert_eq!(batch.lane_metadata().lane(), 0);
    drop(batch);

    let batch = subscriber.try_recv_batch(NonZeroUsize::MAX).unwrap();
    assert_eq!(batch.len(), 1);
    assert_eq!(batch.decode(0).unwrap().unwrap(), events[2]);
    drop(batch);
    assert_matches!(
        subscriber
            .try_recv_batch(NonZeroUsize::MAX)
            .map(|_batch| ()),
        Err(TryRecvError::Empty)
    );
}

#[test]
fn try_recv_batch_holds_the_position_until_it_is_dropped() {
    let test_context = TestContextBuilder::new()
        .with_policy_enabling_all_streams()
        .build();
    let (mut publisher, mut subscriber) = test_context.create_stream_with_subscriber();
    let events: Vec<_> = (0..5).map(|value| TestEvent { value }).collect();
    publisher.publish_batch(&events).unwrap();

    let batch = subscriber.try_recv_batch(NonZeroUsize::MAX).unwrap();
    assert_eq!(batch.len(), 5);
    assert_matches!(
        publisher.publish_batch(&events),
        Err(PublishError::FailedToSend)
    );
    drop(batch);

    publisher.publish_batch(&events).unwrap();
}

#[test]
fn a_deferred_message_stays_in_the_stream_and_is_received_again() {
    let test_context = TestContextBuilder::new()
        .with_policy_enabling_all_streams()
        .build();
    let (mut publisher, mut subscriber) = test_context.create_stream_with_subscriber();
    let events: Vec<_> = (0..2).map(|value| TestEvent { value }).collect();
    publisher.publish_batch(&events).unwrap();

    subscriber.try_recv().unwrap().defer();
    assert_eq!(subscriber.is_lane_drained(0), Some(false));

    let message = subscriber.try_recv().unwrap();
    assert_eq!(message.decode().unwrap(), events[0]);
    drop(message);
    assert_eq!(subscriber.try_recv().unwrap().decode().unwrap(), events[1]);
    assert_matches!(subscriber.try_recv().map(|_| ()), Err(TryRecvError::Empty));
}

#[test]
fn lane_position_counts_received_messages_and_not_a_deferred_one() {
    let test_context = TestContextBuilder::new()
        .with_policy_enabling_all_streams()
        .build();
    let (mut publisher, mut subscriber) = test_context.create_stream_with_subscriber();
    let events: Vec<_> = (0..2).map(|value| TestEvent { value }).collect();
    publisher.publish_batch(&events).unwrap();
    let start = subscriber.lane_position(0).unwrap();

    drop(subscriber.try_recv().unwrap());
    subscriber.try_recv().unwrap().defer();

    assert_eq!(subscriber.lane_position(0), Some(start + 1));
    assert_eq!(subscriber.lane_position(usize::MAX), None);
}
