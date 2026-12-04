#![cfg(target_os = "linux")]

mod common;

use {
    crate::common::{TEST_CONFIG, TEST_EVENT, TestContextBuilder, TestEvent},
    agave_event_system::StreamConfig,
    std::sync::mpsc,
};

const TWO_LANES: StreamConfig = StreamConfig {
    publisher_slots: 2,
    ..TEST_CONFIG
};

#[test]
fn lane_is_drained_until_a_message_is_published_on_it() {
    let test_context = TestContextBuilder::new()
        .with_policy_enabling_all_streams()
        .build();
    let (factory, mut subscriber) =
        test_context.create_stream_factory_with_subscriber::<TestEvent>(TWO_LANES);
    let mut first_publisher = factory.try_create_publisher().unwrap();
    let mut second_publisher = factory.try_create_publisher().unwrap();
    assert_eq!(subscriber.is_lane_drained(0), Some(true));
    assert_eq!(subscriber.is_lane_drained(1), Some(true));

    second_publisher.publish(&TEST_EVENT).unwrap();
    let drained = [0, 1].map(|lane| subscriber.is_lane_drained(lane).unwrap());
    assert_eq!(drained.iter().filter(|drained| !**drained).count(), 1);

    let lane = subscriber.try_recv().unwrap().lane_metadata().lane();
    assert!(!drained[lane]);
    assert_eq!(subscriber.is_lane_drained(0), Some(true));
    assert_eq!(subscriber.is_lane_drained(1), Some(true));

    first_publisher.publish(&TEST_EVENT).unwrap();
    first_publisher.publish(&TEST_EVENT).unwrap();
    drop(subscriber.try_recv().unwrap());
    assert!(
        (0..2).any(|lane| subscriber.is_lane_drained(lane) == Some(false)),
        "one of the two messages is still unread"
    );
    drop(subscriber.try_recv().unwrap());
    assert!((0..2).all(|lane| subscriber.is_lane_drained(lane) == Some(true)));
}

#[test]
fn lane_out_of_range_is_not_a_lane() {
    let test_context = TestContextBuilder::new()
        .with_policy_enabling_all_streams()
        .build();
    let (_factory, subscriber) =
        test_context.create_stream_factory_with_subscriber::<TestEvent>(TWO_LANES);

    assert_eq!(subscriber.is_lane_drained(2), None);
    assert_eq!(subscriber.is_lane_drained(usize::MAX), None);
}

#[test]
fn lane_is_drained_ignores_messages_published_before_the_subscriber_joined() {
    let test_context = TestContextBuilder::new()
        .with_policy_enabling_all_streams()
        .build();
    let factory = test_context
        .event_system
        .create_stream::<TestEvent>(common::TEST_STREAM_NAME, TEST_CONFIG)
        .unwrap();
    let mut publisher = factory.try_create_publisher().unwrap();
    publisher.publish(&TEST_EVENT).unwrap();

    let subscriber =
        agave_event_system::subscriber::StreamExplorer::new(test_context.event_system_path())
            .available_streams()
            .next()
            .unwrap()
            .try_connect_typed::<TestEvent>()
            .unwrap();

    assert_eq!(subscriber.is_lane_drained(0), Some(true));
}

/// A publication that completed before the call, as signalled by the publisher
/// thread over a channel, is never missed.
#[test]
fn completed_publication_is_visible_to_a_later_call() {
    const ROUNDS: u64 = 20_000;

    let test_context = TestContextBuilder::new()
        .with_policy_enabling_all_streams()
        .build();
    let (mut publisher, mut subscriber) = test_context.create_stream_with_subscriber::<TestEvent>();
    let (published_sender, published_receiver) = mpsc::sync_channel(0);
    let (consumed_sender, consumed_receiver) = mpsc::sync_channel(0);
    let publisher_thread = std::thread::spawn(move || {
        for value in 0..ROUNDS {
            publisher.publish(&TestEvent { value }).unwrap();
            published_sender.send(()).unwrap();
            consumed_receiver.recv().unwrap();
        }
    });

    for value in 0..ROUNDS {
        published_receiver.recv().unwrap();
        assert_eq!(subscriber.is_lane_drained(0), Some(false), "round {value}");
        assert_eq!(
            subscriber.try_recv().unwrap().decode().unwrap().value,
            value
        );
        assert_eq!(subscriber.is_lane_drained(0), Some(true), "round {value}");
        consumed_sender.send(()).unwrap();
    }
    publisher_thread.join().unwrap();
}
