#![cfg(target_os = "linux")]

mod common;

use {
    crate::common::{TEST_STREAM_NAME, TestContextBuilder, TestEvent},
    agave_event_system::{
        Event, StreamConfig, event,
        publisher::{PublishError, Publisher},
        subscriber::{DecodedMessage, StreamExplorer, Subscriber, Typed},
    },
    std::{
        assert_matches,
        num::NonZeroUsize,
        path::Path,
        sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        },
        time::{Duration, Instant},
    },
    wincode_dynamic::Value,
};

const CAPACITY: usize = 8;

fn stream_config(subscriber_slots: usize) -> StreamConfig {
    StreamConfig {
        capacity: CAPACITY,
        publisher_slots: 1,
        subscriber_slots,
    }
}

fn batch_bound(bound: usize) -> NonZeroUsize {
    NonZeroUsize::new(bound).unwrap()
}

fn connect_retained<E>(path: &Path, bound: usize) -> Subscriber<Typed<E>>
where
    E: Event + for<'de> wincode::Deserialize<'de, Dst = E> + wincode_dynamic::SchemaDynamic,
{
    // SAFETY: the tests publish through `Publisher::publish`, one event at a time, or
    // through batches that stay within `bound`.
    unsafe {
        StreamExplorer::new(path.to_path_buf())
            .available_streams()
            .next()
            .unwrap()
            .try_connect_typed_retained::<E>(batch_bound(bound))
    }
    .unwrap()
}

fn drain_values(subscriber: &mut Subscriber<Typed<TestEvent>>) -> Vec<u64> {
    let mut values = Vec::new();
    while let Ok(message) = subscriber.try_recv() {
        values.push(message.decode().unwrap().value);
    }
    values
}

fn publish_values(publisher: &mut Publisher<TestEvent>, values: std::ops::Range<u64>) {
    for value in values {
        publisher.publish(&TestEvent { value }).unwrap();
    }
}

#[test]
fn retained_subscriber_receives_events_published_before_it_connected() {
    let test_context = TestContextBuilder::new()
        .with_policy_enabling_all_streams()
        .build();
    let factory = test_context
        .event_system
        .create_stream::<TestEvent>(TEST_STREAM_NAME, stream_config(2))
        .unwrap();
    let mut publisher = factory.try_create_publisher().unwrap();
    publish_values(&mut publisher, 0..5);

    let mut retained = connect_retained::<TestEvent>(&test_context.event_system_path(), 1);
    let mut latest = StreamExplorer::new(test_context.event_system_path())
        .available_streams()
        .next()
        .unwrap()
        .try_connect_typed::<TestEvent>()
        .unwrap();

    assert_eq!(drain_values(&mut retained), [0, 1, 2, 3, 4]);
    assert_eq!(drain_values(&mut latest), Vec::<u64>::new());
    publish_values(&mut publisher, 5..6);
    assert_eq!(drain_values(&mut retained), [5]);
}

#[test]
fn retained_subscriber_leaves_out_as_many_of_the_oldest_events_as_the_batch_bound() {
    let test_context = TestContextBuilder::new()
        .with_policy_enabling_all_streams()
        .build();
    let factory = test_context
        .event_system
        .create_stream::<TestEvent>(TEST_STREAM_NAME, stream_config(3))
        .unwrap();
    let mut publisher = factory.try_create_publisher().unwrap();
    publish_values(&mut publisher, 0..20);

    let path = test_context.event_system_path();
    let mut one = connect_retained::<TestEvent>(&path, 1);
    let mut three = connect_retained::<TestEvent>(&path, 3);
    let mut unbounded = connect_retained::<TestEvent>(&path, usize::MAX);

    assert_eq!(drain_values(&mut one), (13..20).collect::<Vec<_>>());
    assert_eq!(drain_values(&mut three), (15..20).collect::<Vec<_>>());
    assert_eq!(drain_values(&mut unbounded), Vec::<u64>::new());
}

#[test]
fn retained_subscriber_leaves_publishers_room_for_the_batch_bound_until_it_reads() {
    let test_context = TestContextBuilder::new()
        .with_policy_enabling_all_streams()
        .build();
    let factory = test_context
        .event_system
        .create_stream::<TestEvent>(TEST_STREAM_NAME, stream_config(1))
        .unwrap();
    let mut publisher = factory.try_create_publisher().unwrap();
    publish_values(&mut publisher, 0..20);
    let mut retained = connect_retained::<TestEvent>(&test_context.event_system_path(), 2);

    publish_values(&mut publisher, 20..22);
    assert_matches!(
        publisher.publish(&TestEvent { value: 22 }),
        Err(PublishError::FailedToSend)
    );

    assert_eq!(drain_values(&mut retained), (14..22).collect::<Vec<_>>());
    publisher.publish(&TestEvent { value: 22 }).unwrap();
}

#[test]
fn retained_subscriber_stays_correct_with_batches_within_the_bound() {
    let test_context = TestContextBuilder::new()
        .with_policy_enabling_all_streams()
        .build();
    let factory = test_context
        .event_system
        .create_stream::<TestEvent>(TEST_STREAM_NAME, stream_config(1))
        .unwrap();
    let mut publisher = factory.try_create_publisher().unwrap();
    let events: Vec<_> = (0..20).map(|value| TestEvent { value }).collect();
    for batch in events.chunks(4) {
        publisher.publish_batch(batch).unwrap();
    }

    let mut retained = connect_retained::<TestEvent>(&test_context.event_system_path(), 4);

    assert_eq!(drain_values(&mut retained), (16..20).collect::<Vec<_>>());
}

#[test]
fn retained_dynamic_subscriber_decodes_events_published_before_it_connected() {
    let test_context = TestContextBuilder::new()
        .with_policy_enabling_all_streams()
        .build();
    let factory = test_context
        .event_system
        .create_stream::<TestEvent>(TEST_STREAM_NAME, stream_config(1))
        .unwrap();
    let mut publisher = factory.try_create_publisher().unwrap();
    publish_values(&mut publisher, 0..2);

    // SAFETY: the publisher publishes one event at a time.
    let mut subscriber = unsafe {
        StreamExplorer::new(test_context.event_system_path())
            .available_streams()
            .next()
            .unwrap()
            .try_connect_dynamic_retained(batch_bound(1))
    }
    .unwrap();

    for value in 0..2u64 {
        let message = subscriber.try_recv().unwrap();
        let DecodedMessage::Struct { mut fields } = message.decode().unwrap() else {
            panic!("TestEvent is a struct");
        };
        assert_eq!(fields.next().unwrap().unwrap().value(), &Value::U64(value));
    }
}

#[event]
#[derive(Debug)]
struct WideEvent {
    words: [u64; 8],
}

/// Subscribers connect again and again while a publisher laps the ring. Every
/// cell they receive must be whole and follow the previous one.
#[test]
fn retained_subscribers_connecting_under_load_never_see_a_torn_or_skipped_event() {
    let test_context = TestContextBuilder::new()
        .with_policy_enabling_all_streams()
        .build();
    let factory = test_context
        .event_system
        .create_stream::<WideEvent>(
            TEST_STREAM_NAME,
            StreamConfig {
                capacity: 16,
                publisher_slots: 1,
                subscriber_slots: 1,
            },
        )
        .unwrap();
    let mut publisher = factory.try_create_publisher().unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let publisher_stop = stop.clone();
    let publisher_thread = std::thread::spawn(move || {
        let mut next = 0u64;
        while !publisher_stop.load(Ordering::Relaxed) {
            if publisher.publish(&WideEvent { words: [next; 8] }).is_ok() {
                next = next.wrapping_add(1);
            }
        }
    });

    let path = test_context.event_system_path();
    let deadline = Instant::now()
        .checked_add(Duration::from_millis(1500))
        .unwrap();
    let mut connections = 0u32;
    while Instant::now() < deadline {
        let mut subscriber = connect_retained::<WideEvent>(&path, 1);
        connections = connections.wrapping_add(1);
        let mut previous = None::<u64>;
        for _ in 0..40 {
            let Ok(message) = subscriber.try_recv() else {
                continue;
            };
            let words = message.decode().unwrap().words;
            assert!(words.iter().all(|word| *word == words[0]), "torn event");
            if let Some(previous) = previous {
                assert_eq!(words[0], previous.wrapping_add(1), "skipped event");
            }
            previous = Some(words[0]);
        }
    }

    stop.store(true, Ordering::Relaxed);
    publisher_thread.join().unwrap();
    assert!(connections > 50, "only {connections} connections");
}
