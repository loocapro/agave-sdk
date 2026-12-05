#![cfg(target_os = "linux")]

mod common;

use {
    crate::common::{TestContextBuilder, TestEvent},
    agave_event_system::StreamConfig,
    std::{thread, time::Duration},
};

const ROUNDS: u64 = 200;
const BATCH: u64 = 5;
const PUBLISHERS: usize = 2;
const PAUSE: Duration = Duration::from_millis(1);
const LOST_WAKE_BOUND: Duration = Duration::from_secs(1);

const PARKING_CONFIG: StreamConfig = StreamConfig {
    capacity: 16,
    publisher_slots: PUBLISHERS,
    subscriber_slots: 1,
};

#[test]
fn batches_published_while_the_subscriber_is_parked_wake_it_every_time() {
    let test_context = TestContextBuilder::new()
        .with_policy_enabling_all_streams()
        .build();
    let (factory, mut subscriber) =
        test_context.create_stream_factory_with_subscriber::<TestEvent>(PARKING_CONFIG);
    let publishers: Vec<_> = (0..PUBLISHERS)
        .map(|_| {
            let mut publisher = factory.try_create_publisher().unwrap();
            thread::spawn(move || {
                for round in 0..ROUNDS {
                    thread::sleep(PAUSE);
                    let batch: Vec<_> = (0..BATCH)
                        .map(|offset| TestEvent {
                            value: round * BATCH + offset,
                        })
                        .collect();
                    while publisher.publish_batch(&batch).is_err() {
                        thread::yield_now();
                    }
                }
            })
        })
        .collect();

    let mut received = 0;
    while received < ROUNDS * BATCH * PUBLISHERS as u64 {
        subscriber
            .recv_timeout(LOST_WAKE_BOUND)
            .expect("a publish_batch wakes the parked subscriber");
        received += 1;
    }
    for publisher in publishers {
        publisher.join().unwrap();
    }
}
