#![cfg(target_os = "linux")]

mod common;

use {
    crate::common::{
        TEST_CONFIG, TEST_EVENT, TEST_STREAM_NAME, TestContextBuilder, TestEvent, assert_received,
    },
    agave_event_system::{
        publisher::PublishError,
        subscriber::{
            AvailableStream, Dynamic, StreamExplorer, Subscriber, SubscriberOwner, TryConnectError,
            TryRecoverError, Typed,
        },
    },
    std::{
        assert_matches,
        io::{BufRead, BufReader},
        num::NonZeroU32,
        path::PathBuf,
        process::{Command, Stdio},
        time::Duration,
    },
};

// The stream's queue holds the configured capacity rounded up to a power of two.
const RING_CAPACITY: usize = TEST_CONFIG.capacity.next_power_of_two();

const SUBSCRIBER_PROCESS_TEST: &str = "subscriber_process";
const EVENT_SYSTEM_PATH_VARIABLE: &str = "AGAVE_EVENT_SYSTEM_TEST_SUBSCRIBER_PROCESS";
const RECEIVED_BEFORE_KILL: u64 = 2;
const LONG_DURATION: Duration = Duration::from_secs(60);

fn available_stream(event_system_path: PathBuf) -> AvailableStream {
    StreamExplorer::new(event_system_path)
        .available_streams()
        .next()
        .unwrap()
}

// The child process of the test below; a no-op when run on its own.
#[test]
fn subscriber_process() {
    let Some(event_system_path) = std::env::var_os(EVENT_SYSTEM_PATH_VARIABLE) else {
        return;
    };
    let mut subscriber = available_stream(event_system_path.into())
        .try_connect_typed::<TestEvent>()
        .unwrap();
    eprintln!("{}", subscriber.slot_index());
    for _ in 0..RECEIVED_BEFORE_KILL {
        drop(subscriber.recv_timeout(LONG_DURATION).unwrap());
    }
    eprintln!("received");
    std::io::stdin().read_line(&mut String::new()).unwrap();
}

#[test]
fn recovered_subscriber_resumes_after_its_process_is_killed() {
    let test_context = TestContextBuilder::new()
        .with_policy_enabling_all_streams()
        .build();
    let mut publisher = test_context
        .event_system
        .create_stream::<TestEvent>(TEST_STREAM_NAME, TEST_CONFIG)
        .unwrap()
        .try_create_publisher()
        .unwrap();
    let path = test_context.event_system_path();
    let mut subscriber_process = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", SUBSCRIBER_PROCESS_TEST, "--nocapture"])
        .env(EVENT_SYSTEM_PATH_VARIABLE, &path)
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut reports = BufReader::new(subscriber_process.stderr.take().unwrap()).lines();

    let slot_index: usize = reports.next().unwrap().unwrap().parse().unwrap();
    for value in 0..RECEIVED_BEFORE_KILL {
        publisher.publish(&TestEvent { value }).unwrap();
    }
    assert_eq!(reports.next().unwrap().unwrap(), "received");
    subscriber_process.kill().unwrap();
    subscriber_process.wait().unwrap();

    let unread: Vec<u64> = (RECEIVED_BEFORE_KILL..).take(RING_CAPACITY).collect();
    for &value in &unread {
        publisher.publish(&TestEvent { value }).unwrap();
    }
    assert_matches!(
        publisher.publish(&TEST_EVENT),
        Err(PublishError::FailedToSend)
    );
    assert_matches!(
        available_stream(path.clone()).try_connect_dynamic(),
        Err(TryConnectError::SubscriberSlotsExhausted)
    );

    // SAFETY: the stream has no slot with this index, so no slot is touched.
    assert_matches!(
        unsafe {
            available_stream(path.clone()).try_recover::<Dynamic>(TEST_CONFIG.subscriber_slots)
        },
        Err(TryRecoverError::InvalidSlotIndex)
    );
    // SAFETY: the subscriber process is killed and reaped, and this test is the
    // only other user of the stream.
    let mut recovered =
        unsafe { available_stream(path).try_recover::<Typed<TestEvent>>(slot_index) }.unwrap();

    let received: Vec<u64> =
        std::iter::from_fn(|| Some(recovered.try_recv().ok()?.decode().unwrap().value)).collect();
    assert_eq!(received, unread);
    publisher.publish(&TEST_EVENT).unwrap();
    assert_received([&mut recovered]);
}

fn owner(tag: u32) -> SubscriberOwner {
    SubscriberOwner::new(NonZeroU32::new(tag).unwrap())
}

fn owned_stream(event_system_path: PathBuf, tag: u32) -> AvailableStream {
    available_stream(event_system_path).owned_by(owner(tag))
}

fn received(subscriber: &mut Subscriber<Typed<TestEvent>>) -> Vec<u64> {
    std::iter::from_fn(|| Some(subscriber.try_recv().ok()?.decode().unwrap().value)).collect()
}

#[test]
fn an_owned_recovery_resumes_a_subscriber_that_connected_with_its_owner() {
    let test_context = TestContextBuilder::new()
        .with_policy_enabling_all_streams()
        .build();
    let mut publisher = test_context
        .event_system
        .create_stream::<TestEvent>(TEST_STREAM_NAME, TEST_CONFIG)
        .unwrap()
        .try_create_publisher()
        .unwrap();
    let path = test_context.event_system_path();
    let mut abandoned = owned_stream(path.clone(), 7)
        .try_connect_typed::<TestEvent>()
        .unwrap();
    for value in 0..3 {
        publisher.publish(&TestEvent { value }).unwrap();
    }
    drop(abandoned.try_recv().unwrap());
    let slot_index = abandoned.slot_index();
    // Leaking the subscriber stands in for a dead process.
    std::mem::forget(abandoned);

    // SAFETY: the subscriber that connected with owner 7 is forgotten.
    let mut recovered =
        unsafe { owned_stream(path, 7).try_recover::<Typed<TestEvent>>(slot_index) }.unwrap();

    assert_eq!(received(&mut recovered), [1, 2]);
}

#[test]
fn an_owned_recovery_leaves_the_slot_to_a_subscriber_of_another_owner_or_of_none() {
    for tag in [None, Some(8)] {
        let test_context = TestContextBuilder::new()
            .with_policy_enabling_all_streams()
            .build();
        let mut publisher = test_context
            .event_system
            .create_stream::<TestEvent>(TEST_STREAM_NAME, TEST_CONFIG)
            .unwrap()
            .try_create_publisher()
            .unwrap();
        let path = test_context.event_system_path();
        let stream = match tag {
            Some(tag) => owned_stream(path.clone(), tag),
            None => available_stream(path.clone()),
        };
        let mut holder = stream.try_connect_typed::<TestEvent>().unwrap();
        for value in 0..3 {
            publisher.publish(&TestEvent { value }).unwrap();
        }
        drop(holder.try_recv().unwrap());

        // SAFETY: owner 7 has no subscriber, and the slot of any other is left
        // untouched.
        let refused = unsafe { owned_stream(path, 7).try_recover::<Dynamic>(holder.slot_index()) };

        assert_matches!(refused, Err(TryRecoverError::OwnerMismatch));
        assert_eq!(received(&mut holder), [1, 2]);
        publisher.publish(&TestEvent { value: 3 }).unwrap();
        assert_eq!(received(&mut holder), [3]);
    }
}

#[test]
fn an_owned_recovery_of_a_free_slot_is_refused_and_leaves_it_free() {
    let test_context = TestContextBuilder::new()
        .with_policy_enabling_all_streams()
        .build();
    let _publisher_factory = test_context
        .event_system
        .create_stream::<TestEvent>(TEST_STREAM_NAME, TEST_CONFIG)
        .unwrap();
    let path = test_context.event_system_path();

    // SAFETY: no subscriber holds the slot.
    let refused = unsafe { owned_stream(path.clone(), 7).try_recover::<Dynamic>(0) };

    assert_matches!(refused, Err(TryRecoverError::OwnerMismatch));
    assert!(available_stream(path).try_connect_dynamic().is_ok());
}
