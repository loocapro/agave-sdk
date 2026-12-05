#![cfg(target_os = "linux")]

mod common;

use {
    crate::common::{
        TEST_CONFIG, TEST_EVENT, TEST_STREAM_NAME, TestContextBuilder, TestEvent, assert_received,
    },
    agave_event_system::{
        publisher::PublishError,
        subscriber::{AvailableStream, StreamExplorer, TryConnectError, TryRecoverError},
    },
    std::{
        assert_matches,
        io::{BufRead, BufReader},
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

/// The subscriber process killed by `recovered_subscriber_resumes_after_its_process_is_killed`,
/// a no-op unless that test spawns it. Reports its slot index, then that it received
/// [`RECEIVED_BEFORE_KILL`] messages, then blocks until it is killed.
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
        unsafe { available_stream(path.clone()).try_recover_dynamic(TEST_CONFIG.subscriber_slots) },
        Err(TryRecoverError::InvalidSlotIndex)
    );
    // SAFETY: the subscriber process is killed and reaped, and this test is the
    // only other user of the stream.
    let mut recovered =
        unsafe { available_stream(path).try_recover_typed::<TestEvent>(slot_index) }.unwrap();

    let received: Vec<u64> =
        std::iter::from_fn(|| Some(recovered.try_recv().ok()?.decode().unwrap().value)).collect();
    assert_eq!(received, unread);
    publisher.publish(&TEST_EVENT).unwrap();
    assert_received([&mut recovered]);
}
