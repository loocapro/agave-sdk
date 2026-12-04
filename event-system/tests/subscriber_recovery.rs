#![cfg(target_os = "linux")]

mod common;

use {
    crate::common::{TEST_STREAM_NAME, TestContextBuilder, TestEvent},
    agave_event_system::{
        EventSystem, PublisherFactory, StreamConfig,
        publisher::{PublishError, Publisher},
        stream_policy::StreamPolicy,
        subscriber::{
            AvailableStream, StreamExplorer, Subscriber, TryConnectError, TryConnectTypedError,
            TryRecoverError, TryRecoverTypedError, TryRecvError, Typed,
        },
    },
    std::{
        assert_matches, fs,
        path::{Path, PathBuf},
        process::{Child, Command},
        time::{Duration, Instant},
    },
    tempfile::TempDir,
};

const CAPACITY: usize = 4;
const CONFIG: StreamConfig = StreamConfig {
    capacity: CAPACITY,
    publisher_slots: 1,
    subscriber_slots: 1,
};
const CHILD_TEST_NAME: &str = "attached_subscriber_process";
const EVENT_SYSTEM_VARIABLE: &str = "AGAVE_EVENT_SYSTEM_TEST_CHILD_EVENT_SYSTEM";
const SIGNALS_VARIABLE: &str = "AGAVE_EVENT_SYSTEM_TEST_CHILD_SIGNALS";
const SLOT_INDEX_SIGNAL: &str = "slot-index";
const CONSUMED_SIGNAL: &str = "consumed";
const WAIT_LIMIT: Duration = Duration::from_secs(60);

fn available_stream(event_system_path: &Path) -> AvailableStream {
    StreamExplorer::new(event_system_path.to_path_buf())
        .available_streams()
        .next()
        .unwrap()
}

fn publish_until_rejected(publisher: &mut Publisher<TestEvent>, first_value: u64) -> Vec<u64> {
    let mut accepted = Vec::new();
    for value in (first_value..).take(3 * CAPACITY) {
        match publisher.publish(&TestEvent { value }) {
            Ok(()) => accepted.push(value),
            Err(PublishError::FailedToSend) => {}
            Err(error) => panic!("unexpected publish error: {error}"),
        }
    }
    accepted
}

fn drain_values(subscriber: &mut Subscriber<Typed<TestEvent>>) -> Vec<u64> {
    let mut values = Vec::new();
    while let Ok(message) = subscriber.try_recv() {
        values.push(message.decode().unwrap().value);
    }
    values
}

fn wait_for_file(path: &Path) -> String {
    let deadline = Instant::now().checked_add(WAIT_LIMIT).unwrap();
    loop {
        if let Ok(contents) = fs::read_to_string(path) {
            return contents;
        }
        assert!(
            Instant::now() < deadline,
            "{} never appeared",
            path.display()
        );
        std::thread::sleep(Duration::from_millis(5));
    }
}

fn signal(signals: &Path, name: &str, contents: &str) {
    let staged = signals.join(format!("{name}.staged"));
    fs::write(&staged, contents).unwrap();
    fs::rename(staged, signals.join(name)).unwrap();
}

/// Not a test of its own: the body of the subscriber process spawned by
/// `recovered_subscriber_resumes_after_its_process_is_killed`. It does nothing
/// unless the environment of that test selects it.
#[test]
fn attached_subscriber_process() {
    let (Some(event_system_path), Some(signals)) = (
        std::env::var_os(EVENT_SYSTEM_VARIABLE),
        std::env::var_os(SIGNALS_VARIABLE),
    ) else {
        return;
    };
    let (event_system_path, signals) = (PathBuf::from(event_system_path), PathBuf::from(signals));

    let mut subscriber = available_stream(&event_system_path)
        .try_connect_typed::<TestEvent>()
        .unwrap();
    signal(
        &signals,
        SLOT_INDEX_SIGNAL,
        &subscriber.slot_index().to_string(),
    );

    for _ in 0..2 {
        drop(subscriber.recv_timeout(WAIT_LIMIT).unwrap());
    }
    signal(&signals, CONSUMED_SIGNAL, "");

    // Wait to be killed by the parent test.
    std::thread::sleep(WAIT_LIMIT);
    std::process::exit(1);
}

fn spawn_subscriber_process(event_system_path: &Path, signals: &Path) -> Child {
    Command::new(std::env::current_exe().unwrap())
        .args(["--exact", CHILD_TEST_NAME, "--test-threads=1"])
        .env(EVENT_SYSTEM_VARIABLE, event_system_path)
        .env(SIGNALS_VARIABLE, signals)
        .spawn()
        .unwrap()
}

struct Stream {
    _directory: TempDir,
    _event_system: EventSystem,
    _factory: PublisherFactory<TestEvent>,
    path: PathBuf,
    publisher: Publisher<TestEvent>,
}

fn create_stream() -> Stream {
    let directory = TempDir::new().unwrap();
    let event_system = EventSystem::new(directory.path()).unwrap();
    event_system.set_stream_policy("on".parse::<StreamPolicy>().unwrap());
    let factory = event_system
        .create_stream::<TestEvent>(TEST_STREAM_NAME, CONFIG)
        .unwrap();
    let publisher = factory.try_create_publisher().unwrap();
    Stream {
        path: directory.path().to_path_buf(),
        _directory: directory,
        _event_system: event_system,
        _factory: factory,
        publisher,
    }
}

#[test]
fn recovered_subscriber_resumes_after_its_process_is_killed() {
    let mut stream = create_stream();
    let signals = TempDir::new().unwrap();
    let mut child = spawn_subscriber_process(&stream.path, signals.path());

    let slot_index: usize = wait_for_file(&signals.path().join(SLOT_INDEX_SIGNAL))
        .parse()
        .unwrap();
    for value in 0..2 {
        stream.publisher.publish(&TestEvent { value }).unwrap();
    }
    wait_for_file(&signals.path().join(CONSUMED_SIGNAL));
    child.kill().unwrap();
    child.wait().unwrap();

    // The dead subscriber's position is frozen: the ring takes one capacity of
    // events past it and rejects the rest.
    let accepted = publish_until_rejected(&mut stream.publisher, 2);
    assert_eq!(accepted, [2, 3, 4, 5]);
    assert_matches!(
        stream.publisher.publish(&TestEvent { value: 99 }),
        Err(PublishError::FailedToSend)
    );
    assert_matches!(
        available_stream(&stream.path).try_connect_typed::<TestEvent>(),
        Err(TryConnectTypedError::Connection(
            TryConnectError::SubscriberSlotsExhausted
        ))
    );

    // SAFETY: the subscriber process was killed and reaped above, and this test
    // is the only user of the stream.
    let mut recovered =
        unsafe { available_stream(&stream.path).try_recover_typed::<TestEvent>(slot_index) }
            .unwrap();

    assert_eq!(recovered.slot_index(), slot_index);
    assert_eq!(drain_values(&mut recovered), accepted);
    assert_matches!(recovered.try_recv().map(|_| ()), Err(TryRecvError::Empty));
    stream
        .publisher
        .publish(&TestEvent { value: 6 })
        .expect("the recovered subscriber frees the ring");
    assert_eq!(drain_values(&mut recovered), [6]);
}

#[test]
fn recovery_resumes_a_subscriber_that_was_never_dropped() {
    let mut stream = create_stream();
    let mut abandoned = available_stream(&stream.path)
        .try_connect_typed::<TestEvent>()
        .unwrap();
    let slot_index = abandoned.slot_index();
    for value in 0..3 {
        stream.publisher.publish(&TestEvent { value }).unwrap();
    }
    drop(abandoned.try_recv().unwrap());
    // Leaking the subscriber stands in for a dead process: the slot is never
    // released and nothing uses the handle again.
    std::mem::forget(abandoned);

    // SAFETY: the abandoned subscriber is forgotten and never used again.
    let mut recovered =
        unsafe { available_stream(&stream.path).try_recover_typed::<TestEvent>(slot_index) }
            .unwrap();

    assert_eq!(drain_values(&mut recovered), [1, 2]);
}

#[test]
fn recovery_rejects_a_slot_index_the_stream_does_not_have() {
    let test_context = TestContextBuilder::new()
        .with_policy_enabling_all_streams()
        .build();
    let (_publisher, _subscriber) = test_context.create_stream_with_subscriber::<TestEvent>();

    // SAFETY: an out of range index is rejected before any slot is touched.
    let result = unsafe {
        available_stream(&test_context.event_system_path()).try_recover_typed::<TestEvent>(1)
    };

    assert_matches!(
        result,
        Err(TryRecoverTypedError::Recovery(
            TryRecoverError::InvalidSlotIndex
        ))
    );
}
