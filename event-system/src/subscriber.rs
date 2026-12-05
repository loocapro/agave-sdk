pub use wincode::ReadError;
use {
    crate::{backend, stream_name::StreamName},
    std::{marker::PhantomData, num::NonZeroUsize, path::PathBuf, time::Duration},
    wincode::Deserialize,
    wincode_dynamic::{Decoder, Fields, RootSchema},
};

/// A [`StreamExplorer`] listens to a given directory for event streams that are created
/// by [`EventSystem::create_stream`](crate::EventSystem::create_stream) in the same
/// directory.
///
/// To subscribe to a stream, simply use the [`StreamExplorer::available_streams] API
/// which yields an iterator over streams that can be subscribed to.
#[derive(Debug)]
pub struct StreamExplorer(backend::StreamExplorer);

impl StreamExplorer {
    pub fn new(event_system_directory: PathBuf) -> Self {
        Self(backend::StreamExplorer::new(event_system_directory))
    }

    /// Iterates over streams that are available to be subscribed to.
    ///
    /// A stream can be subscribed to with [`AvailableStream::try_connect_dynamic`] or
    /// [`AvailableStream::try_connect_typed`].
    pub fn available_streams(&self) -> impl Iterator<Item = AvailableStream> + '_ {
        self.0.available_streams().map(AvailableStream)
    }
}

/// Marker for dynamically reflecting over stream messages.
/// See [`Subscriber`] for details on subscriber modes.
#[derive(Debug)]
pub struct Dynamic;

/// Marker for decoding stream messages into a statically typed `T`.
/// See [`Subscriber`] for details on subscriber modes.
pub struct Typed<T> {
    _marker: PhantomData<fn() -> T>,
}

impl<T> std::fmt::Debug for Typed<T> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Typed")
            .field("_marker", &self._marker)
            .finish()
    }
}

/// A subscriber to a specific event stream. This
/// subscriber can be created with either [`Dynamic`] mode
/// which lets users dynamically reflect over messages on the stream,
/// or the [`Typed<T>`] mode which returns the T directly if the user
/// knows what T is at compile time.
pub struct Subscriber<Mode> {
    backend: backend::Subscriber,
    mode: PhantomData<Mode>,
}

impl<Mode> std::fmt::Debug for Subscriber<Mode> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Subscriber")
            .field("mode", &std::any::type_name::<Mode>())
            .field("backend", &self.backend)
            .finish()
    }
}

impl<Mode> Subscriber<Mode> {
    /// The name of the stream the subscriber is listening on.
    pub fn stream_name(&self) -> &StreamName {
        self.backend.stream_name()
    }
    /// The name of the type that is sent on the stream.
    pub fn type_name(&self) -> &str {
        self.backend.type_name()
    }

    /// The index of the subscriber slot this subscriber holds on the stream.
    ///
    /// A slot is released when the subscriber is dropped. If the process dies
    /// first, the slot keeps limiting the publishers until it is taken over with
    /// [`AvailableStream::try_recover_dynamic`] or
    /// [`AvailableStream::try_recover_typed`], so record the index somewhere a
    /// replacement can find it.
    pub fn slot_index(&self) -> usize {
        self.backend.slot_index()
    }

    /// Returns a message if there is any unseen message in the stream.
    pub fn try_recv(&mut self) -> Result<StreamMessage<'_, Mode>, TryRecvError> {
        self.backend.try_recv().map(StreamMessage::new)
    }

    /// Returns up to `max` consecutive unseen messages published on one lane, or
    /// [`TryRecvError::Empty`] if there are none. The batch holds the subscriber's
    /// position until it is dropped, like a [`StreamMessage`] does.
    ///
    /// This receives a backlog with one reservation instead of one per message.
    pub fn try_recv_batch(
        &mut self,
        max: NonZeroUsize,
    ) -> Result<StreamBatch<'_, Mode>, TryRecvError> {
        self.backend.try_recv_batch(max).map(StreamBatch::new)
    }

    /// Returns a message if there is any unseen message in the stream within the given timeout duration.
    pub fn recv_timeout(
        &mut self,
        timeout: Duration,
    ) -> Result<StreamMessage<'_, Mode>, RecvTimeoutError> {
        self.backend.recv_timeout(timeout).map(StreamMessage::new)
    }

    /// Whether this subscriber has received every message published on `lane` as
    /// of this call, or `None` if the stream has no such lane.
    ///
    /// The lane is a [`LaneMetadata::lane`] index. The call compares the lane's
    /// publication position, read once, with this subscriber's position.
    /// `Some(true)` means no message published before that read is left to
    /// receive on the lane:
    ///
    /// - A message whose publication completed before the call is counted, as
    ///   long as something orders the call after the publication, for example
    ///   the publisher telling the caller over a channel or a thread join.
    /// - A message published concurrently with the call may or may not be
    ///   counted, and `Some(true)` can be out of date as soon as it returns.
    /// - A message still being written is not published and is not counted.
    ///
    /// This is a cheap read, so a subscriber that merges lanes in publish order
    /// can call it for each lane while it picks the next message.
    pub fn is_lane_drained(&self, lane: usize) -> Option<bool> {
        self.backend.is_lane_drained(lane)
    }

    /// The number of messages received on `lane` since the stream was created,
    /// by this subscriber and by every earlier holder of its slot that it was
    /// recovered from, or `None` if the stream has no such lane.
    ///
    /// A message given back with [`StreamMessage::defer`] is not counted. Two
    /// equal readings, also across a recovery of the slot, prove that nothing
    /// was received on the lane in between.
    pub fn lane_position(&self, lane: usize) -> Option<u64> {
        self.backend.lane_position(lane)
    }

    /// Returns the [`LaneMetadata`] of every lane of the stream, including lanes
    /// that no publisher holds.
    pub fn lanes_metadata(&self) -> LanesMetadata {
        LanesMetadata(self.backend.lanes_metadata())
    }

    fn new(backend: backend::Subscriber) -> Self {
        Self {
            backend,
            mode: PhantomData,
        }
    }
}

/// A message received from a stream with [`Subscriber::try_recv`].
pub struct StreamMessage<'a, Mode> {
    backend: backend::StreamMessage<'a>,
    mode: PhantomData<Mode>,
}

impl<Mode> std::fmt::Debug for StreamMessage<'_, Mode> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("StreamMessage")
            .field("mode", &std::any::type_name::<Mode>())
            .field("backend", &self.backend)
            .finish()
    }
}

impl<'a, Mode> StreamMessage<'a, Mode> {
    /// The raw bytes of the queue cell the message was published in, without
    /// decoding or copying them.
    ///
    /// The bytes are borrowed from the stream's shared memory, which the message
    /// keeps from being overwritten until it is dropped. The slice is as long as
    /// the stream's queue cell, which can exceed the encoded event: the encoding
    /// is at the start and the bytes after it are unspecified.
    pub fn payload(&self) -> &[u8] {
        self.backend.payload()
    }

    /// [`LaneMetadata`] of the lane this message was published on.
    pub fn lane_metadata(&self) -> LaneMetadata<'_> {
        LaneMetadata(self.backend.lane_metadata())
    }

    /// Gives the message back without receiving it.
    ///
    /// The subscriber's position on the message's lane stays on it, so the
    /// stream keeps it and it is returned again by a later receive, also to a
    /// subscriber that takes this one's slot over. The next receive looks at
    /// the other lanes first, so they can be received while this message is
    /// left in place.
    pub fn defer(self) {
        self.backend.defer();
    }

    fn new(backend: backend::StreamMessage<'a>) -> Self {
        Self {
            backend,
            mode: PhantomData,
        }
    }
}

/// Consecutive messages of one lane received with [`Subscriber::try_recv_batch`].
pub struct StreamBatch<'a, Mode> {
    backend: backend::StreamBatch<'a>,
    mode: PhantomData<Mode>,
}

impl<Mode> std::fmt::Debug for StreamBatch<'_, Mode> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("StreamBatch")
            .field("mode", &std::any::type_name::<Mode>())
            .field("backend", &self.backend)
            .finish()
    }
}

impl<'a, Mode> StreamBatch<'a, Mode> {
    /// The number of messages in the batch, which is at least one.
    #[expect(clippy::len_without_is_empty, reason = "a batch is never empty")]
    pub fn len(&self) -> usize {
        self.backend.len()
    }

    /// The raw bytes of the queue cell of the message at `index`, or `None` if
    /// `index >= len`. See [`StreamMessage::payload`].
    pub fn payload(&self, index: usize) -> Option<&[u8]> {
        self.backend.payload(index)
    }

    /// [`LaneMetadata`] of the lane every message of the batch was published on.
    pub fn lane_metadata(&self) -> LaneMetadata<'_> {
        LaneMetadata(self.backend.lane_metadata())
    }

    fn new(backend: backend::StreamBatch<'a>) -> Self {
        Self {
            backend,
            mode: PhantomData,
        }
    }
}

impl<T> StreamBatch<'_, Typed<T>>
where
    T: for<'de> Deserialize<'de, Dst = T>,
{
    /// Decodes the message at `index`, or returns `None` if `index >= len`.
    pub fn decode(&self, index: usize) -> Option<Result<T, ReadError>> {
        self.backend.payload(index).map(wincode::deserialize)
    }
}

impl<T> StreamMessage<'_, Typed<T>>
where
    T: for<'de> Deserialize<'de, Dst = T>,
{
    pub fn decode(&self) -> Result<T, ReadError> {
        wincode::deserialize(self.backend.payload())
    }
}

impl<'a> StreamMessage<'a, Dynamic> {
    /// Decodes the message into a [`DecodedMessage`], whose fields can be
    /// reflected over.
    pub fn decode<'de>(&'de self) -> Result<DecodedMessage<'a, 'de>, ReadError> {
        Ok(match Decoder::new(self.backend.schema()) {
            Decoder::Struct(schema_decoder) => DecodedMessage::Struct {
                fields: schema_decoder.fields(self.backend.payload()),
            },
            Decoder::Enum(enum_decoder) => {
                let variant_decoder = enum_decoder.decode_variant(self.backend.payload())?;
                DecodedMessage::Enum {
                    variant_name: variant_decoder.variant_name(),
                    fields: variant_decoder.fields(),
                }
            }
        })
    }
}

/// The [`LaneMetadata`] of every lane of a stream.
#[derive(Debug)]
pub struct LanesMetadata(backend::LanesMetadata);

impl LanesMetadata {
    /// Iterates over the [`LaneMetadata`] of each lane, in lane order.
    pub fn iter(&self) -> impl Iterator<Item = LaneMetadata<'_>> + '_ {
        self.0.iter().map(LaneMetadata)
    }
}

/// Metadata of a lane of a stream.
#[derive(Clone, Copy, Debug)]
pub struct LaneMetadata<'a>(backend::LaneMetadata<'a>);

impl LaneMetadata<'_> {
    /// The index of this lane in the stream.
    pub fn lane(&self) -> usize {
        self.0.lane()
    }

    /// The number of events that could not be published on this lane because
    /// subscribers did not consume them fast enough.
    pub fn rejected_items(&self) -> u64 {
        self.0.rejected_items()
    }
}

/// A discovered stream that can be connected to.
#[derive(Debug)]
pub struct AvailableStream(backend::AvailableStream);

impl AvailableStream {
    /// The name of the available stream.
    pub fn stream_name(&self) -> &StreamName {
        self.0.stream_name()
    }

    /// The name of the type that is sent on the stream.
    pub fn type_name(&self) -> &str {
        self.0.type_name()
    }

    /// Attempts to connect to the stream with dynamic decoding of the messages.
    ///
    /// This method should be used over [`try_connect_typed`](Self::try_connect_typed) when you don't know what
    /// concrete rust type is sent on the stream.
    pub fn try_connect_dynamic(self) -> Result<Subscriber<Dynamic>, TryConnectError> {
        self.0.try_connect().map(Subscriber::<Dynamic>::new)
    }

    /// Attempts to connect to the stream with static decoding of the messages into a concrete type `T`.
    ///
    /// If you don't know at compile time what type the stream contains you should instead use
    /// [`try_connect_dynamic`](Self::try_connect_dynamic).
    pub fn try_connect_typed<T: wincode_dynamic::SchemaDynamic>(
        self,
    ) -> Result<Subscriber<Typed<T>>, TryConnectTypedError> {
        self.check_schema::<T>()
            .map_err(TryConnectTypedError::SchemaMismatch)?;

        self.0
            .try_connect()
            .map(Subscriber::<Typed<T>>::new)
            .map_err(TryConnectTypedError::Connection)
    }

    /// Attempts to connect to the stream like
    /// [`try_connect_dynamic`](Self::try_connect_dynamic), but starting each lane
    /// at the oldest message that is safe to read instead of at the latest one.
    ///
    /// See [`try_connect_typed_retained`](Self::try_connect_typed_retained) for
    /// what is received, what is left out and the safety requirement.
    ///
    /// # Safety
    /// The same as [`try_connect_typed_retained`](Self::try_connect_typed_retained).
    pub unsafe fn try_connect_dynamic_retained(
        self,
        max_publish_batch: NonZeroUsize,
    ) -> Result<Subscriber<Dynamic>, TryConnectError> {
        // SAFETY: the caller upholds the requirements of this function.
        unsafe { self.0.try_connect_retained(max_publish_batch) }.map(Subscriber::<Dynamic>::new)
    }

    /// Attempts to connect to the stream like
    /// [`try_connect_typed`](Self::try_connect_typed), but starting each lane at
    /// the oldest message that is safe to read instead of at the latest one, so a
    /// subscriber that connects shortly after the publishers started does not
    /// miss their first messages.
    ///
    /// A lane keeps its most recent messages, as many as the stream's capacity.
    /// If fewer than that were published, the subscriber receives all of them.
    /// Otherwise it receives the retained messages except the
    /// `max_publish_batch` oldest ones, and everything older was already
    /// overwritten. The subscriber is as far behind the publishers as that, so
    /// until it has read the backlog a publisher has room for only
    /// `max_publish_batch` more messages on the lane: publishing beyond that fails
    /// with [`PublishError::FailedToSend`](crate::publisher::PublishError::FailedToSend)
    /// and is counted in [`LaneMetadata::rejected_items`], like for any slow
    /// subscriber. Read the backlog promptly.
    ///
    /// The oldest messages cannot be included because a publisher may be
    /// writing into them while the subscriber connects, and the subscriber has no
    /// way to see that. A publisher in the middle of
    /// [`Publisher::publish_batch`](crate::publisher::Publisher::publish_batch)
    /// can overwrite as many of the oldest messages as the batch holds. Only the
    /// publishers' batch size bounds that, so the caller has to provide it.
    ///
    /// # Safety
    /// No publisher of the stream may publish more than `max_publish_batch`
    /// events at once. [`Publisher::publish`](crate::publisher::Publisher::publish)
    /// publishes one, and [`Publisher::publish_batch`](crate::publisher::Publisher::publish_batch)
    /// as many as its slice has. Passing [`NonZeroUsize::MAX`] holds for any
    /// publisher and connects at the latest message, like
    /// [`try_connect_typed`](Self::try_connect_typed).
    pub unsafe fn try_connect_typed_retained<T: wincode_dynamic::SchemaDynamic>(
        self,
        max_publish_batch: NonZeroUsize,
    ) -> Result<Subscriber<Typed<T>>, TryConnectTypedError> {
        self.check_schema::<T>()
            .map_err(TryConnectTypedError::SchemaMismatch)?;

        // SAFETY: the caller upholds the requirements of this function.
        unsafe { self.0.try_connect_retained(max_publish_batch) }
            .map(Subscriber::<Typed<T>>::new)
            .map_err(TryConnectTypedError::Connection)
    }

    /// Takes over the subscriber slot `slot_index` of a subscriber that no longer
    /// exists, with dynamic decoding of the messages.
    ///
    /// This is [`try_connect_dynamic`](Self::try_connect_dynamic) for a slot that
    /// was never released because its subscriber died (for example by `SIGKILL`),
    /// which would otherwise keep limiting publishers and eventually reject
    /// every event. The returned subscriber resumes at the dead subscriber's
    /// position on each lane, so it receives every message that the stream
    /// still holds from there. A message the dead subscriber was reading when it
    /// died is received again. If the dead subscriber had not finished
    /// connecting, the new one starts at each lane's latest message instead.
    ///
    /// # Safety
    /// - The subscriber that held `slot_index` must no longer exist: its process
    ///   has exited, it is not merely stuck. The caller has to prove this, for
    ///   example by owning a file lock that only the live subscriber process
    ///   holds.
    /// - No other live subscriber may use the slot.
    /// - Recovery must not run concurrently with connecting, dropping or
    ///   recovering any other subscriber of the same stream.
    pub unsafe fn try_recover_dynamic(
        self,
        slot_index: usize,
    ) -> Result<Subscriber<Dynamic>, TryRecoverError> {
        // SAFETY: the caller upholds the requirements of this function.
        unsafe { self.0.try_recover(slot_index) }.map(Subscriber::<Dynamic>::new)
    }

    /// Takes over the subscriber slot `slot_index` of a subscriber that no longer
    /// exists, with static decoding of the messages into a concrete type `T`.
    ///
    /// See [`try_recover_dynamic`](Self::try_recover_dynamic) for what recovery
    /// does and for the safety requirements.
    ///
    /// # Safety
    /// The same as [`try_recover_dynamic`](Self::try_recover_dynamic).
    pub unsafe fn try_recover_typed<T: wincode_dynamic::SchemaDynamic>(
        self,
        slot_index: usize,
    ) -> Result<Subscriber<Typed<T>>, TryRecoverTypedError> {
        self.check_schema::<T>()
            .map_err(TryRecoverTypedError::SchemaMismatch)?;

        // SAFETY: the caller upholds the requirements of this function.
        unsafe { self.0.try_recover(slot_index) }
            .map(Subscriber::<Typed<T>>::new)
            .map_err(TryRecoverTypedError::Recovery)
    }

    fn check_schema<T: wincode_dynamic::SchemaDynamic>(&self) -> Result<(), Box<SchemaMismatch>> {
        let expected_schema = T::schema();
        let actual_schema = self.0.stream_schema();

        if expected_schema != *actual_schema {
            return Err(Box::new(SchemaMismatch {
                expected: expected_schema,
                actual: actual_schema.clone(),
            }));
        }

        Ok(())
    }
}

/// Errors that can arise when trying to receive an event on a specific event stream
/// through a subscriber.
#[derive(thiserror::Error, Debug, PartialEq, Eq)]
pub enum TryRecvError {
    #[error("the stream has no new message")]
    Empty,
}

/// An error if no new message is observed on a stream within a timeout duration.
#[derive(thiserror::Error, Debug, PartialEq, Eq)]
#[error("the stream had no new message within the timeout")]
pub struct RecvTimeoutError;

#[derive(Debug, thiserror::Error)]
pub enum TryConnectTypedError {
    #[error("stream schema does not match the requested type")]
    SchemaMismatch(Box<SchemaMismatch>),

    #[error(transparent)]
    Connection(#[from] TryConnectError),
}

/// Errors that can arise when taking over a subscriber slot with
/// [`AvailableStream::try_recover_dynamic`].
#[derive(thiserror::Error, Debug, PartialEq, Eq)]
pub enum TryRecoverError {
    #[error("the stream has no subscriber slot with the given index")]
    InvalidSlotIndex,
}

/// Errors that can arise when taking over a subscriber slot with
/// [`AvailableStream::try_recover_typed`].
#[derive(Debug, thiserror::Error)]
pub enum TryRecoverTypedError {
    #[error("stream schema does not match the requested type")]
    SchemaMismatch(Box<SchemaMismatch>),

    #[error(transparent)]
    Recovery(#[from] TryRecoverError),
}

#[derive(Debug)]
pub struct SchemaMismatch {
    pub expected: RootSchema,
    pub actual: RootSchema,
}

#[derive(Debug, thiserror::Error)]
pub enum TryConnectError {
    #[error("the stream has no available subscriber slots")]
    SubscriberSlotsExhausted,
}

/// A decoded dynamically typed message. Messages can either be an enum or a struct.
#[derive(Debug)]
pub enum DecodedMessage<'a, 'de> {
    Struct {
        fields: Fields<'a, 'de, &'de [u8]>,
    },
    Enum {
        fields: Fields<'a, 'de, &'de [u8]>,
        variant_name: &'a str,
    },
}
