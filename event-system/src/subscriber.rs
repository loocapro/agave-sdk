pub use wincode::ReadError;
use {
    crate::{backend, stream_name::StreamName},
    std::{marker::PhantomData, num::NonZeroU32, path::PathBuf, time::Duration},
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

/// A subscriber mode: [`Dynamic`] or [`Typed<T>`].
pub trait SubscriberMode {
    #[doc(hidden)]
    fn check_schema(actual: &RootSchema) -> Result<(), Box<SchemaMismatch>>;
}

impl SubscriberMode for Dynamic {
    fn check_schema(_actual: &RootSchema) -> Result<(), Box<SchemaMismatch>> {
        Ok(())
    }
}

impl<T: wincode_dynamic::SchemaDynamic> SubscriberMode for Typed<T> {
    fn check_schema(actual: &RootSchema) -> Result<(), Box<SchemaMismatch>> {
        let expected = T::schema();
        if expected != *actual {
            return Err(Box::new(SchemaMismatch {
                expected,
                actual: actual.clone(),
            }));
        }
        Ok(())
    }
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

    /// The slot [`AvailableStream::try_recover`] takes over if this subscriber dies.
    pub fn slot_index(&self) -> usize {
        self.backend.slot_index()
    }

    /// Returns a message if there is any unseen message in the stream.
    pub fn try_recv(&mut self) -> Result<StreamMessage<'_, Mode>, TryRecvError> {
        self.backend.try_recv().map(StreamMessage::new)
    }

    /// Returns a message if there is any unseen message in the stream within the given timeout duration.
    pub fn recv_timeout(
        &mut self,
        timeout: Duration,
    ) -> Result<StreamMessage<'_, Mode>, RecvTimeoutError> {
        self.backend.recv_timeout(timeout).map(StreamMessage::new)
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
    /// [`LaneMetadata`] of the lane this message was published on.
    pub fn lane_metadata(&self) -> LaneMetadata<'_> {
        LaneMetadata(self.backend.lane_metadata())
    }

    fn new(backend: backend::StreamMessage<'a>) -> Self {
        Self {
            backend,
            mode: PhantomData,
        }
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

/// A tag a subscriber records in its slot when it connects through a stream
/// [`owned_by`](AvailableStream::owned_by) it, so that recovery of the slot can
/// tell the subscribers of this owner from any other.
///
/// Recovery by slot index alone takes the slot whoever holds it. A process that
/// recovers the slot of its own dead predecessor cannot tell that slot from
/// one another kind of subscriber connected to in the meantime, and would take
/// it from that subscriber. With an owner recorded beside the slot index,
/// recovery takes over only a slot held by a subscriber that connected with the
/// same owner, and is refused any other.
///
/// The tag names a kind of consumer, not an instance: a program may use one
/// fixed value for every consumer it runs. It does not prove the holder is dead;
/// the caller must know that no live consumer of the same tag holds the slot
/// before it recovers one.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct SubscriberOwner(NonZeroU32);

impl SubscriberOwner {
    /// An owner identified by `tag`.
    pub const fn new(tag: NonZeroU32) -> Self {
        Self(tag)
    }

    /// The tag this owner records in a subscriber slot.
    pub const fn get(self) -> NonZeroU32 {
        self.0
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
        Typed::<T>::check_schema(self.0.stream_schema())
            .map_err(TryConnectTypedError::SchemaMismatch)?;

        self.0
            .try_connect()
            .map(Subscriber::<Typed<T>>::new)
            .map_err(TryConnectTypedError::Connection)
    }

    /// Connects and recovers as `owner`.
    ///
    /// A subscriber connected through the returned stream records `owner` in
    /// its slot, in the same step that takes the slot, so the slot is never
    /// held without it. Recovery through the returned stream
    /// ([`try_recover`](Self::try_recover)) takes over a slot only if its
    /// subscriber connected with `owner`, and leaves any other slot to its
    /// subscriber, failing with [`TryRecoverError::OwnerMismatch`].
    ///
    /// A stream that is not owned connects subscribers that record no owner,
    /// and recovers a slot whoever holds it.
    pub fn owned_by(self, owner: SubscriberOwner) -> Self {
        Self(self.0.owned_by(owner))
    }

    /// Takes over the slot of a dead subscriber and resumes at its position.
    ///
    /// If the stream is [`owned_by`](Self::owned_by) an owner, the slot is taken
    /// only if the subscriber that holds it connected with that owner, by one
    /// atomic compare-and-swap of the slot. A slot that is free, or held by a
    /// subscriber that connected with another owner or with none, is left as it
    /// is and recovery fails with [`TryRecoverError::OwnerMismatch`].
    ///
    /// # Safety
    /// - `slot_index` was held by a subscriber of this stream that is dead. If
    ///   the stream is owned, this is required only of a subscriber that
    ///   connected with its owner: any other is refused.
    /// - No subscriber of the stream connects, drops or recovers concurrently.
    ///   If the stream is owned, subscribers may connect and drop
    ///   concurrently: only another recovery is excluded.
    pub unsafe fn try_recover<Mode: SubscriberMode>(
        self,
        slot_index: usize,
    ) -> Result<Subscriber<Mode>, TryRecoverError> {
        Mode::check_schema(self.0.stream_schema()).map_err(TryRecoverError::SchemaMismatch)?;

        // SAFETY: the caller upholds the requirements of this function.
        unsafe { self.0.try_recover(slot_index) }.map(Subscriber::new)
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

#[derive(Debug, thiserror::Error)]
pub enum TryRecoverError {
    #[error("stream schema does not match the requested type")]
    SchemaMismatch(Box<SchemaMismatch>),

    #[error("the stream has no subscriber slot with the given index")]
    InvalidSlotIndex,

    /// The stream is [`owned_by`](AvailableStream::owned_by) an owner, and the
    /// slot is free or held by a subscriber that connected with another owner
    /// or with none. The slot was left as it was.
    #[error("the subscriber slot is not held by a subscriber of this owner")]
    OwnerMismatch,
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
