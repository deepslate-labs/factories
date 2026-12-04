//! Actors reached through a transport.
//!
//! A remote actor is an [`ActorEndpoint`] that is never spawned in this
//! process. Its handle is an ordinary
//! [`TypedActorHandle`], and every message sent through it is passed to a
//! [`Remote`]: the transport's link to that one actor.
//!
//! A transport implements [`Remote`] to move frames and [`RemoteMessage`] for
//! each message type it can turn into a frame. It decides what a frame is and
//! what a message must implement to become one.
#![no_std]

pub mod endpoint;

pub use endpoint::{RemoteBinder, RemoteBindings};

#[doc(hidden)]
pub use factories_actor;

use core::future::Future;
use core::marker::PhantomData;
use factories_actor::actor::ActorEndpoint;
use factories_actor::actor::channel::{
    ActorChannel, ActorChannelSendError, ActorChannelSendResult, ActorChannelSendable,
};
use factories_actor::actor::dispatch::{
    DispatchContextPtr, DispatchedActorMessage, DispatchedActorMessageContext,
};
use factories_actor::actor::extension::ExtensionSet;
use factories_actor::actor::handle::TypedActorHandle;
use factories_actor::actor::state::{DeadOnDropGuard, LifecycleState, SharedActorState};
use factories_actor::actor::work::DispatchWork;
use factories_actor::message::Message;
use factories_actor::message::channel::AnswerSender;
use factories_actor::runtime::loop_support;

/// A transport's link to one remote actor.
///
/// A link is shared by every clone of the actor's handle, so all methods take
/// `&self`.
pub trait Remote: 'static {
    /// The error a remote actor fails with, such as a lost connection.
    type Error;

    /// What every message becomes before it is sent.
    type Frame;

    /// Sends `frame`, waiting for room if necessary.
    fn send(&self, frame: Self::Frame) -> impl Future<Output = ActorChannelSendResult> + Send;

    /// Sends `frame` if that needs no waiting.
    fn try_send(&self, frame: Self::Frame) -> ActorChannelSendResult;

    /// Sends `frame`, blocking the thread if necessary.
    fn blocking_send(&self, frame: Self::Frame) -> ActorChannelSendResult;
}

/// A [`Remote`] that can carry messages of type `M`.
pub trait RemoteMessage<M: Message>: Remote {
    /// Converts `message` into a frame.
    ///
    /// For an ask, `answer` must be completed once the remote actor replies,
    /// or dropped if it never does.
    fn encode(&self, message: M, answer: Option<AnswerSender<M>>) -> Self::Frame;
}

/// A visitor of the message types of a remote endpoint.
///
/// The receiving side of a transport implements this for every message type
/// it can receive, with its own bounds on `M`. An endpoint declared with
/// [`declare_remote_endpoint!`] calls [`visit`](Self::visit) once per message
/// from its `visit_messages` function, which lets the transport build its
/// lookup from incoming messages to typed deliveries.
pub trait RemoteMessageVisitor<M: Message> {
    /// Visits the message type `M`.
    fn visit(&mut self);
}

/// The [`ActorEndpoint::Work`] of a remote endpoint over the link `I`: one
/// frame per message.
pub struct FrameWork<I>(PhantomData<fn(I)>);

impl<I: Remote> DispatchWork for FrameWork<I> {
    type Erased<'a> = I::Frame;
}

/// The dispatcher of a remote endpoint over the link `I` for messages of type
/// `M`.
///
/// It encodes the message with [`RemoteMessage::encode`].
///
/// # Safety
/// The function must only be used as the dispatcher for `M` of an endpoint
/// whose [`DispatchContext`](ActorEndpoint::DispatchContext) is `I` and whose
/// [`Work`](ActorEndpoint::Work) is [`FrameWork<I>`].
pub unsafe fn dispatch<I: RemoteMessage<M>, M: Message>(
    dispatch_context: DispatchContextPtr<'_>,
    message_context: DispatchedActorMessageContext,
    out: *mut (),
) {
    // SAFETY: The endpoint's dispatch context is `I`.
    let link = unsafe { dispatch_context.cast_as::<I>() };

    let (envelope, _span) = message_context.into_parts();

    // SAFETY: The dispatcher is bound for `M`, so the envelope carries an `M`.
    let (message, answer) = unsafe { envelope.unwrap_unchecked::<M>() };

    // SAFETY: `out` is sized as the endpoint's work, which is `I::Frame`.
    unsafe { out.cast::<I::Frame>().write(link.encode(message, answer)) };
}

/// The channel of a remote endpoint `A`.
///
/// Sending encodes the message into a frame and passes it to the endpoint's
/// link. Once the remote actor is dead, every send fails with
/// [`ActorDead`](ActorChannelSendError::ActorDead) without reaching the link.
pub struct RemoteActorChannel<A: ActorEndpoint> {
    link: A::DispatchContext,
    shared: SharedActorState<A>,

    // Present on an endpoint without a `RemoteOwner`.
    _unowned: Option<EndOnDrop<A>>,
}

impl<A, I> ActorChannel for RemoteActorChannel<A>
where
    A: ActorEndpoint<DispatchContext = I, Work = FrameWork<I>>,
    I: Remote,
{
    fn prepare_send(&self, message: DispatchedActorMessage) -> impl ActorChannelSendable<'_> {
        let frame = (self.shared.lifecycle() != LifecycleState::Dead).then(|| {
            // SAFETY: This channel is `A`'s, so the message was bound for `A`.
            //         Encoding touches no actor state and may run on any thread.
            unsafe { message.dispatch_onto_loop::<A>(&self.link) }
        });

        RemoteSend {
            link: &self.link,
            frame,
        }
    }
}

/// A prepared send to a remote actor. The frame is `None` if the actor is
/// dead.
struct RemoteSend<'a, I: Remote> {
    link: &'a I,
    frame: Option<I::Frame>,
}

impl<'a, I: Remote> ActorChannelSendable<'a> for RemoteSend<'a, I> {
    fn send(self) -> impl Future<Output = ActorChannelSendResult> + Send {
        let send = self.frame.map(|frame| self.link.send(frame));

        async move {
            match send {
                Some(send) => send.await,
                None => Err(ActorChannelSendError::ActorDead),
            }
        }
    }

    fn blocking_send(self) -> ActorChannelSendResult {
        let frame = self.frame.ok_or(ActorChannelSendError::ActorDead)?;
        self.link.blocking_send(frame)
    }

    fn try_send(self) -> ActorChannelSendResult {
        let frame = self.frame.ok_or(ActorChannelSendError::ActorDead)?;
        self.link.try_send(frame)
    }
}

/// Records a clean finish when dropped, then marks the actor dead.
struct EndOnDrop<A: ActorEndpoint> {
    shared: SharedActorState<A>,
    _guard: DeadOnDropGuard<A>,
}

impl<A: ActorEndpoint> Drop for EndOnDrop<A> {
    fn drop(&mut self) {
        self.shared.transition_stopping();
        self.shared.mark_finished();
    }
}

/// A transport's control over the lifecycle of one remote actor.
///
/// The actor stays alive until the owner reports its end. Dropping the owner
/// without a report ends the actor as aborted.
pub struct RemoteOwner<A: ActorEndpoint> {
    shared: SharedActorState<A>,
    _guard: DeadOnDropGuard<A>,
}

impl<A: ActorEndpoint> RemoteOwner<A> {
    /// Reports that the remote actor finished and notifies its watchers.
    pub async fn finished(self) {
        self.shared.transition_stopping();
        loop_support::finish(&self.shared).await;
    }

    /// Reports that the remote actor failed with `error` and notifies its
    /// watchers.
    pub async fn failed(self, error: A::Error) {
        self.shared.record_failure(error);
        self.finished().await;
    }
}

/// Creates a handle to the remote actor behind `link`.
///
/// The actor finishes when its last handle is dropped. Use [`bind_owned`] for
/// a transport that learns when the remote actor ends.
pub fn bind<A, I>(link: I, binder: A::RuntimeBinder) -> TypedActorHandle<A>
where
    A: ActorEndpoint<Channel = RemoteActorChannel<A>, DispatchContext = I>,
{
    let shared = running();
    let unowned = EndOnDrop {
        shared: shared.clone(),
        _guard: shared.dead_on_drop(),
    };

    assemble(link, binder, shared, Some(unowned))
}

/// Creates a handle to the remote actor behind `link`, together with the
/// [`RemoteOwner`] that ends it.
pub fn bind_owned<A, I>(link: I, binder: A::RuntimeBinder) -> (TypedActorHandle<A>, RemoteOwner<A>)
where
    A: ActorEndpoint<Channel = RemoteActorChannel<A>, DispatchContext = I>,
{
    let shared = running();
    let owner = RemoteOwner {
        shared: shared.clone(),
        _guard: shared.dead_on_drop(),
    };

    (assemble(link, binder, shared, None), owner)
}

fn running<A: ActorEndpoint>() -> SharedActorState<A> {
    let shared = SharedActorState::new(ExtensionSet::new());
    shared.transition_running();
    shared
}

fn assemble<A, I>(
    link: I,
    binder: A::RuntimeBinder,
    shared: SharedActorState<A>,
    unowned: Option<EndOnDrop<A>>,
) -> TypedActorHandle<A>
where
    A: ActorEndpoint<Channel = RemoteActorChannel<A>, DispatchContext = I>,
{
    let channel = RemoteActorChannel {
        link,
        shared: shared.clone(),
        _unowned: unowned,
    };

    TypedActorHandle::assemble(channel, binder, shared)
}
