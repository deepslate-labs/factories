//! Deferred work: work an actor schedules that runs *without* its lock.
//!
//! A handler that has to wait on something slow (I/O, another actor, a timer)
//! would otherwise hold the actor's lock for the whole wait. Instead it hands the
//! wait to [`ActorContext::defer`](crate::actor::ActorContext::defer) and
//! returns, releasing the lock. The run loop takes the work from the actor's
//! [`DeferQueue`] and drives it next to its dispatches; with
//! [`defer_continue`](crate::actor::ActorContext::defer_continue) the work's
//! result comes back as a message to the actor itself, which re-locks it like
//! any other message.
//!
//! Deferred work belongs to the actor:
//!
//! - A graceful stop ([`ActorContext::stop`](crate::actor::ActorContext::stop),
//!   or the mailbox ending) waits for it, and still dispatches its
//!   continuations - they do not go through the (by then closed) mailbox.
//! - A failure or panic drops it, like in-flight handler work.
//! - A panic in deferred work is the actor's panic.
//!
//! Every defer returns a [`DeferHandle`] to abort the work early. Dropping the
//! handle detaches the work - it keeps running.
//!
//! The work's shape is up to the run loop's
//! [`WorkConverter`](crate::actor::work::WorkConverter) (its
//! [`Deferred`](crate::actor::work::WorkConverter::Deferred) type) - for the
//! standard loops, a `Send + 'static` future.

use crate::actor::dispatch::{
    ActorMessageDispatcher, DispatchedActorMessage, DispatchedActorMessageContext, SendOrigin,
};
use crate::actor::rtti::ActorRtti;
use crate::actor::work::WorkConverter;
use crate::actor::{Actor, ActorRunLoop, MessageHandler};
use crate::message::Message;
use crate::message::envelope::MessageEnvelope;
use alloc::collections::VecDeque;
use core::fmt::{Debug, Formatter};
use core::task::{Context, Poll};
use factories_sync::Mutex;
use futures::future::{AbortHandle, AbortRegistration};
use futures::task::AtomicWaker;

/// The deferred work type of `A`'s run loop.
pub type DeferredWork<A> =
    <<<A as Actor>::RunLoop as ActorRunLoop<A>>::WorkConverter as WorkConverter>::Deferred;

/// The message a finished piece of deferred work sends back to its actor.
///
/// Only the framework builds these (through the `finish` fn handed to
/// [`IntoDeferredRunLoopWork::into_deferred`](crate::actor::work::IntoDeferredRunLoopWork::into_deferred)),
/// pairing the message with the actor's own static dispatcher for it.
pub struct Continuation {
    actor: &'static ActorRtti,
    dispatcher: ActorMessageDispatcher,
    envelope: MessageEnvelope,
}

impl Continuation {
    /// Pair `message` with `A`'s dispatcher for it.
    pub(crate) fn of<A, M>(message: M) -> Option<Self>
    where
        A: MessageHandler<M> + ?Sized,
        M: Message,
    {
        Some(Self {
            actor: A::RTTI,
            dispatcher: A::DISPATCHER.into_dispatcher(),
            envelope: MessageEnvelope::new(message, None),
        })
    }

    /// Turn the continuation into a dispatch onto `A`, stamped with the origin
    /// of the defer that produced it.
    ///
    /// # Panics
    /// If the continuation was built for a different actor type. The framework
    /// never does that.
    pub(crate) fn into_dispatched<A: Actor + ?Sized>(
        self,
        origin: SendOrigin,
    ) -> DispatchedActorMessage {
        assert!(
            core::ptr::eq(self.actor, A::RTTI),
            "continuation built for `{}` dispatched onto `{}`",
            self.actor.name(),
            A::RTTI.name(),
        );

        // SAFETY: `of` paired the envelope with `A`'s static dispatcher for its
        //         message type, and the assert above pins the target to that `A`.
        unsafe {
            DispatchedActorMessage::new(
                self.dispatcher,
                DispatchedActorMessageContext::with_origin(self.envelope, origin),
            )
        }
    }
}

// SAFETY: Same justification as `DispatchedActorMessage`. The converter that
//         produced the continuation is responsible for the message being allowed
//         to live on the actor task (the standard converter requires the work's
//         output - the message - to be `Send`).
unsafe impl Send for Continuation {}

impl Debug for Continuation {
    fn fmt(&self, f: &mut Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Continuation")
            .field("actor", &self.actor.name())
            .field("message", &self.envelope.rtti().name())
            .finish()
    }
}

/// Handle to a piece of deferred work.
///
/// [`abort`](Self::abort) cancels it: once `abort` returns, the work is never
/// polled again and its continuation is never dispatched - even when the work
/// already finished and the continuation is only waiting for its turn. (On a
/// concurrent loop, a continuation whose dispatch already began when `abort` was
/// called still runs.)
///
/// Dropping the handle does *not* abort the work.
#[derive(Debug, Clone)]
pub struct DeferHandle {
    abort: AbortHandle,
}

impl DeferHandle {
    /// Abort the work. Idempotent.
    pub fn abort(&self) {
        self.abort.abort();
    }

    /// Whether [`abort`](Self::abort) was called.
    pub fn is_aborted(&self) -> bool {
        self.abort.is_aborted()
    }

    /// A handle for work that never runs (deferred where nothing can drive it).
    pub(crate) fn aborted() -> Self {
        let (abort, _registration) = AbortHandle::new_pair();
        abort.abort();
        Self { abort }
    }
}

/// One piece of deferred work, as the run loop takes it from the
/// [`DeferQueue`].
///
/// The loop runs `work` (hooked up to the abort through `registration`); if it
/// yields a continuation, the loop pairs it with the `ticket` into a
/// [`ReadyContinuation`].
pub struct DeferredEntry<A: Actor + ?Sized> {
    /// The converter's deferred work.
    pub work: DeferredWork<A>,
    /// Hooks the work up to its [`DeferHandle`]'s abort.
    pub registration: AbortRegistration,
    /// What the continuation needs from the defer site.
    pub ticket: DeferTicket,
}

impl<A: Actor + ?Sized> Debug for DeferredEntry<A> {
    fn fmt(&self, f: &mut Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("DeferredEntry")
            .field("ticket", &self.ticket)
            .finish_non_exhaustive()
    }
}

/// What a continuation needs from the defer site: the origin to stamp it with,
/// and the abort state of its work.
#[derive(Debug)]
pub struct DeferTicket {
    origin: SendOrigin,
    abort: AbortHandle,
}

impl DeferTicket {
    /// Where the work was deferred: run it under
    /// [`SendOrigin::instrument_deferred`].
    pub fn origin(&self) -> &SendOrigin {
        &self.origin
    }

    /// Pair the ticket with the continuation its work produced.
    pub fn ready(self, continuation: Continuation) -> ReadyContinuation {
        ReadyContinuation {
            continuation,
            ticket: self,
        }
    }
}

/// A continuation whose work finished, waiting for the loop to dispatch it.
#[derive(Debug)]
pub struct ReadyContinuation {
    continuation: Continuation,
    ticket: DeferTicket,
}

impl ReadyContinuation {
    /// The message to dispatch onto `A` - or `None` if the work was aborted
    /// meanwhile. Call it right before dispatching: that is the point the
    /// abort guarantee of [`DeferHandle`] is checked at.
    ///
    /// # Panics
    /// If the continuation was built for a different actor type.
    pub fn into_dispatched<A: Actor + ?Sized>(self) -> Option<DispatchedActorMessage> {
        if self.ticket.abort.is_aborted() {
            return None;
        }
        Some(self.continuation.into_dispatched::<A>(self.ticket.origin))
    }
}

/// The inbox of deferred work: handlers defer into it, the run loop takes the
/// work out with [`poll_next`](Self::poll_next) and drives it.
///
/// A run loop that supports deferring owns one and hands it out through
/// [`ActorRunLoopDispatchContext::defer_queue`](crate::actor::ActorRunLoopDispatchContext::defer_queue).
///
/// Only handlers and hooks can defer (deferred work itself has no context), so
/// once the loop has no handler running, an empty queue stays empty.
///
/// Deferring goes through shared borrows from futures that must be `Send`
/// (handlers), hence the mutex. It is never contended in practice: everything
/// touching it runs on the actor task.
pub struct DeferQueue<A: Actor + ?Sized> {
    incoming: Mutex<VecDeque<DeferredEntry<A>>>,
    waker: AtomicWaker,
}

impl<A: Actor + ?Sized> DeferQueue<A> {
    /// An empty queue.
    pub fn new() -> Self {
        Self {
            incoming: Mutex::new(VecDeque::new()),
            waker: AtomicWaker::new(),
        }
    }

    /// Queue `work`, waking the loop.
    pub(crate) fn push(&self, work: DeferredWork<A>, origin: SendOrigin) -> DeferHandle {
        let (abort, registration) = AbortHandle::new_pair();
        let handle = DeferHandle {
            abort: abort.clone(),
        };

        self.incoming.with_lock(|incoming| {
            incoming.push_back(DeferredEntry {
                work,
                registration,
                ticket: DeferTicket { origin, abort },
            });
        });
        self.waker.wake();

        handle
    }

    /// Poll for the next deferred entry, registering `cx` to be woken by the
    /// next defer when there is none.
    pub fn poll_next(&self, cx: &mut Context<'_>) -> Poll<DeferredEntry<A>> {
        // Register before looking: a push racing in after the look then wakes
        // us instead of getting lost.
        self.waker.register(cx.waker());
        match self.incoming.with_lock(|incoming| incoming.pop_front()) {
            Some(entry) => Poll::Ready(entry),
            None => Poll::Pending,
        }
    }

    /// Whether no deferred work is waiting to be taken.
    pub fn is_empty(&self) -> bool {
        self.incoming.with_lock(|incoming| incoming.is_empty())
    }
}

impl<A: Actor + ?Sized> Default for DeferQueue<A> {
    fn default() -> Self {
        Self::new()
    }
}

impl<A: Actor + ?Sized> Debug for DeferQueue<A> {
    fn fmt(&self, f: &mut Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("DeferQueue")
            .field(
                "queued",
                &self.incoming.with_lock(|incoming| incoming.len()),
            )
            .finish_non_exhaustive()
    }
}
