use crate::actor::defer::DeferQueue;
use crate::actor::event::EventDriver;
use crate::actor::handle::WeakActorHandle;
use crate::actor::state::SharedActorState;
use crate::actor::work::{FutureWorkConverter, SendFutureConverter};
use crate::actor::{Actor, ActorRunLoop, SerializedDispatch};
use crate::runtime::loop_support::{self, DeferredSet, StandardDispatchContext, StandardLoop};
use crate::spawn::SpawnableRunLoop;
use alloc::collections::VecDeque;
use core::fmt::{Debug, Formatter};
use core::pin::pin;
use futures::future::{Either, pending, select};

/// Run loop that runs message handlers strictly sequentially.
///
/// Each dispatch - lock acquisition and handler - is driven to completion
/// before the next is pulled. Deferred work
/// ([`ActorContext::defer`](crate::actor::ActorContext::defer)) runs alongside;
/// its continuations are dispatched like any other message. This makes the loop a [`SerializedDispatch`]
/// provider, enabling lock-eliding strategies such as
/// [`UnguardedLock`](crate::runtime::lock::UnguardedLock).
///
/// The loop drives work through any [`FutureWorkConverter`] and declares
/// [`SendFutureConverter`] as its own. Handler work is `Send`, since the loop's
/// task may migrate between executor threads. Dispatches still never overlap.
pub struct SequentialRunLoop<A: Actor + ?Sized> {
    dispatch_context: StandardDispatchContext<A>,
}

impl<A> StandardLoop<A> for SequentialRunLoop<A>
where
    A: Actor<RunLoop = Self, DispatchContext = StandardDispatchContext<A>> + ?Sized,
{
    fn build(
        lock_strategy: A::LockStrategy,
        shared: SharedActorState<A>,
        self_ref: WeakActorHandle<A>,
        defer: DeferQueue<A>,
    ) -> Self {
        Self {
            dispatch_context: StandardDispatchContext::new(lock_strategy, shared, self_ref, defer),
        }
    }

    /// Schedule by awaiting each handler to completion before pulling the next
    /// dispatch - serialized, so the actor state needs no real lock.
    async fn run<D, M>(self, mut mailbox: M, mut driver: D)
    where
        A: Sized + Send,
        D: EventDriver<A, M> + Send,
        M: Send + 'static,
        A::LockStrategy: Send + Sync,
        A::Error: Send + Sync,
        WeakActorHandle<A>: Send + Sync,
        A::Work: FutureWorkConverter,
    {
        let ctx = &self.dispatch_context;
        let mut mailbox_open = true;
        let mut deferred = DeferredSet::default();
        // Continuations that came back while a handler ran: next in line.
        let mut continuations = VecDeque::new();

        loop {
            // A handler failed or panicked: stop pulling (the stop hook still
            // runs, with the recorded reason).
            if ctx.shared().is_compromised() {
                break;
            }

            let handler = match continuations.pop_front() {
                Some(handler) => handler,
                None => {
                    // Drained: mailbox ended, and with no handler running
                    // nothing can defer more.
                    if !mailbox_open && ctx.deferred_idle(&deferred) {
                        break;
                    }

                    let continuation = pin!(ctx.next_deferred(&mut deferred));
                    let pull = mailbox_open;
                    let dispatch = pin!(async {
                        if pull {
                            ctx.next_dispatch(&mut driver, &mut mailbox).await
                        } else {
                            // Ended: don't ask the driver again.
                            pending().await
                        }
                    });
                    let next = select(continuation, dispatch);
                    match next.await {
                        Either::Left((Ok(Some(handler)), _))
                        | Either::Right((Ok(Some(handler)), _)) => handler,
                        // A deferred work finished without a continuation:
                        // check the drain again.
                        Either::Left((Ok(None), _)) => continue,
                        // The driver ended the mailbox.
                        Either::Right((Ok(None), _)) => {
                            mailbox_open = false;
                            continue;
                        }
                        Either::Left((Err(panic), _)) | Either::Right((Err(panic), _)) => {
                            ctx.shared().record_panic(panic);
                            break;
                        }
                    }
                }
            };

            // Deferred work keeps running alongside the handler.
            let mut handler = pin!(loop_support::drive_capturing_panics(handler));
            let panic = loop {
                match select(handler.as_mut(), pin!(ctx.next_deferred(&mut deferred))).await {
                    Either::Left((panic, _)) => break panic,
                    Either::Right((Ok(Some(continuation)), _)) => {
                        continuations.push_back(continuation);
                    }
                    Either::Right((Ok(None), _)) => {}
                    Either::Right((Err(panic), _)) => break Some(panic),
                }
            };

            if let Some(panic) = panic {
                ctx.shared().record_panic(panic);
                break;
            }
        }

        // Pending continuations and deferred work cut short by a failure or
        // panic go now.
        drop(continuations);
        drop(deferred);
        self.dispatch_context.run_stop_hook().await;
    }
}

impl<A: Actor<RunLoop = Self> + ?Sized> Debug for SequentialRunLoop<A>
where
    A::LockStrategy: Debug,
{
    fn fmt(&self, f: &mut Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("SequentialRunLoop")
            .field("dispatch_context", &self.dispatch_context)
            .finish()
    }
}

impl<A: Actor<RunLoop = Self> + ?Sized> ActorRunLoop<A> for SequentialRunLoop<A> {
    type DispatchContext = StandardDispatchContext<A>;
    type WorkConverter = SendFutureConverter;
}

// SAFETY: `run` drives each dispatch - the acquire future and then the resolved
//         handler future - to completion before pulling the next, so no two
//         dispatches of the actor instance are ever in flight at once. Aborting
//         the task drops the in-flight dispatch and no further dispatch follows.
unsafe impl<A: Actor<RunLoop = Self> + ?Sized> SerializedDispatch<A> for SequentialRunLoop<A> {}

impl<A> SpawnableRunLoop<A> for SequentialRunLoop<A>
where
    A: Actor<RunLoop = Self, DispatchContext = StandardDispatchContext<A>>
        + Into<A::LockStrategy>
        + Send,
    A::Work: FutureWorkConverter,
    A::LockStrategy: Send + Sync,
    A::Error: Send + Sync + 'static,
{
    type Config = ();

    fn run_with<I, MB>(
        _config: (),
        init: I,
        shared: SharedActorState<A>,
        mailbox: MB,
        self_ref: WeakActorHandle<A>,
    ) -> impl Future<Output = ()> + Send + 'static
    where
        I: crate::actor::ActorInit<A> + Send + 'static,
        I::Fut: Send,
        MB: Send + 'static,
        A::EventDriver: EventDriver<A, MB> + Send,
        WeakActorHandle<A>: Send + Sync,
    {
        loop_support::standard_run_with::<A, Self, I, MB>(init, shared, mailbox, self_ref)
    }
}
