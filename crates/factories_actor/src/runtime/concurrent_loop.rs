use crate::actor::defer::DeferQueue;
use crate::actor::event::EventDriver;
use crate::actor::handle::WeakActorHandle;
use crate::actor::state::SharedActorState;
use crate::actor::work::{FutureWorkConverter, SendFutureConverter};
use crate::actor::{Actor, ActorRunLoop};
use crate::runtime::loop_support::{self, DeferredSet, StandardDispatchContext, StandardLoop};
use crate::spawn::SpawnableRunLoop;
use core::fmt::{Debug, Formatter};
use core::pin::pin;
use futures::StreamExt;
use futures::future::{Either, pending, select};
use futures::stream::FuturesUnordered;

/// Run loop that runs message handlers concurrently in a work set.
///
/// Handlers whose locks are acquired run concurrently on the actor task while
/// the loop keeps pulling. Dispatch (lock acquisition) is serialized through the
/// driver so acquisition order matches the order the driver yields messages.
///
/// The loop drives work through any [`FutureWorkConverter`] and declares
/// [`SendFutureConverter`] as its own. Handler work is `Send`, since the loop's
/// task may migrate between executor threads.
pub struct ConcurrentRunLoop<A: Actor + ?Sized> {
    dispatch_context: StandardDispatchContext<A>,
}

impl<A> StandardLoop<A> for ConcurrentRunLoop<A>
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

    /// Schedule by pushing resolved handlers into a work set that runs
    /// concurrently while the next dispatch is pulled; drain on a clean stop,
    /// drop the set on failure.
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
        let mut work_set = FuturesUnordered::new();

        loop {
            // A handler failed or panicked: stop pulling and drop the in-flight
            // work - the actor state is compromised. The stop hook still runs.
            if ctx.shared().is_compromised() {
                break;
            }

            // Drained: mailbox ended, no handler left that could defer more,
            // no deferred work left that could continue.
            if !mailbox_open && work_set.is_empty() && ctx.deferred_idle(&deferred) {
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

            // An empty work set resolves `next()` with `None` immediately;
            // selecting on it would busy-spin. Only race it when it has work.
            let next = if work_set.is_empty() {
                next.await
            } else {
                match select(work_set.next(), next).await {
                    // A handler panicked: record it and shut down.
                    Either::Left((Some(Some(panic)), _)) => {
                        ctx.shared().record_panic(panic);
                        break;
                    }
                    // A handler finished: take another lap.
                    Either::Left(_) => continue,
                    Either::Right((next, _)) => next,
                }
            };

            match next {
                Either::Left((Ok(Some(handler)), _)) | Either::Right((Ok(Some(handler)), _)) => {
                    work_set.push(loop_support::drive_capturing_panics(handler));
                }
                // A deferred work finished without a continuation: check the
                // drain again.
                Either::Left((Ok(None), _)) => {}
                // The driver ended the mailbox.
                Either::Right((Ok(None), _)) => mailbox_open = false,
                Either::Left((Err(panic), _)) | Either::Right((Err(panic), _)) => {
                    ctx.shared().record_panic(panic);
                    break;
                }
            }
        }

        // Drop the work set before reclaiming the actor: its futures borrow the
        // dispatch context (and hold guards), so they must be gone before
        // `run_stop_hook` takes the lock by value.
        drop(work_set);
        // Deferred work cut short by a failure or panic goes now.
        drop(deferred);
        self.dispatch_context.run_stop_hook().await;
    }
}

impl<A: Actor<RunLoop = Self> + ?Sized> Debug for ConcurrentRunLoop<A>
where
    A::LockStrategy: Debug,
{
    fn fmt(&self, f: &mut Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("ConcurrentRunLoop")
            .field("dispatch_context", &self.dispatch_context)
            .finish()
    }
}

impl<A: Actor<RunLoop = Self> + ?Sized> ActorRunLoop<A> for ConcurrentRunLoop<A> {
    type DispatchContext = StandardDispatchContext<A>;
    type WorkConverter = SendFutureConverter;
}

impl<A> SpawnableRunLoop<A> for ConcurrentRunLoop<A>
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
