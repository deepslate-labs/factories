//! Shared building blocks for the standard run loops.
//!
//! A run loop is mostly the same boilerplate: an identical dispatch context, an
//! identical "ask the driver for the next handler future" turn, and identical
//! spawn scaffolding. The only thing a loop really owns is *how it schedules*
//! the handler futures - serialized, concurrent, bounded, prioritised. These
//! bricks factor out the rest, so the built-in loops (and any user loop) shrink
//! to their scheduling structure.

use crate::actor::defer::{DeferQueue, DeferredEntry, ReadyContinuation};
use crate::actor::event::{EventContext, EventDriver};
use crate::actor::handle::WeakActorHandle;
use crate::actor::lifecycle::{CapturedPanic, StopReason, TerminationReason};
use crate::actor::state::{DeadOnDropGuard, SharedActorState};
use crate::actor::supervision::ActorId;
use crate::actor::work::{FutureWorkConverter, into_work};
use crate::actor::{
    Actor, ActorContext, ActorEndpoint, ActorInit, ActorRunLoop, ActorRunLoopDispatchContext,
    LockStrategy,
};
use alloc::boxed::Box;
use core::fmt::{Debug, Formatter};
use core::future::{Future, poll_fn};
use core::pin::Pin;
use core::task::{Context, Poll};
use futures::StreamExt;
use futures::future::Abortable;
use futures::stream::FuturesUnordered;

/// The unit of work the standard run loops drive: a `Send` future.
/// [`next_dispatch`](StandardDispatchContext::next_dispatch) gets the converter's
/// `Erased` straight from the dispatcher (written into a caller-owned slot) and
/// views it as this concrete future, so the loops never touch the GAT directly.
pub type StandardWork<'a> = Pin<Box<dyn Future<Output = ()> + Send + 'a>>;

/// Drive a future, capturing a panic instead of letting it unwind the loop.
/// `Err` carries the captured panic, `Ok` the future's output.
#[cfg(feature = "std")]
pub async fn capture_unwind<F: Future>(fut: F) -> Result<F::Output, CapturedPanic> {
    use futures::FutureExt;

    core::panic::AssertUnwindSafe(fut)
        .catch_unwind()
        .await
        .map_err(CapturedPanic::from_unwind_payload)
}

/// Without `std` there is no `catch_unwind`: drive the future as-is. A panic
/// unwinds the actor task and lands on the `Aborted` drop-guard path.
#[cfg(not(feature = "std"))]
pub async fn capture_unwind<F: Future>(fut: F) -> Result<F::Output, CapturedPanic> {
    Ok(fut.await)
}

/// Drive one unit of handler or hook work under [`capture_unwind`]. Returns
/// the captured panic, `None` on normal completion.
pub async fn drive_capturing_panics<F>(work: F) -> Option<CapturedPanic>
where
    F: Future<Output = ()>,
{
    capture_unwind(work).await.err()
}

/// Deferred work a [`DeferredSet`] is running: its continuation, if any.
type RunningDeferred =
    Pin<Box<dyn Future<Output = Result<Option<ReadyContinuation>, CapturedPanic>> + Send>>;

/// Run one piece of deferred work to its outcome: its continuation (`None` if
/// it has none or was aborted), or the panic it raised.
fn run_deferred<A>(entry: DeferredEntry<A>, actor_id: ActorId) -> RunningDeferred
where
    A: Actor + ?Sized,
    A::Work: FutureWorkConverter,
{
    let DeferredEntry {
        work,
        registration,
        ticket,
    } = entry;
    let work = <A::Work as FutureWorkConverter>::deferred_into_future(work);
    let work = ticket
        .origin()
        .instrument_deferred(A::RTTI.name(), actor_id, work);

    Box::pin(async move {
        // An aborted work has no continuation.
        let continuation = capture_unwind(Abortable::new(work, registration))
            .await?
            .unwrap_or(None);
        Ok(continuation.map(|continuation| ticket.ready(continuation)))
    })
}

/// The deferred work a standard loop is running, driven by
/// [`next_deferred`](StandardDispatchContext::next_deferred).
#[derive(Default)]
pub struct DeferredSet {
    running: FuturesUnordered<RunningDeferred>,
}

impl Debug for DeferredSet {
    fn fmt(&self, f: &mut Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("DeferredSet")
            .field("running", &self.running.len())
            .finish()
    }
}

/// The dispatch context shared by the standard run loops: the actor's lock
/// strategy plus its shared state.
///
/// A run loop owns one of these and exposes it as its
/// [`ActorRunLoop::DispatchContext`]. Dispatching a message goes through
/// [`next_dispatch`](Self::next_dispatch).
pub struct StandardDispatchContext<A: Actor + ?Sized> {
    lock_strategy: A::LockStrategy,
    shared: SharedActorState<A>,
    self_ref: WeakActorHandle<A>,
    defer: DeferQueue<A>,
}

impl<A: Actor + ?Sized> StandardDispatchContext<A> {
    /// Build the context from the actor's lock strategy, shared state, weak
    /// self-reference (the actor's own handle, used for [`ActorContext::actor_ref`])
    /// and defer queue (possibly already holding work deferred from `on_start`).
    pub fn new(
        lock_strategy: A::LockStrategy,
        shared: SharedActorState<A>,
        self_ref: WeakActorHandle<A>,
        defer: DeferQueue<A>,
    ) -> Self {
        Self {
            lock_strategy,
            shared,
            self_ref,
            defer,
        }
    }

    /// The next continuation from deferred work: takes newly deferred work into
    /// `deferred` and drives it, producing the [`StandardWork`] that dispatches
    /// a finished work's continuation.
    ///
    /// `Ok(None)` means a piece of work finished without one (it had none, or
    /// was aborted) - a loop waiting for the deferred work to go
    /// [idle](Self::deferred_idle) checks again there. Pending while nothing
    /// is running. `Err` is a panic of the deferred work.
    ///
    /// Deferred work only makes progress while this is polled.
    pub async fn next_deferred<'ctx>(
        &'ctx self,
        deferred: &mut DeferredSet,
    ) -> Result<Option<StandardWork<'ctx>>, CapturedPanic>
    where
        A: ActorEndpoint<DispatchContext = Self>,
        A::Work: FutureWorkConverter,
    {
        let outcome = poll_fn(|cx| {
            while let Poll::Ready(entry) = self.defer.poll_next(cx) {
                deferred
                    .running
                    .push(run_deferred::<A>(entry, self.shared.id()));
            }
            match deferred.running.poll_next_unpin(cx) {
                Poll::Ready(Some(outcome)) => Poll::Ready(outcome),
                // Nothing running: wait for a defer, registered above.
                Poll::Ready(None) | Poll::Pending => Poll::Pending,
            }
        })
        .await?;

        Ok(outcome.and_then(|ready| self.dispatch_continuation(ready)))
    }

    /// Whether no deferred work is running in `deferred` or waiting to be
    /// taken. Only handlers can defer, so with none running this stays true.
    pub fn deferred_idle(&self, deferred: &DeferredSet) -> bool {
        deferred.running.is_empty() && self.defer.is_empty()
    }

    /// One dispatch turn: ask the `driver` for the next message - it owns the
    /// mailbox-polling decision - and produce the [`StandardWork`] that acquires
    /// the lock and runs the handler, ready to drive. `Ok(None)` means the
    /// driver ended the mailbox; the loop does not ask again after that.
    pub async fn next_dispatch<'ctx, 'turn, D, M>(
        &'ctx self,
        driver: &'turn mut D,
        mailbox: &'turn mut M,
    ) -> Result<Option<StandardWork<'ctx>>, CapturedPanic>
    where
        // The work borrows the context (`'ctx`); the driver/mailbox borrow
        // (`'turn`) is released when this future completes - so a concurrent loop
        // can hold the work in a set without pinning the driver.
        'ctx: 'turn,
        D: EventDriver<A, M> + Send,
        A: ActorEndpoint<DispatchContext = Self>,
        A::Work: FutureWorkConverter,
    {
        capture_unwind(async move {
            let cx = EventContext::new(&self.lock_strategy, &self.shared);

            // `Send`-readable by the `EventDriver::next` bound - no reclaim.
            let message = driver.next(cx, mailbox).await?;

            // SAFETY: the message was produced by our own driver while we are in
            //         the actor loop, so it can be dispatched onto our loop, and
            //         `self` is exactly this loop's `DispatchContext`.
            let erased = unsafe { message.dispatch_onto_loop::<A>(self) };

            // Unpacked to the converter's `Erased`; the standard loops drive it
            // as a `Send` future. The opaque cell is gone by here.
            Some(<A::Work as FutureWorkConverter>::into_future(erased))
        })
        .await
    }

    /// The dispatch of a continuation, or `None` if its work was aborted
    /// meanwhile.
    fn dispatch_continuation(&self, ready: ReadyContinuation) -> Option<StandardWork<'_>>
    where
        A: ActorEndpoint<DispatchContext = Self>,
        A::Work: FutureWorkConverter,
    {
        let message = ready.into_dispatched::<A>()?;
        // SAFETY: `into_dispatched` checked the continuation was built for `A`,
        //         and it is dispatched from inside the loop, onto this - `A`'s -
        //         dispatch context.
        let erased = unsafe { message.dispatch_onto_loop::<A>(self) };
        Some(<A::Work as FutureWorkConverter>::into_future(erased))
    }

    /// The actor's shared state (lifecycle, failure).
    pub fn shared(&self) -> &SharedActorState<A> {
        &self.shared
    }

    /// Run the actor's stop hook and consume the context.
    ///
    /// Called once the loop has quiesced (no more dispatches in flight), so the
    /// context is the actor's sole owner and can reclaim it by value from the
    /// lock, then hand it to the free [`run_stop_hook`].
    pub async fn run_stop_hook(self)
    where
        A: Sized + Send,
        A::Work: FutureWorkConverter,
    {
        // Work still queued here was never taken by the loop (a failure or
        // panic cut it short): it is dropped with the queue.
        let StandardDispatchContext {
            lock_strategy,
            shared,
            self_ref,
            defer: _,
        } = self;

        // Sole owner now: reclaim the actor by value for the by-value stop hook.
        run_stop_hook(lock_strategy.into_inner(), &shared, &self_ref).await;
    }
}

/// Stop an actor the loop has reclaimed by value: run its stop hook, then
/// [`finish`] the actor.
///
/// The terminal path of every loop, for loops that own their actor directly
/// rather than through a [`StandardDispatchContext`] (which does this in
/// [`run_stop_hook`](StandardDispatchContext::run_stop_hook)). Call it once
/// the loop has quiesced - no dispatch in flight - while still holding the
/// [`dead_on_drop`](SharedActorState::dead_on_drop) guard; drop the guard
/// afterwards to announce `Dead`.
///
/// The stop reason handed to the hook is derived from the recorded outcome (a
/// failure or captured panic), defaulting to a clean finish. A panic in the
/// hook is captured and recorded if no earlier outcome took the cell.
pub async fn run_stop_hook<A>(actor: A, shared: &SharedActorState<A>, self_ref: &WeakActorHandle<A>)
where
    A: Actor + Send,
    A::Work: FutureWorkConverter,
{
    // Observable transition; a no-op if the actor never reached `Running`.
    shared.transition_stopping();

    let reason = match shared.termination_reason() {
        Some(TerminationReason::Failed(error)) => StopReason::Failed(error),
        Some(TerminationReason::Panicked(panic)) => StopReason::Panicked(panic),
        _ => StopReason::Finished,
    };
    let id = shared.id();

    // Erase the hook's work through the loop's converter, and drive it.
    let cx = ActorContext::new(shared, self_ref, None);
    let stop = into_work::<A::Work, _>(actor.on_stop(reason, cx));
    let stop_fut = <A::Work as FutureWorkConverter>::into_future(stop);
    if let Err(panic) = capture_unwind(crate::obs::run_on_stop(A::RTTI.name(), id, stop_fut)).await
    {
        crate::obs::stop_hook_panicked(A::RTTI.name(), id, &panic);
        // First outcome wins: on the clean path this records the hook's
        // panic; after a failure or handler panic the primary reason is
        // kept (the event above still surfaces the hook's panic).
        shared.record_panic(panic);
    }

    finish(shared).await;
}

/// Finalize a stopped actor: record its outcome, report it and notify its
/// watchers.
///
/// The part of the terminal path after the stop hook, for loops that drive
/// [`Actor::on_stop`] themselves (e.g. through their own work converter);
/// [`run_stop_hook`] calls it for everyone else. Call it after the hook ran
/// (or panicked, with the panic recorded) and before dropping the
/// [`dead_on_drop`](SharedActorState::dead_on_drop) guard.
///
/// A clean stop records [`Finished`](TerminationReason::Finished) (a no-op if
/// a failure or panic already took the cell). Termination signals are pushed
/// to watchers awaiting mailbox room, so none are dropped; the guard's
/// non-awaiting fallback only covers aborts.
pub async fn finish<A: ActorEndpoint + ?Sized>(shared: &SharedActorState<A>) {
    shared.mark_finished();

    let (outcome, failed) = match shared.termination_reason() {
        Some(TerminationReason::Failed(_)) => ("failed", true),
        Some(TerminationReason::Panicked(_)) => ("panicked", true),
        // `mark_finished` above guarantees a recorded reason, and `Aborted`
        // is only recorded by the drop guard, after this.
        _ => ("finished", false),
    };
    crate::obs::actor_stopped(A::RTTI.name(), shared.id(), outcome, failed);
    #[cfg(feature = "capture")]
    crate::capture::record_died(shared);

    // Drains the subscription set, so the drop guard's fallback is a no-op.
    shared.notify_subscribers().await;
}

impl<A: Actor + ?Sized> ActorRunLoopDispatchContext<A> for StandardDispatchContext<A> {
    fn lock_strategy(&self) -> &A::LockStrategy {
        &self.lock_strategy
    }

    fn shared_state(&self) -> &SharedActorState<A> {
        &self.shared
    }

    fn self_ref(&self) -> &WeakActorHandle<A> {
        &self.self_ref
    }

    fn defer_queue(&self) -> Option<&DeferQueue<A>> {
        Some(&self.defer)
    }
}

impl<A: Actor + ?Sized> Debug for StandardDispatchContext<A>
where
    A::LockStrategy: Debug,
{
    fn fmt(&self, f: &mut Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("StandardDispatchContext")
            .field("lock_strategy", &self.lock_strategy)
            .finish_non_exhaustive()
    }
}

/// A run loop built from the standard bricks: it only has to say how to *build*
/// itself and how to *schedule* the handler futures
/// [`next_dispatch`](StandardDispatchContext::next_dispatch) yields.
///
/// Implementing this gets the whole spawn scaffolding for free via
/// [`standard_run_with`] (which the loop's
/// [`SpawnableRunLoop`](crate::spawn::SpawnableRunLoop) delegates to).
pub trait StandardLoop<A: Actor + ?Sized>: ActorRunLoop<A> + Sized {
    /// Assemble the loop from the actor's lock strategy, shared state, weak
    /// self-reference and defer queue.
    fn build(
        lock_strategy: A::LockStrategy,
        shared: SharedActorState<A>,
        self_ref: WeakActorHandle<A>,
        defer: DeferQueue<A>,
    ) -> Self;

    /// Drive the loop. This is the loop's whole identity - how it schedules the
    /// handler futures produced each turn by
    /// [`StandardDispatchContext::next_dispatch`].
    ///
    /// Implementations must run the stop hook via
    /// [`StandardDispatchContext::run_stop_hook`] once the loop has quiesced,
    /// whether it drained cleanly, a handler failed the actor, or a captured
    /// panic (a [`next_dispatch`](StandardDispatchContext::next_dispatch) `Err`
    /// or a panicking handler) was recorded.
    fn run<D, M>(self, mailbox: M, driver: D) -> impl Future<Output = ()> + Send
    where
        A: Sized + Send,
        D: EventDriver<A, M> + Send,
        M: Send + 'static,
        A::LockStrategy: Send + Sync,
        A::Error: Send + Sync,
        WeakActorHandle<A>: Send + Sync,
        A::Work: FutureWorkConverter;
}

/// The standard spawn scaffolding: drop-guard, init, driver selection, then hand
/// off to the loop's [`StandardLoop::run`]. A [`StandardLoop`]'s
/// [`SpawnableRunLoop`](crate::spawn::SpawnableRunLoop) `run_with` is a one-line
/// delegation to this.
///
/// The drop-guard is created here, before the returned future is first polled,
/// so a task aborted before its first poll still marks the actor `Dead`.
pub fn standard_run_with<A, L, I, M>(
    init: I,
    shared: SharedActorState<A>,
    mailbox: M,
    self_ref: WeakActorHandle<A>,
) -> impl Future<Output = ()> + Send
where
    A: Actor<RunLoop = L, DispatchContext = StandardDispatchContext<A>>
        + Into<A::LockStrategy>
        + Send,
    L: StandardLoop<A>,
    I: ActorInit<A> + Send + 'static,
    I::Fut: Send,
    A::EventDriver: EventDriver<A, M> + Send,
    A::LockStrategy: Send + Sync,
    A::Error: Send + Sync + 'static,
    WeakActorHandle<A>: Send + Sync,
    M: Send + 'static,
    A::Work: FutureWorkConverter,
{
    // Loop exit, handler panic and task abort all transition to `Dead`.
    let guard = shared.dead_on_drop();
    GuardedRun {
        run: standard_run_body::<A, L, I, M>(init, shared, mailbox, self_ref),
        guard: Some(guard),
    }
}

/// Owns the [`DeadOnDropGuard`] next to the run future, so the guard exists even
/// if the future is dropped without ever being polled.
#[pin_project::pin_project]
struct GuardedRun<F, A: ActorEndpoint + ?Sized> {
    // Declared first so it drops first: the mailbox inside `run` is closed
    // before the guard publishes `Dead`.
    #[pin]
    run: F,
    guard: Option<DeadOnDropGuard<A>>,
}

impl<F: Future<Output = ()>, A: ActorEndpoint + ?Sized> Future for GuardedRun<F, A> {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = self.project();
        let poll = this.run.poll(cx);
        if poll.is_ready() {
            // The body has returned and dropped its state: mark the actor dead
            // now, not whenever the spawner gets around to dropping this future.
            this.guard.take();
        }
        poll
    }
}

async fn standard_run_body<A, L, I, M>(
    init: I,
    shared: SharedActorState<A>,
    mailbox: M,
    self_ref: WeakActorHandle<A>,
) where
    A: Actor<RunLoop = L, DispatchContext = StandardDispatchContext<A>>
        + Into<A::LockStrategy>
        + Send,
    L: StandardLoop<A>,
    I: ActorInit<A> + Send + 'static,
    I::Fut: Send,
    A::EventDriver: EventDriver<A, M> + Send,
    A::LockStrategy: Send + Sync,
    A::Error: Send + Sync + 'static,
    WeakActorHandle<A>: Send + Sync,
    M: Send + 'static,
    A::Work: FutureWorkConverter,
{
    // The actor is held across the start-hook await (its work borrows it), so
    // the task future needs `A: Send` - already implied by `A::LockStrategy:
    // Send` for the real locks, made explicit above. After the hook it moves
    // into its lock before the loop's first await; the driver it yields is the
    // named `A::EventDriver`, `Send` by the bound above.
    // Created before the start hook so it can defer too; the loop picks the
    // work up once it runs.
    let defer = DeferQueue::new();
    let lock_strategy;
    let driver;
    {
        let Some(mut actor) = init_or_fail(init, &shared).await else {
            return;
        };

        // Drive the start hook before announcing `Running`: the actor is not
        // yet behind its lock (plain `&mut`), and a waiter on `spawn_ready`
        // only observes `Running` once startup has completed.
        {
            let cx = ActorContext::new(&shared, &self_ref, Some(&defer));
            let start = into_work::<A::Work, _>(actor.on_start(cx));
            let start_fut = <A::Work as FutureWorkConverter>::into_future(start);
            if let Some(panic) = drive_capturing_panics(crate::obs::run_on_start(
                A::RTTI.name(),
                shared.id(),
                start_fut,
            ))
            .await
            {
                shared.record_panic(panic);
            }
        }

        // A failing or panicking start hook aborts startup before the loop runs
        // - and the stop hook does not run, since the actor never reached
        // `Running`.
        if shared.is_compromised() {
            return;
        }
        shared.transition_running();
        crate::obs::actor_started(A::RTTI.name(), shared.id());
        #[cfg(feature = "capture")]
        crate::capture::record_spawned(&shared);

        // Build the driver from the actor (seedable via its `From<&Actor>`
        // impl), before the actor moves into its lock.
        driver = A::EventDriver::from(&actor);
        lock_strategy = actor.into();
    }

    L::build(lock_strategy, shared, self_ref, defer)
        .run(mailbox, driver)
        .await;
}

/// Run the actor initializer, returning the constructed actor or recording the
/// error on failure.
///
/// Does *not* transition the lifecycle to `Running`: the caller drives the start
/// hook first and announces `Running` only once it succeeds (see
/// [`standard_run_with`]). Returns `None` if init failed (the error is already
/// recorded; the caller's dead-on-drop guard then marks the actor dead, so
/// observers of [`Dead`](crate::actor::state::LifecycleState::Dead) see it).
pub async fn init_or_fail<A, I>(init: I, shared: &SharedActorState<A>) -> Option<A>
where
    A: Actor,
    I: ActorInit<A>,
{
    match init.init().await {
        Ok(actor) => Some(actor),
        Err(err) => {
            shared.record_failure(err);
            None
        }
    }
}
