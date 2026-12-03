//! The run loop's unit of work.
//!
//! A run loop drives *work*, not necessarily futures. A handler returns whatever
//! its loop's [`WorkConverter`](crate::actor::ActorRunLoop::WorkConverter)
//! accepts; [`IntoRunLoopWork`] turns that into the converter's own
//! [`Erased`](DispatchWork::Erased) representation. A future is just *one* thing
//! a converter accepts.
//!
//! The dispatcher fn-pointer is uniform across every actor/message pair, so it
//! cannot name the converter's [`Erased`](DispatchWork::Erased) in its return
//! type. Rather than heap-erase the value to launder it across that boundary, the
//! dispatch site
//! ([`dispatch_onto_loop`](crate::actor::dispatch::DispatchedActorMessage::dispatch_onto_loop))
//! provides a correctly-typed, uninitialized stack slot and the dispatcher writes
//! its `Erased` into it through a thin `*mut ()`. No heap, no boxing: the value
//! is moved once into storage the caller already owns, and the caller - which
//! knows the concrete `Erased` from its actor type parameter - reads it straight
//! back. This is why `dispatch_onto_loop` can be a public (`unsafe`) building
//! block for hand-rolled run loops.

use crate::actor::defer::Continuation;
use alloc::boxed::Box;
use core::future::Future;
use core::pin::Pin;

/// The work an actor's dispatchers produce.
///
/// An [`ActorEndpoint`](crate::actor::ActorEndpoint) names one of these as its
/// [`Work`](crate::actor::ActorEndpoint::Work). For a spawned actor it is the
/// run loop's [`WorkConverter`]. An endpoint that is never spawned can use any
/// type, such as an encoded frame.
pub trait DispatchWork {
    /// The unit of work a dispatcher writes for one message, valid for `'a`.
    type Erased<'a>;
}

/// Selects how a handler's return becomes a run loop's work, and what that work
/// *is*. A run loop names one of these via
/// [`WorkConverter`](crate::actor::ActorRunLoop::WorkConverter).
///
/// This trait mandates nothing about how work is driven - that is the loop's
/// business once it has [`Erased`](DispatchWork::Erased) back. A loop that drives by
/// polling additionally implements [`FutureWorkConverter`].
pub trait WorkConverter: DispatchWork {
    /// This loop's unit of *deferred* work: owned (it borrows neither the actor
    /// nor the loop), run alongside the loop's dispatches without holding the
    /// actor's lock, and resolving to an optional [`Continuation`] the loop
    /// dispatches back onto the actor.
    ///
    /// Produced by [`IntoDeferredRunLoopWork`] (see
    /// [`ActorContext::defer`](crate::actor::ActorContext::defer)).
    type Deferred;

    /// Work that does nothing.
    fn empty<'a>() -> Self::Erased<'a>;
}

/// A [`WorkConverter`] whose work is driven by polling a `Send` future - the
/// contract the standard (work-stealing) run loops require.
///
/// Kept separate from [`WorkConverter`] so the base trait stays protocol-free: a
/// loop with a non-poll protocol implements only `WorkConverter` and supplies its
/// own dispatch path.
///
/// Deferred work must be `Send`, because the standard loops keep it queued on
/// a task that may migrate between threads.
pub trait FutureWorkConverter: WorkConverter<Deferred: Send> {
    /// View this converter's work as the `Send` future the standard loops drive.
    fn into_future<'a>(work: Self::Erased<'a>) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>>;

    /// View this converter's deferred work as the `Send` future the standard
    /// loops drive.
    fn deferred_into_future(
        work: Self::Deferred,
    ) -> Pin<Box<dyn Future<Output = Option<Continuation>> + Send>>;
}

/// Turn a handler's return value into a run loop's
/// [`Erased`](DispatchWork::Erased) work.
///
/// `C` is the loop's converter; impls keyed on different converters never
/// overlap (the trait solver sees distinct trait references), so a loop can
/// accept futures, plain values, or anything else without those impls
/// conflicting.
pub trait IntoRunLoopWork<C: WorkConverter> {
    /// Convert into the converter's erased work, valid for `'a`.
    fn into_erased<'a>(self) -> C::Erased<'a>
    where
        Self: Sized + 'a;
}

/// Turn deferred work into a run loop's [`Deferred`](WorkConverter::Deferred)
/// work.
///
/// `finish` maps the work's [`Output`](Self::Output) to what the loop does once
/// it completes: `None` to just drop it
/// ([`defer`](crate::actor::ActorContext::defer)), or a [`Continuation`] to
/// dispatch back onto the actor
/// ([`defer_continue`](crate::actor::ActorContext::defer_continue)). The
/// framework supplies it; the converter only has to call it with the output.
/// Keeping it a plain fn pointer means the converter never has to reason about
/// what `finish` captures.
pub trait IntoDeferredRunLoopWork<C: WorkConverter> {
    /// What the work resolves to.
    type Output;

    /// Convert into the converter's deferred work.
    fn into_deferred(self, finish: fn(Self::Output) -> Option<Continuation>) -> C::Deferred;
}

/// Erase `work` through converter `C`.
///
/// A turbofish-friendly free function around
/// [`IntoRunLoopWork::into_erased`] - `into_work::<Conv, _>(work)` names the
/// converter explicitly while the work type and lifetime are inferred. Dispatcher
/// declaration sites use it, where `C` is the actor's
/// [`WorkConverter`](crate::actor::ActorRunLoop::WorkConverter) and any `Send`
/// requirement it imposes is checked against the concrete work right there.
pub fn into_work<'a, C, W>(work: W) -> C::Erased<'a>
where
    C: WorkConverter,
    W: IntoRunLoopWork<C> + 'a,
{
    work.into_erased()
}

#[derive(Debug, Default, Copy, Clone)]
pub struct SendFutureConverter;

impl DispatchWork for SendFutureConverter {
    type Erased<'a> = Pin<Box<dyn Future<Output = ()> + Send + 'a>>;
}

impl WorkConverter for SendFutureConverter {
    type Deferred = Pin<Box<dyn Future<Output = Option<Continuation>> + Send>>;

    fn empty<'a>() -> Self::Erased<'a> {
        Box::pin(async {})
    }
}

impl FutureWorkConverter for SendFutureConverter {
    fn into_future<'a>(work: Self::Erased<'a>) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        work
    }

    fn deferred_into_future(
        work: Self::Deferred,
    ) -> Pin<Box<dyn Future<Output = Option<Continuation>> + Send>> {
        work
    }
}

// `F::Output: Send`: the output becomes the continuation's message, which then
// lives on the (migrating) actor task until it is dispatched.
impl<F> IntoDeferredRunLoopWork<SendFutureConverter> for F
where
    F: Future + Send + 'static,
    F::Output: Send,
{
    type Output = F::Output;

    fn into_deferred(
        self,
        finish: fn(F::Output) -> Option<Continuation>,
    ) -> Pin<Box<dyn Future<Output = Option<Continuation>> + Send>> {
        Box::pin(async move { finish(self.await) })
    }
}

impl<F: Future<Output = ()> + Send> IntoRunLoopWork<SendFutureConverter> for F {
    fn into_erased<'a>(self) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>>
    where
        F: 'a,
    {
        Box::pin(self)
    }
}

/// Work that does nothing, for *any* converter.
///
/// The no-op an unimplemented lifecycle hook
/// ([`Actor::on_start`](crate::actor::Actor::on_start) /
/// [`on_stop`](crate::actor::Actor::on_stop)) returns: it erases to
/// [`WorkConverter::empty`] for whatever converter the loop uses, so this single
/// value satisfies [`IntoRunLoopWork`] for every loop without per-converter impls.
#[derive(Debug, Default, Copy, Clone)]
pub struct NoWork;

impl<C: WorkConverter> IntoRunLoopWork<C> for NoWork {
    fn into_erased<'a>(self) -> C::Erased<'a>
    where
        Self: 'a,
    {
        C::empty()
    }
}
