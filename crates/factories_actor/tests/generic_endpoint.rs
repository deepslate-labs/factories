#![cfg(feature = "dynamic-dispatch")]

//! A generic [`ActorEndpoint`]: each instantiation is its own actor type.

use core::marker::PhantomData;
use factories_actor::actor::channel::{ActorChannel, ActorChannelSendResult, ActorChannelSendable};
use factories_actor::actor::dispatch::{
    ActorMessageDispatcher, DispatchContextPtr, DispatchedActorMessage,
    DispatchedActorMessageContext, StaticDispatcher,
};
use factories_actor::actor::extension::ExtensionSet;
use factories_actor::actor::handle::{ActorHandle, TypedActorHandle};
use factories_actor::actor::rtti::{ActorRtti, ChannelRtti};
use factories_actor::actor::state::SharedActorState;
use factories_actor::actor::work::DispatchWork;
use factories_actor::actor::{ActorEndpoint, MessageReceiver};
use factories_actor::factories_rtti::SendSyncRtti;
use factories_actor::message::Message;
use factories_actor::runtime::registry::RegistryBinder;
use factories_actor::{declare_message, register_dynamic_handler};

struct Probe<T>(PhantomData<fn(T)>);

// SAFETY: The RTTI is created for `Self`, and its channel and error types are
//         `Send + Sync`.
unsafe impl<T: 'static> ActorEndpoint for Probe<T> {
    const RTTI: &'static ActorRtti = &unsafe {
        ActorRtti::new_named::<Self>(
            "Probe",
            ChannelRtti::new(SendSyncRtti::SEND_SYNC),
            SendSyncRtti::SEND_SYNC,
        )
    };

    type Channel = NullChannel;
    type Error = ();
    type RuntimeBinder = RegistryBinder<Self>;
    type TypedHandle = TypedActorHandle<Self>;
    type SharedData = ();
    type DispatchContext = ();
    type Work = NoWork;
}

struct NoWork;

impl DispatchWork for NoWork {
    type Erased<'a> = ();
}

struct NullChannel;

impl ActorChannel for NullChannel {
    fn prepare_send(&self, _message: DispatchedActorMessage) -> impl ActorChannelSendable<'_> {
        NullSendable
    }
}

struct NullSendable;

impl ActorChannelSendable<'_> for NullSendable {
    async fn send(self) -> ActorChannelSendResult {
        Ok(())
    }

    fn blocking_send(self) -> ActorChannelSendResult {
        Ok(())
    }

    fn try_send(self) -> ActorChannelSendResult {
        Ok(())
    }
}

#[derive(Debug)]
struct Ping;
declare_message!(Ping, ());

unsafe fn discard(_: DispatchContextPtr<'_>, _: DispatchedActorMessageContext, out: *mut ()) {
    // SAFETY: `out` is sized as `Probe`'s work, which is `()`.
    unsafe { out.write(()) };
}

impl<T: 'static> MessageReceiver<Ping> for Probe<T> {
    // SAFETY: `discard` accepts any envelope and writes `Probe`'s work.
    const DISPATCHER: StaticDispatcher<Self, Ping> =
        unsafe { StaticDispatcher::new_unchecked(ActorMessageDispatcher::new(discard)) };
}

register_dynamic_handler!(Probe<u8>, Ping);

fn probe<T: 'static>() -> TypedActorHandle<Probe<T>> {
    TypedActorHandle::assemble(
        NullChannel,
        RegistryBinder::new(),
        SharedActorState::new(ExtensionSet::new()),
    )
}

#[test]
fn erased_handle_downcasts_only_to_its_own_instantiation() {
    let erased = probe::<u8>().erase_type();

    assert!(erased.downcast::<Probe<u8>>().is_some());
    assert!(erased.downcast::<Probe<u16>>().is_none());
}

#[test]
fn registry_binds_per_instantiation() {
    assert!(probe::<u8>().bind_dispatcher(Ping::RTTI).is_some());
    assert!(probe::<u16>().bind_dispatcher(Ping::RTTI).is_none());
}
