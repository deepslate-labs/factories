use crate::actor::channel::DynActorChannel;
use crate::actor::dispatch::ActorMessageDispatcher;
use crate::actor::rtti::ActorRtti;
use crate::actor::state::{ActorStatus, SharedActorState};
use crate::actor::supervision::{ActorId, Subscription};
use crate::actor::task::ActorTaskHandle;
use crate::actor::{ActorEndpoint, ActorRuntimeBinder};
use crate::message::rtti::MessageRtti;
use core::fmt::{Debug, Formatter};

pub(crate) struct ActorIdentity<A: ActorEndpoint + ?Sized> {
    pub rtti: &'static ActorRtti,
    pub channel: A::Channel,
    pub binder: A::RuntimeBinder,
    pub status: ActorStatus<A>,
}

impl<A: ActorEndpoint + ?Sized> ActorIdentity<A> {
    /// Create a new actor identity pointing to the given channel.
    pub const fn new(
        channel: A::Channel,
        binder: A::RuntimeBinder,
        shared: SharedActorState<A>,
    ) -> Self {
        Self {
            rtti: A::RTTI,
            channel,
            binder,
            status: ActorStatus::new(shared),
        }
    }
}

pub(crate) trait AnyActorIdentity: Debug {
    /// Retrieve the RTTI this actor identity is associated with.
    fn rtti(&self) -> &'static ActorRtti;

    /// Bind the dispatcher for the given message type.
    fn bind(&self, message: &MessageRtti) -> Option<ActorMessageDispatcher>;

    /// Retrieve the dynamic dispatched channel.
    fn dyn_channel(&self) -> &dyn DynActorChannel;

    /// Retrieve the task handle of the actor task, if one was attached.
    fn task(&self) -> Option<&ActorTaskHandle>;

    /// Register a termination subscription on this (the watched) actor.
    fn add_subscription(&self, subscription: Subscription);

    /// Remove every subscription registered by the given watcher.
    fn remove_subscriptions(&self, watcher: ActorId);
}

impl<A: ActorEndpoint + ?Sized> AnyActorIdentity for ActorIdentity<A> {
    fn rtti(&self) -> &'static ActorRtti {
        self.rtti
    }

    fn bind(&self, message: &MessageRtti) -> Option<ActorMessageDispatcher> {
        self.binder.bind(message)
    }

    fn dyn_channel(&self) -> &dyn DynActorChannel {
        &self.channel
    }

    fn task(&self) -> Option<&ActorTaskHandle> {
        self.status.shared().task()
    }

    fn add_subscription(&self, subscription: Subscription) {
        self.status.shared().add_subscription(subscription);
    }

    fn remove_subscriptions(&self, watcher: ActorId) {
        self.status.shared().remove_subscriptions(watcher);
    }
}

impl<A: ActorEndpoint + ?Sized> Debug for ActorIdentity<A> {
    fn fmt(&self, f: &mut Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("ActorIdentity")
            .field("rtti", &(&raw const self.rtti))
            .finish()
    }
}
