//! The endpoint type of a protocol and the macro that declares it.

use core::marker::PhantomData;
use factories_actor::actor::ActorRuntimeBinder;
use factories_actor::actor::dispatch::ActorMessageDispatcher;
use factories_actor::factories_rtti::{AutorefSpecialized, SendSyncRtti};
use factories_actor::message::rtti::MessageRtti;

/// The messages a remote endpoint can be sent.
///
/// Implemented by [`declare_remote_endpoint!`](crate::declare_remote_endpoint).
///
/// # Safety
/// A dispatcher returned for a message type must be the endpoint's
/// [`MessageReceiver::DISPATCHER`](factories_actor::actor::MessageReceiver::DISPATCHER)
/// for that type.
pub unsafe trait RemoteBindings {
    /// Returns the endpoint's dispatcher for `message`, or `None` if the
    /// endpoint does not receive it.
    fn bind(message: &MessageRtti) -> Option<ActorMessageDispatcher>;
}

/// The runtime binder of a remote endpoint `A`: binds the messages `A` was
/// declared with.
pub struct RemoteBinder<A>(PhantomData<fn(A)>);

impl<A> RemoteBinder<A> {
    /// Creates the binder.
    pub const fn new() -> Self {
        Self(PhantomData)
    }
}

impl<A> Default for RemoteBinder<A> {
    fn default() -> Self {
        Self::new()
    }
}

// SAFETY: `RemoteBindings::bind` returns the endpoint's own static dispatcher
//         for the message it was asked about.
unsafe impl<A: RemoteBindings> ActorRuntimeBinder for RemoteBinder<A> {
    fn bind(&self, message: &MessageRtti) -> Option<ActorMessageDispatcher> {
        A::bind(message)
    }
}

/// RTTI flags of a type that is treated as neither `Send` nor `Sync`.
#[doc(hidden)]
pub const NOT_SEND_SYNC: SendSyncRtti = SendSyncRtti::new(
    AutorefSpecialized::new(|| false),
    AutorefSpecialized::new(|| false),
);

#[doc(hidden)]
pub const fn assert_send_sync<T: Send + Sync + ?Sized>() {}

/// Declares the endpoint type of a set of messages sent through a [`Remote`].
///
/// ```ignore
/// declare_remote_endpoint!(pub CounterRemote, shared, [Add, Reset]);
///
/// let counter = CounterRemote::bind(link);
/// counter.tell(Reset).send().await?;
/// ```
///
/// The declared type is generic over the link. `CounterRemote<I>` is an
/// [`ActorEndpoint`] that receives every listed message `I` implements
/// [`RemoteMessage`] for, and it has two constructors:
///
/// - `bind(link)` returns the handle. The actor finishes when its last handle
///   is dropped.
/// - `bind_owned(link)` also returns the [`RemoteOwner`] that ends the actor.
///
/// For the receiving side of a transport, `CounterRemote::visit_messages`
/// passes every listed message type to a [`RemoteMessageVisitor`].
///
/// The second argument selects the thread safety of the endpoint:
///
/// - `shared` requires the link and its error to be `Send + Sync`. The handle
///   can then be erased into an
///   [`AnyActorHandle`](factories_actor::actor::handle::AnyActorHandle).
/// - `local` requires neither. The handle can only be erased into an
///   [`AnyLocalActorHandle`](factories_actor::actor::handle::AnyLocalActorHandle),
///   and that handle never converts into a shared one.
///
/// [`Remote`]: crate::Remote
/// [`RemoteMessage`]: crate::RemoteMessage
/// [`RemoteOwner`]: crate::RemoteOwner
/// [`RemoteMessageVisitor`]: crate::RemoteMessageVisitor
/// [`ActorEndpoint`]: factories_actor::actor::ActorEndpoint
#[macro_export]
macro_rules! declare_remote_endpoint {
    ($(#[$meta:meta])* $vis:vis $name:ident, shared, [$($message:ty),* $(,)?]) => {
        $crate::declare_remote_endpoint!(@build
            [$(#[$meta])*] $vis $name, [$($message),*],
            [+ ::core::marker::Send + ::core::marker::Sync],
            [__I::Error: ::core::marker::Send + ::core::marker::Sync,],
            {
                $crate::endpoint::assert_send_sync::<$crate::RemoteActorChannel<Self>>();
                $crate::endpoint::assert_send_sync::<__I::Error>();
                $crate::factories_actor::factories_rtti::SendSyncRtti::SEND_SYNC
            }
        );
    };

    ($(#[$meta:meta])* $vis:vis $name:ident, local, [$($message:ty),* $(,)?]) => {
        $crate::declare_remote_endpoint!(@build
            [$(#[$meta])*] $vis $name, [$($message),*],
            [],
            [],
            { $crate::endpoint::NOT_SEND_SYNC }
        );
    };

    (@build
        [$(#[$meta:meta])*] $vis:vis $name:ident, [$($message:ty),*],
        [$($link_bounds:tt)*],
        [$($error_bounds:tt)*],
        $flags:block
    ) => {
        $(#[$meta])*
        $vis struct $name<__I>(::core::marker::PhantomData<fn(__I)>);

        // SAFETY: The RTTI is created for `Self`. Its flags either claim
        //         nothing or were checked against the channel and error types.
        unsafe impl<__I> $crate::factories_actor::actor::ActorEndpoint for $name<__I>
        where
            __I: $crate::Remote $(+ $crate::RemoteMessage<$message>)* $($link_bounds)*,
            $($error_bounds)*
        {
            const RTTI: &'static $crate::factories_actor::actor::rtti::ActorRtti = &{
                let flags: $crate::factories_actor::factories_rtti::SendSyncRtti = $flags;

                // SAFETY: `flags` describes both the channel and the error.
                unsafe {
                    $crate::factories_actor::actor::rtti::ActorRtti::new_named::<Self>(
                        ::core::stringify!($name),
                        $crate::factories_actor::actor::rtti::ChannelRtti::new(flags),
                        flags,
                    )
                }
            };

            type Channel = $crate::RemoteActorChannel<Self>;
            type Error = <__I as $crate::Remote>::Error;
            type RuntimeBinder = $crate::RemoteBinder<Self>;
            type TypedHandle = $crate::factories_actor::actor::handle::TypedActorHandle<Self>;
            type SharedData = ();
            type DispatchContext = __I;
            type Work = $crate::FrameWork<__I>;
        }

        $(
            impl<__I> $crate::factories_actor::actor::MessageReceiver<$message> for $name<__I>
            where
                Self: $crate::factories_actor::actor::ActorEndpoint<
                        DispatchContext = __I,
                        Work = $crate::FrameWork<__I>,
                    >,
                __I: $crate::RemoteMessage<$message>,
            {
                // SAFETY: `dispatch::<I, M>` handles envelopes carrying `M` with
                //         `I` as context and writes `I::Frame`.
                const DISPATCHER: $crate::factories_actor::actor::dispatch::StaticDispatcher<
                    Self,
                    $message,
                > = unsafe {
                    $crate::factories_actor::actor::dispatch::StaticDispatcher::new_unchecked(
                        $crate::factories_actor::actor::dispatch::ActorMessageDispatcher::new(
                            $crate::dispatch::<__I, $message>,
                        ),
                    )
                };
            }
        )*

        // SAFETY: Every returned dispatcher is `Self`'s static dispatcher for
        //         exactly the message whose RTTI matched.
        unsafe impl<__I> $crate::RemoteBindings for $name<__I>
        where
            $(Self: $crate::factories_actor::actor::MessageReceiver<$message>,)*
        {
            fn bind(
                message: &$crate::factories_actor::message::rtti::MessageRtti,
            ) -> ::core::option::Option<
                $crate::factories_actor::actor::dispatch::ActorMessageDispatcher,
            > {
                $(
                    if message == <$message as $crate::factories_actor::message::Message>::RTTI {
                        return ::core::option::Option::Some(
                            <Self as $crate::factories_actor::actor::MessageReceiver<$message>>
                                ::DISPATCHER
                                .into_dispatcher(),
                        );
                    }
                )*

                ::core::option::Option::None
            }
        }

        impl<__I> $name<__I>
        where
            Self: $crate::factories_actor::actor::ActorEndpoint<
                    Channel = $crate::RemoteActorChannel<Self>,
                    RuntimeBinder = $crate::RemoteBinder<Self>,
                    DispatchContext = __I,
                >,
        {
            /// Creates a handle to the remote actor behind `link`.
            ///
            /// The actor finishes when its last handle is dropped.
            $vis fn bind(
                link: __I,
            ) -> $crate::factories_actor::actor::handle::TypedActorHandle<Self> {
                $crate::bind(link, $crate::RemoteBinder::new())
            }

            /// Creates a handle to the remote actor behind `link`, together
            /// with the owner that ends it.
            $vis fn bind_owned(
                link: __I,
            ) -> (
                $crate::factories_actor::actor::handle::TypedActorHandle<Self>,
                $crate::RemoteOwner<Self>,
            ) {
                $crate::bind_owned(link, $crate::RemoteBinder::new())
            }
        }

        impl $name<()> {
            /// Visits every message type of the endpoint, in the order they
            /// were declared.
            $vis fn visit_messages<__V>(visitor: &mut __V)
            where
                $(__V: $crate::RemoteMessageVisitor<$message>,)*
            {
                $(<__V as $crate::RemoteMessageVisitor<$message>>::visit(visitor);)*
            }
        }
    };
}
