use crate::actor::event::EventDriver;
use crate::actor::extension::{Extension, ExtensionSet};
use crate::actor::handle::{TypedActorHandle, WeakActorHandle};
use crate::actor::state::{LifecycleState, SharedActorState};
use crate::actor::{Actor, ActorEndpoint, ActorInit};
use crate::spawn::{ActorTaskSpawner, CreatableChannel, IntoActorInit, SpawnableRunLoop};
use typed_builder::TypedBuilder;

/// Launcher for the standard actor assembly process.
///
/// This is the front door for spawning actors whose parts implement the assembly
/// contracts. It performs exactly the public layer-0 steps - everything it does
/// can be done by hand:
///
/// 1. [`CreatableChannel::create`] - channel + mailbox from options
/// 2. [`SharedActorState::new`]
/// 3. [`SpawnableRunLoop::run_with`] - the loop future from config + parts
/// 4. [`ActorTaskSpawner::spawn`] - task handle, attached to the shared state
/// 5. [`TypedActorHandle::assemble`]
#[derive(TypedBuilder)]
pub struct ActorLauncher<A: Actor>
where
    A::Channel: CreatableChannel,
    A::RunLoop: SpawnableRunLoop<A>,
    A::Error: Send + Sync + 'static,
{
    /// Options used to create the channel.
    #[builder(default, default_where(<<A as ActorEndpoint>::Channel as CreatableChannel>::CreationOptions: Default))]
    channel_options: <A::Channel as CreatableChannel>::CreationOptions,

    /// Configuration consumed by the run loop.
    #[builder(default, default_where(<<A as Actor>::RunLoop as SpawnableRunLoop<A>>::Config: Default))]
    loop_config: <A::RunLoop as SpawnableRunLoop<A>>::Config,

    /// The runtime binder placed on the actor identity.
    #[builder(default, default_where(<A as ActorEndpoint>::RuntimeBinder: Default))]
    binder: A::RuntimeBinder,

    /// Extensions injected onto the actor's shared state (see
    /// [`crate::actor::extension`]). Defaults to empty; populated through
    /// [`with_extension`](Self::with_extension) / [`inherit_from`](Self::inherit_from).
    #[builder(default)]
    extensions: ExtensionSet,
}

/// All parts defaultable: `ActorLauncher::default().spawn(...)` skips the
/// builder ceremony for the standard kit.
impl<A: Actor> Default for ActorLauncher<A>
where
    A::Channel: CreatableChannel,
    A::RunLoop: SpawnableRunLoop<A>,
    A::Error: Send + Sync + 'static,
    <A::Channel as CreatableChannel>::CreationOptions: Default,
    <A::RunLoop as SpawnableRunLoop<A>>::Config: Default,
    A::RuntimeBinder: Default,
{
    fn default() -> Self {
        Self {
            channel_options: Default::default(),
            loop_config: Default::default(),
            binder: Default::default(),
            extensions: ExtensionSet::new(),
        }
    }
}

impl<A: Actor> ActorLauncher<A>
where
    A::Channel: CreatableChannel,
    A::RunLoop: SpawnableRunLoop<A>,
    A::Error: Send + Sync + 'static,
    A::EventDriver: EventDriver<A, <A::Channel as CreatableChannel>::Mailbox> + Send,
    WeakActorHandle<A>: Send + Sync,
{
    /// Assemble and fire. The initializer crosses into the spawned task, where
    /// [`ActorInit::init`] constructs the actor.
    ///
    /// Messages sent before init completes queue in the mailbox. If init fails,
    /// the error lands in the shared state, the mailbox closes and senders
    /// observe [`crate::actor::channel::ActorChannelSendError::ActorDead`].
    pub fn spawn<I, M>(self, spawner: &impl ActorTaskSpawner, init: I) -> A::TypedHandle
    where
        I: IntoActorInit<A, M>,
        I::Init: Send + 'static,
        <I::Init as ActorInit<A>>::Fut: Send,
    {
        self.assemble(spawner, init).into()
    }

    /// Spawn and wait until init has resolved.
    ///
    /// Returns the actor's init error if initialization failed. An actor that
    /// ran and exited normally before this observed `Running` yields `Ok`, as
    /// does one that requested its stop from `on_start` (observed `Draining`).
    pub async fn spawn_ready<I, M>(
        self,
        spawner: &impl ActorTaskSpawner,
        init: I,
    ) -> Result<A::TypedHandle, A::Error>
    where
        I: IntoActorInit<A, M>,
        I::Init: Send + 'static,
        <I::Init as ActorInit<A>>::Fut: Send,
        A::Error: Clone,
    {
        // Lifecycle is observed on the bare handle (the `TypedHandle` type only
        // promises `From`), and the conversion happens at the boundary.
        let handle = self.assemble(spawner, init);

        match handle.status().wait_leave_starting().await {
            LifecycleState::Dead => match handle.status().failed_error() {
                Some(error) => Err(error.clone()),
                None => Ok(handle.into()),
            },
            _ => Ok(handle.into()),
        }
    }

    /// The raw layer-0 assembly, yielding the bare [`TypedActorHandle`] before
    /// the [`TypedHandle`](ActorEndpoint::TypedHandle) conversion that `spawn` applies.
    fn assemble<I, M>(self, spawner: &impl ActorTaskSpawner, init: I) -> TypedActorHandle<A>
    where
        I: IntoActorInit<A, M>,
        I::Init: Send + 'static,
        <I::Init as ActorInit<A>>::Fut: Send,
    {
        let (channel, mailbox) = A::Channel::create(self.channel_options);
        let shared = SharedActorState::new(self.extensions);

        // Record who spawned this actor (the frame of the handler we're running
        // in, if any) for its `Spawned` event; `(None, None)` for a root spawn.
        #[cfg(feature = "capture")]
        shared.set_capture_birth(crate::capture::current_frame());

        // Build the identity (handle) before spawning, so the loop can be handed
        // the actor's own weak self-reference for `ctx.actor_ref()`.
        let handle = TypedActorHandle::assemble(channel, self.binder, shared.clone());

        let fut = A::RunLoop::run_with(
            self.loop_config,
            init.into_init(),
            shared.clone(),
            mailbox,
            handle.downgrade(),
        );
        let task = spawner.spawn(fut);
        let _ = shared.attach_task(task);

        handle
    }
}

// Extension injection. These only touch the launcher's pending extension set,
// so they carry just the struct's own bounds - independent of the spawn path.
impl<A: Actor> ActorLauncher<A>
where
    A::Channel: CreatableChannel,
    A::RunLoop: SpawnableRunLoop<A>,
    A::Error: Send + Sync + 'static,
{
    /// Inject `value` under `ext`. Readable from handlers via
    /// [`ActorContext::extensions`](crate::actor::ActorContext::extensions); if
    /// `ext` is inheritable, it propagates to children seeded from this actor's
    /// set (see [`inherit_from`](Self::inherit_from)).
    pub fn with_extension<T: Send + Sync + 'static>(
        mut self,
        ext: &'static Extension<T>,
        value: T,
    ) -> Self {
        self.extensions.insert(ext, value);
        self
    }

    /// Seed this launcher from `src`, copying its *inheritable* entries - the
    /// way a child receives its spawner's context, via
    /// `inherit_from(parent.extensions())`. Inheritance never overwrites a value
    /// set explicitly with [`with_extension`](Self::with_extension), so an explicit
    /// value wins no matter which order these two are called in.
    pub fn inherit_from(mut self, src: &ExtensionSet) -> Self {
        self.extensions.inherit_inheritable_from(src);
        self
    }
}
