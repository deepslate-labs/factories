// A transport over `factories_remote`: `Relay` moves messages as boxed jobs
// over a queue, and `CounterRemote` is the endpoint its handles point at.

use core::pin::Pin;
use factories_actor::actor::channel::{
    ActorChannelSendError, ActorChannelSendResult, ActorChannelSendable,
};
use factories_actor::actor::dispatch::StaticDispatcher;
use factories_actor::actor::event::DefaultMailboxDriver;
use factories_actor::actor::handle::{ActorHandle, TypedActorHandle};
use factories_actor::actor::lifecycle::TerminationReason;
use factories_actor::actor::rtti::ActorRtti;
use factories_actor::actor::{
    Actor, ActorEndpoint, ActorRunLoop, MessageHandler, MessageReceiver, StaticOnlyBinder,
};
use factories_actor::message::Message;
use factories_actor::message::channel::{AnswerSender, answer_channel};
use factories_actor::message::envelope::MessageEnvelope;
use factories_actor::runtime::lock::{self, UnguardedLock};
use factories_actor::runtime::sequential_loop::SequentialRunLoop;
use factories_actor::runtime::tokio::{TokioMpscActorChannel, TokioTaskSpawner};
use factories_actor::spawn::ActorLauncher;
use factories_actor::{declare_actor_rtti, declare_message, declare_static_async_dispatcher};
use factories_remote::{Remote, RemoteMessage, declare_remote_endpoint};
use tokio::sync::mpsc;

// -- The protocol's messages and a local actor that handles them ------------------

#[derive(Debug)]
struct Add(u32);
declare_message!(Add, u32);

#[derive(Debug)]
struct Reset;
declare_message!(Reset, ());

#[derive(Debug)]
struct Unknown;
declare_message!(Unknown, ());

struct Counter {
    count: u32,
}

declare_actor_rtti!(COUNTER_RTTI, Counter);

// SAFETY: The RTTI is declared for exactly this type.
unsafe impl ActorEndpoint for Counter {
    const RTTI: &'static ActorRtti = COUNTER_RTTI;

    type Channel = TokioMpscActorChannel;
    type Error = core::convert::Infallible;
    type RuntimeBinder = StaticOnlyBinder;
    type TypedHandle = TypedActorHandle<Self>;
    type SharedData = ();
    type DispatchContext = <SequentialRunLoop<Self> as ActorRunLoop<Self>>::DispatchContext;
    type Work = <SequentialRunLoop<Self> as ActorRunLoop<Self>>::WorkConverter;
}

impl Actor for Counter {
    type LockStrategy = UnguardedLock<Counter>;
    type RunLoop = SequentialRunLoop<Counter>;
    type EventDriver = DefaultMailboxDriver;
}

impl MessageHandler<Add> for Counter {
    type AccessMode = lock::Exclusive;
}

impl MessageReceiver<Add> for Counter {
    const DISPATCHER: StaticDispatcher<Counter, Add> =
        declare_static_async_dispatcher!(Counter, Add, |ctx| async move {
            let (mut guard, message, answer) = ctx.into_parts();
            guard.count += message.0;

            if let Some(answer) = answer {
                let _ = answer.send(guard.count);
            }
        });
}

impl MessageHandler<Reset> for Counter {
    type AccessMode = lock::Exclusive;
}

impl MessageReceiver<Reset> for Counter {
    const DISPATCHER: StaticDispatcher<Counter, Reset> =
        declare_static_async_dispatcher!(Counter, Reset, |ctx| async move {
            let (mut guard, _message, _) = ctx.into_parts();
            guard.count = 0;
        });
}

// -- The protocol's remote endpoints -------------------------------------------------

declare_remote_endpoint!(CounterRemote, shared, [Add, Reset]);
declare_remote_endpoint!(LocalCounterRemote, local, [Add, Reset]);

// -- A transport ----------------------------------------------------------------

/// A message on its way to the serving side: delivers itself to the actor.
type Job =
    Box<dyn FnOnce(TypedActorHandle<Counter>) -> Pin<Box<dyn Future<Output = ()> + Send>> + Send>;

#[derive(Debug, PartialEq, Eq)]
struct RelayLost;

struct Relay {
    jobs: mpsc::Sender<Job>,
}

impl Remote for Relay {
    type Error = RelayLost;
    type Frame = Job;

    async fn send(&self, job: Job) -> ActorChannelSendResult {
        self.jobs
            .send(job)
            .await
            .map_err(|_| ActorChannelSendError::ActorDead)
    }

    fn try_send(&self, job: Job) -> ActorChannelSendResult {
        self.jobs.try_send(job).map_err(|error| match error {
            mpsc::error::TrySendError::Full(_) => ActorChannelSendError::MailboxFull,
            mpsc::error::TrySendError::Closed(_) => ActorChannelSendError::ActorDead,
        })
    }

    fn blocking_send(&self, job: Job) -> ActorChannelSendResult {
        self.jobs
            .blocking_send(job)
            .map_err(|_| ActorChannelSendError::ActorDead)
    }
}

// The transport states what it can carry: anything `Send` the actor receives.
impl<M> RemoteMessage<M> for Relay
where
    M: Message + Send,
    M::Answer: Send,
    Counter: MessageReceiver<M>,
{
    fn encode(&self, message: M, answer: Option<AnswerSender<M>>) -> Job {
        Box::new(move |target| {
            Box::pin(async move {
                let _ = target.prepare_send(message, answer).send().await;
            })
        })
    }
}

/// Serves `target` over a new relay and returns a handle to its remote side.
fn connect(target: TypedActorHandle<Counter>) -> RelayLink {
    let (jobs, mut incoming) = mpsc::channel::<Job>(8);
    let (remote, owner) = CounterRemote::bind_owned(Relay { jobs });

    let status = target.status().clone();
    let serve = tokio::spawn(async move {
        while let Some(job) = incoming.recv().await {
            job(target.clone()).await;
        }
    });
    tokio::spawn(async move {
        status.wait_for_terminal().await;
        owner.finished().await;
    });

    RelayLink { remote, serve }
}

struct RelayLink {
    remote: TypedActorHandle<CounterRemote<Relay>>,
    serve: tokio::task::JoinHandle<()>,
}

// -- Tests ---------------------------------------------------------------------------

async fn link() -> RelayLink {
    let counter = ActorLauncher::default()
        .spawn_ready(&TokioTaskSpawner::current(), Counter { count: 0 })
        .await
        .expect("counter init is infallible");

    connect(counter)
}

#[tokio::test]
async fn typed_handle_reaches_the_actor() {
    let link = link().await;

    assert_eq!(link.remote.ask(Add(2)).exchange().await.expect("ask"), 2);
    link.remote.tell(Reset).send().await.expect("tell");
    assert_eq!(link.remote.ask(Add(3)).exchange().await.expect("ask"), 3);
}

#[tokio::test]
async fn erased_handle_binds_the_protocol_messages() {
    let link = link().await;
    let erased = link.remote.erase_type();

    let (answer_sender, answer_receiver) = answer_channel::<Add>();
    erased
        .prepare_send_dynamic(MessageEnvelope::new(Add(4), Some(answer_sender)))
        .expect("the remote binds Add")
        .send()
        .await
        .expect("send");
    assert_eq!(answer_receiver.recv().await, Some(4));

    assert!(
        erased
            .prepare_send_dynamic(MessageEnvelope::new(Unknown, None))
            .is_none()
    );
}

#[tokio::test]
async fn termination_of_the_actor_ends_the_remote() {
    let link = link().await;

    // The serving task holds the only handle to the actor.
    link.serve.abort();
    link.remote.status().wait_for_terminal().await;

    assert!(matches!(
        link.remote.status().termination_reason(),
        Some(TerminationReason::Finished)
    ));
    assert!(matches!(
        link.remote.tell(Reset).send().await,
        Err(ActorChannelSendError::ActorDead)
    ));
}

#[tokio::test]
async fn failed_remote_reports_its_error() {
    let (jobs, _incoming) = mpsc::channel::<Job>(1);
    let (remote, owner) = CounterRemote::bind_owned(Relay { jobs });

    owner.failed(RelayLost).await;

    assert_eq!(remote.status().failed_error(), Some(&RelayLost));
    assert!(matches!(
        remote.tell(Reset).send().await,
        Err(ActorChannelSendError::ActorDead)
    ));
}

#[tokio::test]
async fn unowned_remote_finishes_with_its_last_handle() {
    let (jobs, _incoming) = mpsc::channel::<Job>(1);
    let remote = CounterRemote::bind(Relay { jobs });

    let status = remote.status().clone();
    assert!(status.termination_reason().is_none());

    drop(remote);
    status.wait_for_terminal().await;

    assert!(matches!(
        status.termination_reason(),
        Some(TerminationReason::Finished)
    ));
}

/// A link whose error cannot cross threads.
struct ThreadBound;

impl Remote for ThreadBound {
    type Error = *const ();
    type Frame = ();

    async fn send(&self, _frame: ()) -> ActorChannelSendResult {
        Ok(())
    }

    fn try_send(&self, _frame: ()) -> ActorChannelSendResult {
        Ok(())
    }

    fn blocking_send(&self, _frame: ()) -> ActorChannelSendResult {
        Ok(())
    }
}

impl<M: Message> RemoteMessage<M> for ThreadBound {
    fn encode(&self, _message: M, _answer: Option<AnswerSender<M>>) {}
}

#[tokio::test]
async fn shared_endpoint_erases_into_a_shared_handle() {
    let (jobs, _incoming) = mpsc::channel::<Job>(1);
    let erased = CounterRemote::bind(Relay { jobs }).erase_type_local();

    assert!(erased.into_shared().is_ok());
}

#[tokio::test]
async fn local_endpoint_stays_local() {
    let remote = LocalCounterRemote::bind(ThreadBound);
    remote.tell(Reset).send().await.expect("tell");

    assert!(remote.erase_type_local().into_shared().is_err());
}
