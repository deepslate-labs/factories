//! The remote endpoint `#[protocol]` declares: `<Trait>Remote`, an actor
//! reached through a transport's link, usable wherever the protocol is.

#![cfg(all(
    feature = "remote",
    feature = "derive",
    feature = "dynamic-dispatch",
    feature = "tokio-runtime",
    feature = "tokio-lock",
    feature = "tokio-answer"
))]

use core::pin::Pin;
use factories::actor::channel::{
    ActorChannelSendError, ActorChannelSendResult, ActorChannelSendable,
};
use factories::actor::handle::{ActorHandle, TypedActorHandle};
use factories::actor::{Actor, MessageReceiver};
use factories::message::Message;
use factories::message::channel::AnswerSender;
use factories::protocol;
use factories::remote::{Remote, RemoteMessage};
use factories::runtime::tokio::TokioTaskSpawner;
use factories::spawn::ActorLauncher;

#[derive(Actor)]
struct Calc {
    value: u32,
}

#[factories::messages]
impl Calc {
    #[handler]
    fn add(&mut self, amount: u32) {
        self.value += amount;
    }

    #[handler]
    fn total(&mut self) -> u32 {
        self.value
    }
}

#[protocol]
trait Counting {
    fn add(&self, msg: Add);
    fn total(&self, msg: Total);
}

/// A message on its way to the actor: delivers itself.
type Job = Box<
    dyn FnOnce(
            TypedActorHandle<Calc>,
        ) -> Pin<Box<dyn Future<Output = ActorChannelSendResult> + Send>>
        + Send,
>;

/// A link that delivers every message straight to a local actor.
struct Forward {
    target: TypedActorHandle<Calc>,
}

impl Remote for Forward {
    type Error = core::convert::Infallible;
    type Frame = Job;

    async fn send(&self, job: Job) -> ActorChannelSendResult {
        job(self.target.clone()).await
    }

    fn try_send(&self, _job: Job) -> ActorChannelSendResult {
        Err(ActorChannelSendError::Unroutable)
    }

    fn blocking_send(&self, _job: Job) -> ActorChannelSendResult {
        Err(ActorChannelSendError::Unroutable)
    }
}

impl<M> RemoteMessage<M> for Forward
where
    M: Message + Send,
    M::Answer: Send,
    Calc: MessageReceiver<M>,
{
    fn encode(&self, message: M, answer: Option<AnswerSender<M>>) -> Job {
        Box::new(move |target| {
            Box::pin(async move { target.prepare_send(message, answer).send().await })
        })
    }
}

async fn remote_calc(value: u32) -> TypedActorHandle<CountingRemote<Forward>> {
    let handle: CalcHandle = ActorLauncher::default()
        .spawn_ready(&TokioTaskSpawner::current(), Calc { value })
        .await
        .expect("calc init is infallible");

    CountingRemote::bind(Forward {
        target: handle.into(),
    })
}

#[tokio::test]
async fn remote_endpoint_satisfies_the_protocol() {
    async fn drive(counter: impl Counting) -> u32 {
        counter.add(Add { amount: 5 }).tell().await.expect("tell");
        counter.total(Total).await.expect("ask")
    }

    assert_eq!(drive(remote_calc(10).await).await, 15);
}

#[tokio::test]
async fn remote_endpoint_erases_into_the_protocol_handle() {
    let counter: CountingHandle = remote_calc(100).await.into();

    counter.add(Add { amount: 1 }).tell().await.expect("tell");
    assert_eq!(counter.total(Total).ask().await.expect("ask"), 101);
}

#[tokio::test]
async fn remote_endpoint_binds_from_an_erased_handle() {
    let erased = remote_calc(7).await.erase_type();
    assert!(erased.downcast::<CountingRemote<Forward>>().is_some());

    let counter = CountingHandle::try_bind(erased).expect("the remote binds the protocol");
    assert_eq!(counter.total(Total).ask().await.expect("ask"), 7);
}
