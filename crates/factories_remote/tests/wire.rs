// A byte-format transport over `factories_remote`: two "processes" exchange
// frames over a pair of bounded pipes. One connection carries several remote
// actors, parks the answer senders of asks until their replies arrive, and
// mirrors remote termination and its own loss into the remote handles.

use core::pin::Pin;
use factories_actor::actor::channel::{
    ActorChannelSendError, ActorChannelSendResult, ActorChannelSendable,
};
use factories_actor::actor::dispatch::StaticDispatcher;
use factories_actor::actor::event::DefaultMailboxDriver;
use factories_actor::actor::handle::{ActorHandle, AskError, TypedActorHandle};
use factories_actor::actor::lifecycle::{TerminationKind, TerminationReason};
use factories_actor::actor::rtti::ActorRtti;
use factories_actor::actor::supervision::Terminated;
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
use factories_remote::{
    Remote, RemoteMessage, RemoteMessageVisitor, RemoteOwner, declare_remote_endpoint,
};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::mpsc;

// -- Wire format ----------------------------------------------------------------
//
// Request:  [target: u32][call: u64][tag: u8][payload]   call 0 is a tell
// Response: [REPLY][call: u64][payload]
//           [NO_REPLY][call: u64]
//           [TERMINATED][target: u32]

const REPLY: u8 = 0;
const NO_REPLY: u8 = 1;
const TERMINATED: u8 = 2;

trait Wire: Sized {
    fn encode(&self, out: &mut Vec<u8>);

    fn decode(bytes: &[u8]) -> Option<Self>;
}

impl Wire for u32 {
    fn encode(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.to_le_bytes());
    }

    fn decode(bytes: &[u8]) -> Option<Self> {
        Some(u32::from_le_bytes(bytes.try_into().ok()?))
    }
}

impl Wire for () {
    fn encode(&self, _out: &mut Vec<u8>) {}

    fn decode(bytes: &[u8]) -> Option<Self> {
        bytes.is_empty().then_some(())
    }
}

trait WireMessage: Message<Answer: Wire + Send> + Wire + Send {
    const TAG: u8;
}

#[derive(Debug)]
struct Add(u32);
declare_message!(Add, u32);

impl Wire for Add {
    fn encode(&self, out: &mut Vec<u8>) {
        self.0.encode(out);
    }

    fn decode(bytes: &[u8]) -> Option<Self> {
        u32::decode(bytes).map(Add)
    }
}

impl WireMessage for Add {
    const TAG: u8 = 1;
}

#[derive(Debug)]
struct Reset;
declare_message!(Reset, ());

impl Wire for Reset {
    fn encode(&self, _out: &mut Vec<u8>) {}

    fn decode(bytes: &[u8]) -> Option<Self> {
        bytes.is_empty().then_some(Reset)
    }
}

impl WireMessage for Reset {
    const TAG: u8 = 2;
}

/// A message the remote side has no handler for.
#[derive(Debug)]
struct Unknown;
declare_message!(Unknown, ());

// -- Server side: an ordinary actor and its ingress --------------------------------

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
    type DispatchContext = <SequentialRunLoop<Counter> as ActorRunLoop<Self>>::DispatchContext;
    type Work = <SequentialRunLoop<Counter> as ActorRunLoop<Self>>::WorkConverter;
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

/// Decodes a request payload and delivers it to a counter. Resolves to
/// `false` if the message was not enqueued.
type Receive = for<'a> fn(
    &'a TypedActorHandle<Counter>,
    u64,
    &'a [u8],
    &'a mpsc::Sender<Vec<u8>>,
) -> Pin<Box<dyn Future<Output = bool> + Send + 'a>>;

/// The messages a counter can receive from the wire, by tag.
#[derive(Default)]
struct Table {
    entries: HashMap<u8, Receive>,
}

impl<M: WireMessage> RemoteMessageVisitor<M> for Table
where
    Counter: MessageReceiver<M>,
{
    fn visit(&mut self) {
        self.entries.insert(M::TAG, receive::<M>);
    }
}

struct Server {
    table: Table,
    actors: Mutex<HashMap<u32, TypedActorHandle<Counter>>>,
}

impl Server {
    fn new() -> Self {
        let mut table = Table::default();
        CounterRemote::visit_messages(&mut table);

        Self {
            table,
            actors: Mutex::default(),
        }
    }

    /// Spawns a counter, exports it as `target` and reports its termination
    /// to the client.
    async fn export(&self, target: u32, responses: &mpsc::Sender<Vec<u8>>) {
        let handle = ActorLauncher::default()
            .spawn_ready(&TokioTaskSpawner::current(), Counter { count: 0 })
            .await
            .expect("counter init is infallible");

        let status = handle.status().clone();
        // Weak, so a waiting report does not keep the connection open.
        let responses = responses.downgrade();
        tokio::spawn(async move {
            status.wait_for_terminal().await;

            let mut frame = vec![TERMINATED];
            target.encode(&mut frame);
            if let Some(responses) = responses.upgrade() {
                let _ = responses.send(frame).await;
            }
        });

        self.actors.lock().unwrap().insert(target, handle);
    }

    fn stop(&self, target: u32) {
        self.actors.lock().unwrap().remove(&target);
    }

    async fn serve(
        self: Arc<Self>,
        mut requests: mpsc::Receiver<Vec<u8>>,
        responses: mpsc::Sender<Vec<u8>>,
    ) {
        while let Some(frame) = requests.recv().await {
            let target = u32::from_le_bytes(frame[0..4].try_into().unwrap());
            let call = u64::from_le_bytes(frame[4..12].try_into().unwrap());
            let tag = frame[12];
            let payload = &frame[13..];

            let handle = self.actors.lock().unwrap().get(&target).cloned();

            let delivered = match (handle, self.table.entries.get(&tag)) {
                (Some(handle), Some(receive)) => receive(&handle, call, payload, &responses).await,
                _ => false,
            };

            if !delivered && call != 0 {
                let _ = responses.send(no_reply(call)).await;
            }
        }
    }
}

fn no_reply(call: u64) -> Vec<u8> {
    let mut frame = vec![NO_REPLY];
    frame.extend_from_slice(&call.to_le_bytes());
    frame
}

fn receive<'a, M: WireMessage>(
    handle: &'a TypedActorHandle<Counter>,
    call: u64,
    payload: &'a [u8],
    responses: &'a mpsc::Sender<Vec<u8>>,
) -> Pin<Box<dyn Future<Output = bool> + Send + 'a>>
where
    Counter: MessageReceiver<M>,
{
    Box::pin(async move {
        let Some(message) = M::decode(payload) else {
            return false;
        };

        if call == 0 {
            return handle.tell(message).send().await.is_ok();
        }

        let (answer_sender, answer_receiver) = answer_channel::<M>();
        if handle
            .prepare_send(message, Some(answer_sender))
            .send()
            .await
            .is_err()
        {
            return false;
        }

        // The message is enqueued in wire order. Only the answer is awaited
        // off the ingress path.
        let responses = responses.clone();
        tokio::spawn(async move {
            let frame = match answer_receiver.recv().await {
                Some(answer) => {
                    let mut frame = vec![REPLY];
                    frame.extend_from_slice(&call.to_le_bytes());
                    answer.encode(&mut frame);
                    frame
                }
                None => no_reply(call),
            };
            let _ = responses.send(frame).await;
        });

        true
    })
}

// -- Client side: one connection, many remote actors ----- ---------------------------

type ReplyFn = Box<dyn FnOnce(&[u8]) + Send>;

#[derive(Debug, PartialEq, Eq)]
struct ConnectionLost;

struct Connection {
    requests: mpsc::Sender<Vec<u8>>,
    pending: Mutex<HashMap<u64, ReplyFn>>,
    next_call: AtomicU64,
    remotes: Mutex<HashMap<u32, RemoteOwner<CounterRemote<WireLink>>>>,
}

impl Connection {
    fn connect(
        requests: mpsc::Sender<Vec<u8>>,
        mut responses: mpsc::Receiver<Vec<u8>>,
    ) -> Arc<Self> {
        let connection = Arc::new(Self {
            requests,
            pending: Mutex::default(),
            next_call: AtomicU64::new(1),
            remotes: Mutex::default(),
        });

        let reader = Arc::downgrade(&connection);
        tokio::spawn(async move {
            while let Some(frame) = responses.recv().await {
                let Some(connection) = reader.upgrade() else {
                    return;
                };
                connection.receive(&frame).await;
            }

            if let Some(connection) = reader.upgrade() {
                connection.lose().await;
            }
        });

        connection
    }

    async fn receive(&self, frame: &[u8]) {
        match frame[0] {
            REPLY => {
                let call = u64::from_le_bytes(frame[1..9].try_into().unwrap());
                let reply = self.pending.lock().unwrap().remove(&call);

                if let Some(reply) = reply {
                    reply(&frame[9..]);
                }
            }
            NO_REPLY => {
                let call = u64::from_le_bytes(frame[1..9].try_into().unwrap());
                self.pending.lock().unwrap().remove(&call);
            }
            TERMINATED => {
                let target = u32::from_le_bytes(frame[1..5].try_into().unwrap());
                let owner = self.remotes.lock().unwrap().remove(&target);

                if let Some(owner) = owner {
                    owner.finished().await;
                }
            }
            _ => {}
        }
    }

    async fn lose(&self) {
        let remotes = core::mem::take(&mut *self.remotes.lock().unwrap());
        for (_, owner) in remotes {
            owner.failed(ConnectionLost).await;
        }

        self.pending.lock().unwrap().clear();
    }

    /// Creates a handle to the remote actor exported as `target`.
    fn remote(self: &Arc<Self>, target: u32) -> TypedActorHandle<CounterRemote<WireLink>> {
        let (handle, owner) = CounterRemote::bind_owned(WireLink {
            connection: self.clone(),
            target,
        });
        self.remotes.lock().unwrap().insert(target, owner);

        handle
    }
}

// -- The endpoint and the transport's link ------------------------------------------

declare_remote_endpoint!(CounterRemote, shared, [Add, Reset]);

/// An encoded request and, for an ask, the call to park until its reply.
struct Frame {
    bytes: Vec<u8>,
    reply: Option<(u64, ReplyFn)>,
}

/// One remote actor on a connection.
struct WireLink {
    connection: Arc<Connection>,
    target: u32,
}

impl Remote for WireLink {
    type Error = ConnectionLost;
    type Frame = Frame;

    async fn send(&self, frame: Frame) -> ActorChannelSendResult {
        let permit = self
            .connection
            .requests
            .reserve()
            .await
            .map_err(|_| ActorChannelSendError::ActorDead)?;

        if let Some((call, reply)) = frame.reply {
            self.connection.pending.lock().unwrap().insert(call, reply);
        }
        permit.send(frame.bytes);

        Ok(())
    }

    fn try_send(&self, frame: Frame) -> ActorChannelSendResult {
        let permit = self
            .connection
            .requests
            .try_reserve()
            .map_err(|error| match error {
                mpsc::error::TrySendError::Full(()) => ActorChannelSendError::MailboxFull,
                mpsc::error::TrySendError::Closed(()) => ActorChannelSendError::ActorDead,
            })?;

        if let Some((call, reply)) = frame.reply {
            self.connection.pending.lock().unwrap().insert(call, reply);
        }
        permit.send(frame.bytes);

        Ok(())
    }

    fn blocking_send(&self, frame: Frame) -> ActorChannelSendResult {
        let call = frame.reply.map(|(call, reply)| {
            self.connection.pending.lock().unwrap().insert(call, reply);
            call
        });

        self.connection
            .requests
            .blocking_send(frame.bytes)
            .map_err(|_| {
                if let Some(call) = call {
                    self.connection.pending.lock().unwrap().remove(&call);
                }
                ActorChannelSendError::ActorDead
            })
    }
}

impl<M: WireMessage> RemoteMessage<M> for WireLink {
    fn encode(&self, message: M, answer: Option<AnswerSender<M>>) -> Frame {
        let reply = answer.map(|answer| {
            let call = self.connection.next_call.fetch_add(1, Ordering::Relaxed);
            let reply: ReplyFn = Box::new(move |bytes| {
                if let Some(value) = <M::Answer as Wire>::decode(bytes) {
                    let _ = answer.send(value);
                }
            });

            (call, reply)
        });

        let mut bytes = Vec::new();
        self.target.encode(&mut bytes);
        bytes.extend_from_slice(&reply.as_ref().map_or(0, |(call, _)| *call).to_le_bytes());
        bytes.push(M::TAG);
        message.encode(&mut bytes);

        Frame { bytes, reply }
    }
}

// -- A local watcher ----------------------------------------------------------------

#[derive(Default, Clone)]
struct DeathLog(Arc<Mutex<Vec<(u64, TerminationKind)>>>);

struct Supervisor;

declare_actor_rtti!(SUPERVISOR_RTTI, Supervisor);

// SAFETY: The RTTI is declared for exactly this type.
unsafe impl ActorEndpoint for Supervisor {
    const RTTI: &'static ActorRtti = SUPERVISOR_RTTI;

    type Channel = TokioMpscActorChannel;
    type Error = core::convert::Infallible;
    type RuntimeBinder = StaticOnlyBinder;
    type TypedHandle = TypedActorHandle<Self>;
    type SharedData = DeathLog;
    type DispatchContext = <SequentialRunLoop<Supervisor> as ActorRunLoop<Self>>::DispatchContext;
    type Work = <SequentialRunLoop<Supervisor> as ActorRunLoop<Self>>::WorkConverter;
}

impl Actor for Supervisor {
    type LockStrategy = UnguardedLock<Supervisor>;
    type RunLoop = SequentialRunLoop<Supervisor>;
    type EventDriver = DefaultMailboxDriver;
}

impl MessageHandler<Terminated> for Supervisor {
    type AccessMode = lock::Exclusive;
}

impl MessageReceiver<Terminated> for Supervisor {
    const DISPATCHER: StaticDispatcher<Supervisor, Terminated> =
        declare_static_async_dispatcher!(Supervisor, Terminated, |ctx| async move {
            let actor_cx = ctx.actor_context();
            let (_guard, message, _) = ctx.into_parts();
            actor_cx
                .shared_data()
                .0
                .lock()
                .unwrap()
                .push((message.tag(), message.kind()));
        });
}

#[derive(Debug)]
struct GetDeaths;
declare_message!(GetDeaths, Vec<(u64, TerminationKind)>);

impl MessageHandler<GetDeaths> for Supervisor {
    type AccessMode = lock::Exclusive;
}

impl MessageReceiver<GetDeaths> for Supervisor {
    const DISPATCHER: StaticDispatcher<Supervisor, GetDeaths> =
        declare_static_async_dispatcher!(Supervisor, GetDeaths, |ctx| async move {
            let actor_cx = ctx.actor_context();
            let (_guard, _message, answer) = ctx.into_parts();

            if let Some(answer) = answer {
                let _ = answer.send(actor_cx.shared_data().0.lock().unwrap().clone());
            }
        });
}

// -- Tests ---------------------------------------------------------------------------

struct Link {
    server: Arc<Server>,
    connection: Arc<Connection>,
    serve: tokio::task::JoinHandle<()>,
}

/// Connects a client to a server exporting counters 1 and 2.
async fn link() -> Link {
    let (request_tx, request_rx) = mpsc::channel(8);
    let (response_tx, response_rx) = mpsc::channel(8);

    let server = Arc::new(Server::new());
    server.export(1, &response_tx).await;
    server.export(2, &response_tx).await;

    let serve = tokio::spawn(server.clone().serve(request_rx, response_tx));
    let connection = Connection::connect(request_tx, response_rx);

    Link {
        server,
        connection,
        serve,
    }
}

#[tokio::test]
async fn typed_handles_share_one_connection() {
    let link = link().await;
    let first = link.connection.remote(1);
    let second = link.connection.remote(2);

    assert_eq!(first.ask(Add(2)).exchange().await.expect("ask"), 2);
    assert_eq!(first.ask(Add(3)).exchange().await.expect("ask"), 5);
    assert_eq!(second.ask(Add(1)).exchange().await.expect("ask"), 1);

    first.tell(Reset).send().await.expect("tell");
    assert_eq!(first.ask(Add(1)).exchange().await.expect("ask"), 1);
}

#[tokio::test]
async fn erased_handle_dispatches_dynamically() {
    let link = link().await;
    let erased = link.connection.remote(1).erase_type();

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
    assert!(erased.downcast::<CounterRemote<WireLink>>().is_some());
    assert!(erased.downcast::<Counter>().is_none());
}

#[tokio::test]
async fn remote_termination_reaches_status_and_watchers() {
    let link = link().await;
    let remote = link.connection.remote(2);

    let watcher = ActorLauncher::default()
        .spawn_ready(&TokioTaskSpawner::current(), Supervisor)
        .await
        .expect("supervisor init is infallible");
    watcher.watch(&remote, 7);

    link.server.stop(2);
    remote.status().wait_for_terminal().await;

    assert!(matches!(
        remote.status().termination_reason(),
        Some(TerminationReason::Finished)
    ));
    assert_eq!(
        watcher.ask(GetDeaths).exchange().await.expect("ask"),
        vec![(7, TerminationKind::Finished)]
    );
    assert!(matches!(
        remote.tell(Reset).send().await,
        Err(ActorChannelSendError::ActorDead)
    ));

    // The other identity on the same connection is unaffected.
    let other = link.connection.remote(1);
    assert_eq!(other.ask(Add(1)).exchange().await.expect("ask"), 1);
}

#[tokio::test]
async fn connection_loss_fails_every_remote() {
    let link = link().await;
    let first = link.connection.remote(1);
    let second = link.connection.remote(2);

    link.serve.abort();
    first.status().wait_for_terminal().await;
    second.status().wait_for_terminal().await;

    assert_eq!(first.status().failed_error(), Some(&ConnectionLost));
    assert_eq!(second.status().failed_error(), Some(&ConnectionLost));
    assert!(matches!(
        first.ask(Add(1)).exchange().await,
        Err(AskError::SendFailed(ActorChannelSendError::ActorDead))
    ));
}
