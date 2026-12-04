//! Deferred work: `ActorContext::defer` / `defer_continue` run work without the
//! actor's lock; continuations come back as messages, a graceful stop waits for
//! the work, abort handles cancel it.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use factories::actor::defer::DeferHandle;
use factories::actor::lifecycle::StopReason;
use factories::actor::{Actor, ActorContext, ActorEndpoint};
use factories::message::Message;
use factories::runtime::concurrent_loop::ConcurrentRunLoop;
use factories::runtime::lock::UnguardedLock;
use factories::runtime::sequential_loop::SequentialRunLoop;
use factories::runtime::tokio::TokioRwLock;
use factories::runtime::tokio::TokioTaskSpawner;
use factories::spawn::ActorLauncher;
use tokio::sync::Notify;

/// Event log plus a gate the deferred work waits on.
#[derive(Default)]
pub struct Shared {
    log: Mutex<Vec<String>>,
    gate: Arc<Notify>,
}

impl Shared {
    fn record(&self, event: impl Into<String>) {
        self.log.lock().expect("log mutex").push(event.into());
    }

    fn snapshot(&self) -> Vec<String> {
        self.log.lock().expect("log mutex").clone()
    }
}

/// Poll `cond` until it holds, failing the test after a generous timeout.
async fn eventually(what: &str, mut cond: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while !cond() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for: {what}"));
}

/// The continuation message.
#[derive(Debug, Message)]
struct Loaded(u32);

/// A deferred task's continuation for a task that panics.
#[derive(Debug, Message)]
struct Never;

macro_rules! loader {
    ($name:ident, $($config:tt)*) => {
        use super::*;

        #[derive(Actor)]
        #[actor($($config)*, shared = Shared)]
        pub struct $name {
            pub pending: Option<DeferHandle>,
        }

        #[factories::messages]
        impl $name {
            #[on_start]
            async fn start(&mut self, cx: ActorContext<'_, Self>) {
                // Deferring from the start hook: picked up once the loop runs.
                cx.defer_continue(async { Loaded(0) });
            }

            #[on_stop]
            async fn stop(self, reason: StopReason<'_, Self>, cx: ActorContext<'_, Self>) {
                cx.shared_data().record(match reason {
                    StopReason::Finished => "stop:finished",
                    StopReason::Failed(_) => "stop:failed",
                    StopReason::Panicked(_) => "stop:panicked",
                });
            }

            /// Defer a load that waits on the gate, keeping its handle.
            #[handler]
            pub fn load(&mut self, value: u32, #[context] cx: ActorContext<'_, Self>) {
                let gate = cx.shared_data().gate.clone();
                self.pending = Some(cx.defer_continue(async move {
                    gate.notified().await;
                    Loaded(value)
                }));
                cx.shared_data().record(format!("load:{value}"));
            }

            /// Defer side-effect-only work.
            #[handler]
            pub fn fire(&mut self, #[context] cx: ActorContext<'_, Self>) {
                let gate = cx.shared_data().gate.clone();
                cx.defer(async move { gate.notified().await });
            }

            #[handler]
            pub fn cancel(&mut self) {
                if let Some(pending) = self.pending.take() {
                    pending.abort();
                }
            }

            #[handler]
            pub fn explode(&mut self, #[context] cx: ActorContext<'_, Self>) {
                cx.defer_continue(async {
                    panic!("deferred boom");
                    #[allow(unreachable_code)]
                    Never
                });
            }

            #[handler]
            pub fn ping(&self, #[context] cx: ActorContext<'_, Self>) {
                cx.shared_data().record("ping");
            }

            #[handler]
            pub fn finish(&mut self, #[context] cx: ActorContext<'_, Self>) {
                cx.stop();
                cx.shared_data().record("finish");
            }

            #[handler(message = Loaded)]
            fn loaded(&mut self, #[message] loaded: Loaded, #[context] cx: ActorContext<'_, Self>) {
                cx.shared_data().record(format!("loaded:{}", loaded.0));
            }

            #[handler(message = Never)]
            fn never(&mut self, #[message] _never: Never) {}
        }
    };
}

mod seq_actor {
    loader!(SeqLoader, lock = UnguardedLock<Self>, run_loop = SequentialRunLoop<Self>);
}
mod conc_actor {
    loader!(ConcLoader, lock = TokioRwLock<Self>, run_loop = ConcurrentRunLoop<Self>);
}

/// Generates the scenario suite for one loader actor.
macro_rules! scenarios {
    ($module:ident, $actor_mod:ident :: $actor:ident) => {
        mod $module {
            use super::$actor_mod::$actor;
            use super::*;

            use factories::actor::state::LifecycleState;

            async fn spawn() -> <$actor as ActorEndpoint>::TypedHandle {
                let handle = ActorLauncher::default()
                    .spawn_ready(&TokioTaskSpawner::current(), $actor { pending: None })
                    .await
                    .expect("loader init is infallible");
                // The start hook's deferred continuation.
                let shared = handle.status().shared_data();
                eventually("on_start continuation", || {
                    shared.snapshot().contains(&"loaded:0".to_string())
                })
                .await;
                shared.log.lock().unwrap().clear();
                handle
            }

            #[tokio::test]
            async fn continuation_comes_back_and_lock_is_released_meanwhile() {
                let handle = spawn().await;
                let shared = handle.status().shared_data();

                handle.load(7).await.expect("ask");
                // The deferred work is parked on the gate, yet the actor serves
                // other messages: the handler released the lock.
                handle.ping().await.expect("ask");
                assert_eq!(shared.snapshot(), ["load:7", "ping"]);

                shared.gate.notify_one();
                eventually("continuation", || shared.snapshot().len() == 3).await;
                assert_eq!(shared.snapshot(), ["load:7", "ping", "loaded:7"]);
            }

            #[tokio::test]
            async fn graceful_stop_waits_for_deferred_work() {
                let handle = spawn().await;
                let shared = handle.status().shared_data();

                handle.load(1).await.expect("ask");
                handle.finish().await.expect("ask");

                // Draining: the mailbox is closed, but the deferred work keeps
                // the actor alive.
                tokio::time::sleep(Duration::from_millis(20)).await;
                assert_eq!(
                    handle.status().lifecycle(),
                    LifecycleState::Draining,
                    "still draining"
                );
                assert!(handle.ping().await.is_err(), "mailbox closed by the stop");

                // Its continuation is still delivered - past the closed mailbox -
                // before the stop hook runs.
                shared.gate.notify_one();
                handle.status().wait_for_terminal().await;
                assert_eq!(
                    shared.snapshot(),
                    ["load:1", "finish", "loaded:1", "stop:finished"]
                );
            }

            #[tokio::test]
            async fn dropping_all_handles_waits_for_deferred_work() {
                let handle = spawn().await;
                let state = handle.status().clone();

                handle.fire().await.expect("ask");
                drop(handle);

                tokio::time::sleep(Duration::from_millis(20)).await;
                assert_ne!(
                    state.lifecycle(),
                    LifecycleState::Dead,
                    "deferred work pending"
                );

                state.shared_data().gate.notify_one();
                state.wait_for_terminal().await;
                assert_eq!(state.shared_data().snapshot(), ["stop:finished"]);
            }

            #[tokio::test]
            async fn aborted_work_never_continues_and_does_not_block_stop() {
                let handle = spawn().await;
                let shared = handle.status().shared_data();

                handle.load(2).await.expect("ask");
                handle.cancel().await.expect("ask");
                handle.finish().await.expect("ask");

                // No gate release: the aborted work must not hold the stop.
                handle.status().wait_for_terminal().await;
                assert_eq!(shared.snapshot(), ["load:2", "finish", "stop:finished"]);
            }

            #[tokio::test]
            async fn abort_after_completion_still_suppresses_continuation() {
                let handle = spawn().await;
                let shared = handle.status().shared_data();

                // Released before the work even starts waiting: it completes on
                // its first poll. The abort races the continuation's dispatch;
                // either way `cancel` returning means no `loaded` afterwards.
                shared.gate.notify_one();
                handle.load(3).await.expect("ask");
                handle.cancel().await.expect("ask");
                let after_cancel = shared.snapshot();
                handle.ping().await.expect("ask");

                let log = shared.snapshot();
                assert_eq!(log.last().map(String::as_str), Some("ping"));
                assert_eq!(
                    log.iter().filter(|e| *e == "loaded:3").count(),
                    after_cancel.iter().filter(|e| *e == "loaded:3").count(),
                    "no continuation after the abort"
                );
            }

            #[tokio::test]
            async fn panicking_deferred_work_panics_the_actor() {
                let handle = spawn().await;
                let shared = handle.status().shared_data();

                handle.explode().await.expect("ask");
                handle.status().wait_for_terminal().await;
                assert_eq!(shared.snapshot(), ["stop:panicked"]);
            }
        }
    };
}

scenarios!(sequential, seq_actor::SeqLoader);
scenarios!(concurrent, conc_actor::ConcLoader);
