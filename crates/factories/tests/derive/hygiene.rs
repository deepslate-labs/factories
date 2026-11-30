//! Macro hygiene: the locals the generated dispatch binds (`guard`, `ctx`,
//! `answer`, `message`, `envelope`, `actor_context`, `result`, `error`) must
//! not collide with handler parameters - a field named like one of them has to
//! reach the handler as itself.

use factories::actor::Actor;
use factories::message::Message;
use factories::runtime::lock::UnguardedLock;
use factories::runtime::sequential_loop::SequentialRunLoop;
use factories::runtime::tokio::TokioTaskSpawner;
use factories::spawn::ActorLauncher;

#[derive(Debug, Clone, PartialEq, Eq)]
struct Oops;

/// A message decomposed with `#[handler(message = ...)]`, its fields named
/// like the generated locals.
#[derive(Debug, Message)]
#[message(answer = (u32, u32))]
struct Named {
    answer: u32,
    message: u32,
}

#[derive(Actor)]
#[actor(error = Oops, lock = UnguardedLock<Self>, run_loop = SequentialRunLoop<Self>)]
struct Shadowed;

#[factories::messages]
impl Shadowed {
    /// The generated locals as fields of the generated message.
    #[handler]
    fn parts(
        &self,
        answer: Result<(), u32>,
        message: u32,
        envelope: u32,
        actor_context: u32,
    ) -> u32 {
        answer.unwrap_err() + message + envelope + actor_context
    }

    #[handler]
    fn plumbing(&self, guard: u32, ctx: u32, result: u32, error: u32) -> u32 {
        guard + ctx + result + error
    }

    /// The `die_on_err` paths bind `result` / `error` / `actor_context` too.
    #[handler(die_on_err)]
    fn forward(&self, result: u32, error: u32, actor_context: u32) -> Result<u32, Oops> {
        Ok(result + error + actor_context)
    }

    #[handler(die_on_err = consume)]
    fn consume(&self, result: u32, error: u32, actor_context: u32) -> Result<u32, Oops> {
        Ok(result + error + actor_context)
    }

    #[handler(message = Named)]
    fn named(&self, answer: u32, message: u32) -> (u32, u32) {
        (answer, message)
    }
}

#[tokio::test]
async fn fields_named_like_generated_locals_reach_the_handler() {
    let handle = ActorLauncher::default()
        .spawn_ready(&TokioTaskSpawner::current(), Shadowed)
        .await
        .expect("infallible init");

    assert_eq!(handle.parts(Err(1), 2, 4, 8).await.expect("ask"), 15);
    assert_eq!(handle.plumbing(1, 2, 4, 8).await.expect("ask"), 15);
    assert_eq!(handle.forward(1, 2, 4).await.expect("ask"), Ok(7));
    assert_eq!(handle.consume(1, 2, 4).await.expect("ask"), 7);
    assert_eq!(
        handle
            .named(Named {
                answer: 1,
                message: 2
            })
            .await
            .expect("ask"),
        (1, 2)
    );
}
