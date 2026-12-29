//! A stop request always reaches its actor, also through a full mailbox, and keeps its
//! place behind the messages sent before it (issue #338).

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Mutex};
use std::time::Duration;

use rakka_core::{
    actor_future, Actor, ActorAction, ActorContext, ActorFuture, ActorOptions, ActorRef,
    ActorSystem, ActorSystemShutdownConfig, DeadLetterReason, ReplyTo, Routers, TellError,
    TerminationReason,
};
use tokio::sync::{broadcast, mpsc, Semaphore};

const CAPACITY: usize = 2;
const LIMIT: Duration = Duration::from_secs(5);

/// Numbered work: each piece waits at the gate, then is written down.
#[derive(Debug, PartialEq, Eq)]
struct Work(usize);

#[derive(Clone)]
struct Worker {
    entered: mpsc::UnboundedSender<()>,
    gate: Arc<Semaphore>,
    handled: Arc<Mutex<Vec<usize>>>,
}

impl Actor for Worker {
    type Msg = Work;

    fn handle<'a>(
        &'a mut self,
        _ctx: &'a mut ActorContext<Self::Msg>,
        Work(number): Self::Msg,
    ) -> ActorFuture<'a> {
        actor_future(async move {
            let _ = self.entered.send(());
            self.gate.acquire().await.unwrap().forget();
            self.handled.lock().unwrap().push(number);
            Ok(ActorAction::Continue)
        })
    }
}

/// The outside of a [`Worker`]: opens its gate and reads what it handled.
struct Outside {
    entered: mpsc::UnboundedReceiver<()>,
    gate: Arc<Semaphore>,
    handled: Arc<Mutex<Vec<usize>>>,
}

impl Outside {
    fn handled(&self) -> Vec<usize> {
        self.handled.lock().unwrap().clone()
    }

    /// Leaves the worker at the gate with `Work(0)`.
    async fn block(&mut self, actor: &ActorRef<Work>) {
        actor.tell(Work(0)).unwrap();
        tokio::time::timeout(LIMIT, self.entered.recv())
            .await
            .expect("the worker takes its first message")
            .unwrap();
    }

    /// Leaves the worker at the gate with `Work(0)`, and its mailbox full behind it.
    async fn fill(&mut self, actor: &ActorRef<Work>) {
        self.block(actor).await;
        for number in 1..=CAPACITY {
            actor.tell(Work(number)).unwrap();
        }
        assert_eq!(actor.offer(Work(99)), Err(TellError::Full(Work(99))));
    }

    fn open(&self) {
        self.gate.add_permits(100);
    }
}

fn worker() -> (Worker, Outside) {
    let (entered, entered_receiver) = mpsc::unbounded_channel();
    let gate = Arc::new(Semaphore::new(0));
    let handled = Arc::new(Mutex::new(Vec::new()));
    let worker = Worker {
        entered,
        gate: gate.clone(),
        handled: handled.clone(),
    };
    let outside = Outside {
        entered: entered_receiver,
        gate,
        handled,
    };
    (worker, outside)
}

fn places(capacity: usize) -> ActorOptions {
    ActorOptions::default().with_mailbox_capacity(capacity)
}

fn spawn_worker(system: &ActorSystem, capacity: usize) -> (ActorRef<Work>, Outside) {
    let (worker, outside) = worker();
    let actor = system
        .spawn_actor_with_options("worker", move || worker.clone(), places(capacity))
        .unwrap();
    (actor, outside)
}

async fn ended(actor: &ActorRef<Work>) -> TerminationReason {
    tokio::time::timeout(LIMIT, actor.when_terminated())
        .await
        .expect("the stop reached the actor")
        .reason
}

fn dead_letters(receiver: &mut broadcast::Receiver<rakka_core::DeadLetter>) -> usize {
    let mut count = 0;
    while let Ok(letter) = receiver.try_recv() {
        assert_eq!(letter.reason, DeadLetterReason::MailboxClosed);
        count += 1;
    }
    count
}

#[tokio::test]
async fn a_stop_reaches_an_actor_whose_mailbox_is_full() {
    let system = ActorSystem::new("full-mailbox-stop");
    let (actor, mut outside) = spawn_worker(&system, CAPACITY);
    outside.fill(&actor).await;
    let mut letters = system.subscribe_dead_letters();

    assert_eq!(actor.stop(), Ok(()));
    outside.open();

    assert_eq!(ended(&actor).await, TerminationReason::Stopped);
    assert_eq!(outside.handled(), [0, 1, 2], "what was queued comes first");
    assert_eq!(dead_letters(&mut letters), 0);
}

#[tokio::test]
async fn a_system_with_a_full_mailbox_terminates() {
    let system = ActorSystem::builder("full-mailbox-terminate")
        .with_shutdown_config(ActorSystemShutdownConfig::new(Duration::from_secs(2)))
        .build()
        .await
        .unwrap();
    let (actor, mut outside) = spawn_worker(&system, CAPACITY);
    outside.fill(&actor).await;
    // Actors are stopped in the order they started, so once this idle one has ended,
    // the full one has been sent its stop.
    let later = system.spawn_actor("later", worker().0).unwrap();

    let terminate = tokio::spawn({
        let system = system.clone();
        async move { system.terminate().await }
    });
    assert_eq!(ended(&later).await, TerminationReason::Stopped);
    outside.open();

    terminate.await.unwrap().expect("the system terminates");
    assert_eq!(outside.handled(), [0, 1, 2]);
}

enum ParentMessage {
    Child(ReplyTo<ActorRef<Work>>),
}

struct Parent {
    child: Worker,
}

impl Actor for Parent {
    type Msg = ParentMessage;

    fn handle<'a>(
        &'a mut self,
        ctx: &'a mut ActorContext<Self::Msg>,
        ParentMessage::Child(reply_to): Self::Msg,
    ) -> ActorFuture<'a> {
        let child = self.child.clone();
        actor_future(async move {
            let child = ctx.spawn_with_options("child", move || child.clone(), places(CAPACITY))?;
            let _ = reply_to.reply(child);
            Ok(ActorAction::Continue)
        })
    }
}

#[tokio::test]
async fn a_child_with_a_full_mailbox_ends_after_its_parent() {
    let system = ActorSystem::new("full-mailbox-child");
    let (child, mut outside) = worker();
    let parent = system.spawn_actor("parent", Parent { child }).unwrap();
    let child = parent.ask(ParentMessage::Child, LIMIT).await.unwrap();
    outside.fill(&child).await;

    parent.stop().unwrap();
    tokio::time::timeout(LIMIT, parent.when_terminated())
        .await
        .expect("the parent ends");
    outside.open();

    assert_eq!(ended(&child).await, TerminationReason::Stopped);
    assert_eq!(outside.handled(), [0, 1, 2]);
}

#[tokio::test]
async fn a_message_sent_after_a_stop_is_a_dead_letter() {
    let system = ActorSystem::new("after-stop");
    let (actor, mut outside) = spawn_worker(&system, 3);
    outside.block(&actor).await;
    let mut letters = system.subscribe_dead_letters();

    actor.tell(Work(1)).unwrap();
    actor.stop().unwrap();
    actor.tell(Work(2)).unwrap();
    outside.open();

    assert_eq!(ended(&actor).await, TerminationReason::Stopped);
    assert_eq!(outside.handled(), [0, 1]);
    assert_eq!(dead_letters(&mut letters), 1);
}

#[tokio::test]
async fn a_stop_takes_no_place_from_messages_and_adds_no_depth() {
    let system = ActorSystem::new("stop-place");
    let (actor, mut outside) = spawn_worker(&system, CAPACITY);
    outside.block(&actor).await;

    actor.stop().unwrap();
    actor.stop().unwrap();
    assert_eq!(actor.mailbox_depth(), 0, "no message waits");
    for number in 1..=CAPACITY {
        actor.tell(Work(number)).unwrap();
    }
    assert_eq!(actor.offer(Work(99)), Err(TellError::Full(Work(99))));
    assert_eq!(actor.mailbox_depth(), CAPACITY);
    outside.open();

    assert_eq!(ended(&actor).await, TerminationReason::Stopped);
    assert_eq!(outside.handled(), [0]);
}

#[tokio::test]
async fn a_pool_with_full_mailboxes_stops() {
    let system = ActorSystem::new("full-mailbox-pool");
    let (worker, mut outside) = worker();
    let pool = Routers::pool("pool", 2, move || worker.clone())
        .with_options(places(CAPACITY))
        .spawn(&system)
        .unwrap();
    let routees = pool.routees();
    for routee in &routees {
        outside.fill(routee).await;
    }

    pool.stop_routees();
    outside.open();

    for routee in &routees {
        assert_eq!(ended(routee).await, TerminationReason::Stopped);
    }
    assert_eq!(outside.handled().len(), 2 * (CAPACITY + 1));
}

/// Counts the messages it handles.
struct Counter(Arc<AtomicUsize>);

impl Actor for Counter {
    type Msg = ();

    fn handle<'a>(
        &'a mut self,
        _ctx: &'a mut ActorContext<Self::Msg>,
        _msg: Self::Msg,
    ) -> ActorFuture<'a> {
        self.0.fetch_add(1, Ordering::SeqCst);
        actor_future(async { Ok(ActorAction::Continue) })
    }
}

/// Whoever asked first, the stop is in the mailbox once any request has returned: no
/// message sent after that is handled. Four threads stop the same actor at once, each
/// then sends to it. A stop sent after its lock was released let through about one
/// message in 1,000 actors.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_message_sent_after_a_repeated_stop_is_never_handled() {
    const THREADS: usize = 4;
    let system = ActorSystem::new("repeated-stop");
    let handled = Arc::new(AtomicUsize::new(0));
    let actors = (0..20_000)
        .map(|_index| system.spawn_anonymous(Counter(handled.clone())).unwrap())
        .collect::<Arc<[_]>>();
    let together = Arc::new(Barrier::new(THREADS));
    let threads = (0..THREADS)
        .map(|_thread| {
            let (actors, together) = (actors.clone(), together.clone());
            std::thread::spawn(move || {
                for actor in actors.iter() {
                    // No panic between two waits: it would leave the others waiting.
                    together.wait();
                    let _ = actor.stop();
                    let _ = actor.tell(());
                }
            })
        })
        .collect::<Vec<_>>();
    for thread in threads {
        thread.join().unwrap();
    }
    for actor in actors.iter() {
        tokio::time::timeout(LIMIT, actor.when_terminated())
            .await
            .expect("the actor ends");
    }

    assert_eq!(handled.load(Ordering::SeqCst), 0);
}

/// Ends itself on its first message.
struct EndsItself;

impl Actor for EndsItself {
    type Msg = ();

    fn handle<'a>(
        &'a mut self,
        _ctx: &'a mut ActorContext<Self::Msg>,
        _msg: Self::Msg,
    ) -> ActorFuture<'a> {
        actor_future(async { Ok(ActorAction::Stop) })
    }
}

/// The place kept for the stop must not keep the mailbox of an ending actor open,
/// whether the stop is sent before, while or after the actor closes it, or never.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_actor_stopped_while_it_ends_itself_still_ends() {
    let system = ActorSystem::new("stop-while-ending");
    for index in 0..2_000 {
        let started = std::time::Instant::now();
        let actor = system
            .spawn_actor_with_options(format!("ends-{index}"), || EndsItself, places(1))
            .unwrap();
        let stopper = (index % 2 == 0).then(|| {
            let actor = actor.clone();
            std::thread::spawn(move || {
                while !actor.is_terminated() && started.elapsed() < LIMIT {
                    actor.stop().unwrap();
                }
            })
        });
        let _ = actor.tell(());
        tokio::time::timeout(LIMIT, actor.when_terminated())
            .await
            .expect("the actor ends");
        if let Some(stopper) = stopper {
            stopper.join().unwrap();
        }
    }
}
