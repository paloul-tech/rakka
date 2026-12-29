//! How an actor ends: panics anywhere in its code end it or go to its supervision,
//! and the actor system forgets it (issues #332 and #333).

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use rakka_core::{
    actor_fn, actor_future, Actor, ActorAction, ActorContext, ActorFailure, ActorFuture,
    ActorOptions, ActorRef, ActorSystem, ActorSystemShutdownConfig, ActorTerminated,
    DeadLetterReason, InMemoryMetricsRecorder, MetricAttributes, MetricsRecorder, RakkaError,
    ReplyTo, SupervisionStrategy, TerminationReason, METRIC_ACTOR_MAILBOX_DEPTH,
};
use tokio::sync::mpsc;

const BACKOFF: SupervisionStrategy = SupervisionStrategy::RestartWithBackoff {
    min_backoff: Duration::from_millis(1),
    max_backoff: Duration::from_millis(1),
    max_restarts: 3,
};
const PANICKED: TerminationReason = TerminationReason::Failed(ActorFailure::Panic);

/// Where a [`Fragile`] actor panics.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Spot {
    Nowhere,
    Started,
    Handle,
    Restarted,
    Stopped,
    /// In the factory, for the first instance.
    FirstFactory,
    /// In the factory, for the second instance.
    SecondFactory,
    /// As the first instance is dropped for the second.
    Drop,
}

/// Whether a hook panics before it returns its future or inside it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum When {
    Before,
    Inside,
}

#[derive(Debug)]
enum FragileMessage {
    Panic,
    Fail,
    Instance(ReplyTo<usize>),
}

struct Fragile {
    instance: usize,
    spot: Spot,
    when: When,
}

impl Fragile {
    fn hook<'a>(&self, spot: Spot, action: ActorAction) -> ActorFuture<'a> {
        let panics = self.spot == spot;
        if panics && self.when == When::Before {
            panic!("{spot:?}, before the future");
        }
        actor_future(async move {
            assert!(!panics, "{spot:?}, inside the future");
            Ok(action)
        })
    }
}

impl Actor for Fragile {
    type Msg = FragileMessage;

    fn started<'a>(&'a mut self, _ctx: &'a mut ActorContext<Self::Msg>) -> ActorFuture<'a> {
        self.hook(Spot::Started, ActorAction::Continue)
    }

    fn handle<'a>(
        &'a mut self,
        _ctx: &'a mut ActorContext<Self::Msg>,
        msg: Self::Msg,
    ) -> ActorFuture<'a> {
        match msg {
            FragileMessage::Panic => self.hook(Spot::Handle, ActorAction::Continue),
            FragileMessage::Fail => {
                actor_future(async { Err(RakkaError::core("boom", "actor failed")) })
            }
            FragileMessage::Instance(reply_to) => {
                let _ = reply_to.reply(self.instance);
                actor_future(async { Ok(ActorAction::Continue) })
            }
        }
    }

    fn restarted<'a>(
        &'a mut self,
        _ctx: &'a mut ActorContext<Self::Msg>,
        _failure: &'a ActorFailure,
    ) -> ActorFuture<'a> {
        self.hook(Spot::Restarted, ActorAction::Continue)
    }

    fn stopped<'a>(
        &'a mut self,
        _ctx: &'a mut ActorContext<Self::Msg>,
        _reason: &'a TerminationReason,
    ) -> ActorFuture<'a> {
        self.hook(Spot::Stopped, ActorAction::Continue)
    }
}

impl Drop for Fragile {
    fn drop(&mut self) {
        if self.spot == Spot::Drop && self.instance == 1 {
            panic!("dropped");
        }
    }
}

fn spawn_fragile(
    system: &ActorSystem,
    spot: Spot,
    when: When,
    supervision: SupervisionStrategy,
) -> ActorRef<FragileMessage> {
    let instances = AtomicUsize::new(0);
    system
        .spawn_actor_with_options(
            "fragile",
            move || {
                let instance = instances.fetch_add(1, Ordering::SeqCst) + 1;
                match (spot, instance) {
                    (Spot::FirstFactory, 1) | (Spot::SecondFactory, 2) => panic!("factory"),
                    _ => Fragile {
                        instance,
                        spot,
                        when,
                    },
                }
            },
            ActorOptions::default().with_supervision(supervision),
        )
        .unwrap()
}

/// The reason `actor` ended with, once its name can be used again.
async fn ended<M>(system: &ActorSystem, actor: &ActorRef<M>, case: &str) -> TerminationReason
where
    M: rakka_core::Message,
{
    let terminated = tokio::time::timeout(Duration::from_secs(5), actor.when_terminated())
        .await
        .unwrap_or_else(|_elapsed| panic!("{case}: the actor never terminated"));
    let name = actor
        .path()
        .as_str()
        .rsplit('/')
        .next()
        .unwrap()
        .to_string();
    system
        .spawn_actor(name, actor_fn(|_ctx, _msg: ()| Ok(ActorAction::Continue)))
        .unwrap_or_else(|error| panic!("{case}: the name is still taken: {error}"));
    terminated.reason
}

async fn instance(actor: &ActorRef<FragileMessage>) -> usize {
    actor
        .ask(FragileMessage::Instance, Duration::from_secs(5))
        .await
        .expect("the actor should answer")
}

#[tokio::test]
async fn a_panic_in_a_handler_follows_the_supervision_strategy() {
    let boom = || ActorFailure::Panic;
    for when in [When::Before, When::Inside] {
        for (supervision, expected) in [
            (SupervisionStrategy::Stop, Err(PANICKED)),
            (
                SupervisionStrategy::Escalate,
                Err(TerminationReason::Escalated(boom())),
            ),
            (SupervisionStrategy::Resume, Ok(1)),
            (SupervisionStrategy::Restart, Ok(2)),
            (BACKOFF, Ok(2)),
        ] {
            let case = format!("{when:?} {supervision:?}");
            let system = ActorSystem::new("handler-panic");
            let actor = spawn_fragile(&system, Spot::Handle, when, supervision);
            actor.tell(FragileMessage::Panic).unwrap();
            match expected {
                Ok(expected) => assert_eq!(instance(&actor).await, expected, "{case}"),
                Err(expected) => {
                    assert_eq!(ended(&system, &actor, &case).await, expected, "{case}");
                }
            }
        }
    }
}

/// `actor_fn` runs the whole handler before it creates the future.
#[tokio::test]
async fn a_panic_in_a_handler_function_ends_its_actor() {
    let system = ActorSystem::new("actor-fn-panic");
    let mut dead_letters = system.subscribe_dead_letters();
    let actor = system
        .spawn_actor(
            "function",
            actor_fn(|_ctx, value: u8| {
                assert!(value != 1, "handler function");
                Ok(ActorAction::Continue)
            }),
        )
        .unwrap();

    actor.tell(1).unwrap();
    actor.tell(2).unwrap();

    assert_eq!(ended(&system, &actor, "actor_fn").await, PANICKED);
    let behind = dead_letters.try_recv().expect("the message behind it");
    assert_eq!(behind.reason, DeadLetterReason::MailboxClosed);
}

#[tokio::test]
async fn a_panic_in_a_lifecycle_hook_ends_the_actor() {
    for when in [When::Before, When::Inside] {
        for (spot, expected) in [
            (Spot::Started, PANICKED),
            (Spot::Restarted, PANICKED),
            // The actor was ending already, and keeps the reason it had.
            (Spot::Stopped, TerminationReason::Stopped),
        ] {
            let case = format!("{spot:?} {when:?}");
            let system = ActorSystem::new("hook-panic");
            let actor = spawn_fragile(&system, spot, when, SupervisionStrategy::Restart);
            if spot == Spot::Stopped {
                actor.stop().unwrap();
            } else {
                // The actor that panics in `started` may have refused it by now.
                let _ = actor.tell(FragileMessage::Fail);
            }
            assert_eq!(ended(&system, &actor, &case).await, expected, "{case}");
        }
    }
}

/// A restart strategy does not apply: the same factory would most likely panic again.
#[tokio::test]
async fn a_panic_as_an_instance_is_created_or_replaced_ends_the_actor() {
    for supervision in [SupervisionStrategy::Restart, BACKOFF] {
        for spot in [Spot::FirstFactory, Spot::SecondFactory, Spot::Drop] {
            let case = format!("{spot:?} {supervision:?}");
            let system = ActorSystem::new("factory-panic");
            let mut dead_letters = system.subscribe_dead_letters();
            let actor = spawn_fragile(&system, spot, When::Before, supervision.clone());
            actor.tell(FragileMessage::Fail).unwrap();
            actor.tell(FragileMessage::Fail).unwrap();
            assert_eq!(ended(&system, &actor, &case).await, PANICKED, "{case}");
            // The first instance never took one, and the others took the first.
            let expected = if spot == Spot::FirstFactory { 2 } else { 1 };
            assert_eq!(dead_letters.len(), expected, "{case}");
            assert_eq!(
                dead_letters.try_recv().unwrap().reason,
                DeadLetterReason::MailboxClosed
            );
        }
    }
}

#[derive(Debug)]
struct BadNotice;

impl From<ActorTerminated> for BadNotice {
    fn from(_terminated: ActorTerminated) -> Self {
        panic!("notice")
    }
}

struct BadWatcher {
    watched: ActorRef<FragileMessage>,
}

impl Actor for BadWatcher {
    type Msg = BadNotice;

    fn started<'a>(&'a mut self, ctx: &'a mut ActorContext<Self::Msg>) -> ActorFuture<'a> {
        ctx.watch(&self.watched);
        actor_future(async { Ok(ActorAction::Continue) })
    }

    fn handle<'a>(
        &'a mut self,
        _ctx: &'a mut ActorContext<Self::Msg>,
        _msg: Self::Msg,
    ) -> ActorFuture<'a> {
        unreachable!("the notice cannot be built")
    }
}

/// A watcher's conversion of the termination notice runs as the watched actor ends.
#[tokio::test]
async fn a_watcher_that_panics_on_the_notice_does_not_keep_the_actor_from_ending() {
    let system = ActorSystem::new("bad-notice");
    let actor = spawn_fragile(
        &system,
        Spot::Nowhere,
        When::Before,
        SupervisionStrategy::Stop,
    );
    let watched = actor.clone();
    let _watcher = system
        .spawn_actor("watcher", BadWatcher { watched })
        .unwrap();
    // Its watch comes before the one `ended` registers, so its notice does too.
    tokio::time::sleep(Duration::from_millis(20)).await;

    actor.stop().unwrap();
    let reason = ended(&system, &actor, "bad notice").await;
    assert_eq!(reason, TerminationReason::Stopped);
}

#[tokio::test]
async fn a_system_with_a_panicked_actor_terminates() {
    let system = ActorSystem::new("panic-terminate");
    let actor = spawn_fragile(
        &system,
        Spot::Handle,
        When::Before,
        SupervisionStrategy::Stop,
    );
    actor.tell(FragileMessage::Panic).unwrap();

    tokio::time::timeout(Duration::from_secs(5), system.terminate())
        .await
        .expect("the system should not wait for the panicked actor")
        .unwrap();
}

#[tokio::test]
async fn a_snapshot_lists_running_actors_and_counts_every_start() {
    let system = ActorSystem::new("snapshot-running");
    let first = spawn_fragile(
        &system,
        Spot::Nowhere,
        When::Before,
        SupervisionStrategy::Stop,
    );
    for _start in 0..200 {
        let actor = system
            .spawn_anonymous(actor_fn(|_ctx, _msg: ()| Ok(ActorAction::Stop)))
            .unwrap();
        actor.tell(()).unwrap();
        actor.when_terminated().await;
    }
    let last = system
        .spawn_actor("last", actor_fn(|_ctx, _msg: ()| Ok(ActorAction::Stop)))
        .unwrap();

    let snapshot = system.snapshot();
    let listed = snapshot
        .actors()
        .iter()
        .map(|actor| actor.uid())
        .collect::<Vec<_>>();
    assert_eq!(listed, [first.uid(), last.uid()]);
    assert_eq!(snapshot.active_actors(), 2);
    assert_eq!(snapshot.total_actors(), 202);
}

#[derive(Debug)]
struct PanicsWhenDropped;

impl Drop for PanicsWhenDropped {
    fn drop(&mut self) {
        panic!("message dropped");
    }
}

#[tokio::test]
async fn a_queued_message_that_panics_when_dropped_does_not_keep_the_actor_from_ending() {
    let system = ActorSystem::new("message-drop");
    let mut dead_letters = system.subscribe_dead_letters();
    let actor = system
        .spawn_actor(
            "actor",
            actor_fn(|_ctx, _msg: PanicsWhenDropped| Ok(ActorAction::Continue)),
        )
        .unwrap();

    actor.stop().unwrap();
    actor.tell(PanicsWhenDropped).unwrap();
    actor.tell(PanicsWhenDropped).unwrap();

    let reason = ended(&system, &actor, "message drop").await;
    assert_eq!(reason, TerminationReason::Stopped);
    assert_eq!(dead_letters.len(), 2);
    assert!(dead_letters.try_recv().is_ok());
}

/// Threads start actors while the system terminates. Each is refused or is stopped
/// with the rest: one that slipped in between would be waited for and never stopped.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_actor_started_as_the_system_terminates_is_refused_or_stopped() {
    let config = ActorSystemShutdownConfig::new(Duration::from_secs(2));
    let started = tokio::time::Instant::now();
    for round in 0..400 {
        // About 1 second on 14 cores, and longer on few.
        if started.elapsed() > Duration::from_secs(5) {
            break;
        }
        let system = ActorSystem::builder("start-race")
            .with_shutdown_config(config)
            .build()
            .await
            .unwrap();
        let runtime = tokio::runtime::Handle::current();
        let starters = (0..3)
            .map(|_starter| {
                let (system, runtime) = (system.clone(), runtime.clone());
                std::thread::spawn(move || {
                    let _entered = runtime.enter();
                    while system
                        .spawn_anonymous(actor_fn(|_ctx, _msg: ()| Ok(ActorAction::Continue)))
                        .is_ok()
                    {}
                })
            })
            .collect::<Vec<_>>();
        tokio::time::sleep(Duration::from_micros(200)).await;
        let terminated = system.terminate().await;
        for starter in starters {
            starter.join().unwrap();
        }
        assert!(terminated.is_ok(), "round {round}: {terminated:?}");
        assert_eq!(system.snapshot().active_actors(), 0, "round {round}");
    }
}

/// Holds the first mailbox depth above zero until it is released.
struct SlowRecorder {
    recorded: Mutex<Vec<f64>>,
    reached: std::sync::mpsc::Sender<()>,
    release: Mutex<Option<std::sync::mpsc::Receiver<()>>>,
}

impl MetricsRecorder for SlowRecorder {
    fn increment_counter(&self, _name: &str, _value: u64, _attributes: MetricAttributes<'_>) {}

    fn record_gauge(&self, name: &str, value: f64, _attributes: MetricAttributes<'_>) {
        if name != METRIC_ACTOR_MAILBOX_DEPTH {
            return;
        }
        if value > 0.0 {
            if let Some(release) = self.release.lock().unwrap().take() {
                self.reached.send(()).unwrap();
                release.recv().unwrap();
            }
        }
        self.recorded.lock().unwrap().push(value);
    }

    fn record_histogram(&self, _name: &str, _value: f64, _attributes: MetricAttributes<'_>) {}
}

/// The actor stops while one call is still recording its backlog. The zero from the
/// next call must come after that, or the backlog would stay the last value.
#[tokio::test]
async fn overlapping_metric_calls_leave_a_stopped_actor_empty() {
    let (reached, was_reached) = std::sync::mpsc::channel();
    let (release, released) = std::sync::mpsc::channel();
    let recorder = Arc::new(SlowRecorder {
        recorded: Mutex::new(Vec::new()),
        reached,
        release: Mutex::new(Some(released)),
    });
    let system = ActorSystem::with_metrics("overlap", recorder.clone());
    let actor = system
        .spawn_actor("busy", actor_fn(|_ctx, _msg: ()| Ok(ActorAction::Stop)))
        .unwrap();
    actor.tell(()).unwrap();
    let record = |system: &ActorSystem| {
        let system = system.clone();
        std::thread::spawn(move || drop(system.record_metrics()))
    };

    let first = record(&system);
    was_reached.recv().unwrap();
    actor.when_terminated().await;
    let second = record(&system);
    // Long enough for the second call to finish if nothing holds it back.
    tokio::time::sleep(Duration::from_millis(100)).await;
    release.send(()).unwrap();
    first.join().unwrap();
    second.join().unwrap();

    assert_eq!(*recorder.recorded.lock().unwrap(), [1.0, 0.0]);
}

/// An exporter keeps the last value of each series. A stopped actor is in no later
/// snapshot, so without a last zero it would show its old backlog for good.
#[tokio::test]
async fn a_stopped_actor_with_a_backlog_is_recorded_as_empty_once() {
    let recorder = Arc::new(InMemoryMetricsRecorder::new());
    let system = ActorSystem::with_metrics("backlog", recorder.clone());
    let actor = system
        .spawn_actor("busy", actor_fn(|_ctx, _msg: ()| Ok(ActorAction::Stop)))
        .unwrap();
    // The actor cannot run before this test awaits.
    actor.tell(()).unwrap();
    actor.tell(()).unwrap();
    system.record_metrics();
    system.record_metrics();
    actor.when_terminated().await;
    system.record_metrics();
    system.record_metrics();

    let depths = recorder
        .snapshot()
        .observations_named(METRIC_ACTOR_MAILBOX_DEPTH)
        .iter()
        .map(|depth| (depth.attribute("actor").unwrap().to_string(), depth.value()))
        .collect::<Vec<_>>();
    let path = actor.path().to_string();
    assert_eq!(
        depths,
        [(path.clone(), 2.0), (path.clone(), 2.0), (path, 0.0)]
    );
}

static SUCCESSOR_SYSTEM: OnceLock<ActorSystem> = OnceLock::new();

/// Starts an actor under the name of the one that ended.
#[derive(Debug)]
struct SuccessorStarted;

impl From<ActorTerminated> for SuccessorStarted {
    fn from(terminated: ActorTerminated) -> Self {
        let system = SUCCESSOR_SYSTEM.get().unwrap();
        // Still registered, and not running: a snapshot leaves it out.
        assert!(!system
            .snapshot()
            .actors()
            .iter()
            .any(|actor| actor.uid() == terminated.uid));
        let name = terminated.path.as_str().rsplit('/').next().unwrap();
        system
            .spawn_actor(name, actor_fn(|_ctx, _msg: ()| Ok(ActorAction::Continue)))
            .unwrap();
        Self
    }
}

struct SuccessorWatcher {
    watched: ActorRef<()>,
    started: mpsc::UnboundedSender<()>,
}

impl Actor for SuccessorWatcher {
    type Msg = SuccessorStarted;

    fn started<'a>(&'a mut self, ctx: &'a mut ActorContext<Self::Msg>) -> ActorFuture<'a> {
        ctx.watch(&self.watched);
        actor_future(async { Ok(ActorAction::Continue) })
    }

    fn handle<'a>(
        &'a mut self,
        _ctx: &'a mut ActorContext<Self::Msg>,
        _msg: Self::Msg,
    ) -> ActorFuture<'a> {
        let _ = self.started.send(());
        actor_future(async { Ok(ActorAction::Stop) })
    }
}

/// The notice is built after the actor counts as terminated and before the system
/// forgets it, so the successor has the name by the time the old actor is removed.
#[tokio::test]
async fn an_actor_that_ends_does_not_remove_its_successor() {
    let system = SUCCESSOR_SYSTEM.get_or_init(|| ActorSystem::new("successor"));
    let (started, mut successor_started) = mpsc::unbounded_channel();
    let watched = system
        .spawn_actor("name", actor_fn(|_ctx, _msg: ()| Ok(ActorAction::Stop)))
        .unwrap();
    let watcher = system
        .spawn_actor(
            "watcher",
            SuccessorWatcher {
                watched: watched.clone(),
                started,
            },
        )
        .unwrap();
    tokio::time::sleep(Duration::from_millis(20)).await;

    watched.stop().unwrap();
    tokio::time::timeout(Duration::from_secs(5), successor_started.recv())
        .await
        .expect("the watcher should be told")
        .unwrap();
    watcher.when_terminated().await;

    let snapshot = system.snapshot();
    let listed = snapshot
        .actors()
        .iter()
        .map(|actor| actor.path().clone())
        .collect::<Vec<_>>();
    assert_eq!(listed, [watched.path().clone()]);
}
