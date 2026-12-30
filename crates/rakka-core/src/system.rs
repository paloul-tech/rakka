//! Local actor system.

use std::any::Any;
use std::collections::{HashMap, HashSet};
use std::fmt::{self, Debug, Formatter};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tokio::sync::{broadcast, Notify};
use tokio::time::Instant;

use crate::actor::{
    spawn_actor_task, Actor, ActorCell, ActorRef, ActorRuntimeSnapshot, ActorStopHandle,
    SerializedActorRef,
};
use crate::coordinated_shutdown::{
    CoordinatedShutdown, CoordinatedShutdownError, CoordinatedShutdownReason,
    CoordinatedShutdownReport, CoordinatedShutdownResult, CoordinatedShutdownSettings,
    ShutdownFailurePolicy, ShutdownPhase, ShutdownTaskOptions,
};
use crate::dead_letter::DeadLetter;
use crate::metrics::{
    MetricsRecorder, NoopMetricsRecorder, METRIC_ACTOR_COUNT, METRIC_ACTOR_MAILBOX_DEPTH,
};
use crate::path::{validate_actor_path_segment, ActorPath, ActorUid};
use crate::receptionist::ReceptionistRegistry;
use crate::supervision::ActorOptions;
use crate::Message;
use crate::{RakkaError, RakkaResult};

/// Default actor-system termination timeout.
pub const DEFAULT_SYSTEM_TERMINATION_TIMEOUT: Duration = Duration::from_secs(10);

/// How many of the newest dead letters a system keeps for its subscribers.
const DEAD_LETTERS_KEPT: usize = 1024;

/// Root runtime for local Rakka actors.
#[derive(Clone)]
pub struct ActorSystem {
    inner: Arc<ActorSystemInner>,
}

pub(crate) struct ActorSystemInner {
    name: String,
    next_actor_id: AtomicU64,
    dead_letters: broadcast::Sender<DeadLetter>,
    metrics: Arc<dyn MetricsRecorder>,
    serialization_registry: Option<ActorSystemSerializationRegistry>,
    runtime_settings: ActorSystemRuntimeSettings,
    shutdown_config: ActorSystemShutdownConfig,
    coordinated_shutdown: CoordinatedShutdown,
    receptionist: Arc<ReceptionistRegistry>,
    live_actors: Mutex<HashMap<ActorPath, ActorStopHandle>>,
    started_actors: AtomicUsize,
    /// Path and mailbox capacity of the actors whose backlog `record_metrics` last
    /// recorded as more than zero.
    recorded_backlogs: Mutex<HashSet<(ActorPath, usize)>>,
    terminating: std::sync::atomic::AtomicBool,
    terminated: std::sync::atomic::AtomicBool,
    termination_notify: Notify,
}

/// Builder for [`ActorSystem`].
pub struct ActorSystemBuilder {
    name: String,
    metrics: Arc<dyn MetricsRecorder>,
    serialization_registry: Option<ActorSystemSerializationRegistry>,
    runtime_settings: ActorSystemRuntimeSettings,
    shutdown_config: ActorSystemShutdownConfig,
}

impl ActorSystemBuilder {
    /// Creates a builder with default runtime settings.
    #[must_use]
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            metrics: Arc::new(NoopMetricsRecorder),
            serialization_registry: None,
            runtime_settings: ActorSystemRuntimeSettings::default(),
            shutdown_config: ActorSystemShutdownConfig::default(),
        }
    }

    /// Configures the actor-system metrics recorder.
    #[must_use]
    pub fn with_metrics(mut self, metrics: Arc<dyn MetricsRecorder>) -> Self {
        self.metrics = metrics;
        self
    }

    /// Configures an application serialization registry handle.
    ///
    /// The core crate stores this handle opaquely so higher-level crates can
    /// pass their own registry type without creating a dependency cycle.
    #[must_use]
    pub fn with_serialization_registry<T>(mut self, registry: T) -> Self
    where
        T: Send + Sync + 'static,
    {
        self.serialization_registry = Some(ActorSystemSerializationRegistry::new(registry));
        self
    }

    /// Configures local runtime settings.
    #[must_use]
    pub fn with_runtime_settings(mut self, runtime_settings: ActorSystemRuntimeSettings) -> Self {
        self.runtime_settings = runtime_settings;
        self
    }

    /// Configures graceful shutdown behavior.
    #[must_use]
    pub fn with_shutdown_config(mut self, shutdown_config: ActorSystemShutdownConfig) -> Self {
        self.shutdown_config = shutdown_config;
        self
    }

    /// Builds the actor system.
    pub async fn build(self) -> RakkaResult<ActorSystem> {
        ActorSystem::from_builder(self)
    }
}

impl Debug for ActorSystemBuilder {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("ActorSystemBuilder")
            .field("name", &self.name)
            .field("runtime_settings", &self.runtime_settings)
            .field("shutdown_config", &self.shutdown_config)
            .field(
                "has_serialization_registry",
                &self.serialization_registry.is_some(),
            )
            .finish()
    }
}

/// Opaque serialization registry handle stored by an actor system.
#[derive(Clone)]
pub struct ActorSystemSerializationRegistry {
    inner: Arc<dyn Any + Send + Sync>,
}

impl ActorSystemSerializationRegistry {
    /// Creates an opaque registry handle.
    #[must_use]
    pub fn new<T>(registry: T) -> Self
    where
        T: Send + Sync + 'static,
    {
        Self {
            inner: Arc::new(registry),
        }
    }

    /// Returns true if the stored registry has type `T`.
    #[must_use]
    pub fn is<T>(&self) -> bool
    where
        T: Send + Sync + 'static,
    {
        self.inner.is::<T>()
    }

    /// Attempts to clone the stored registry handle as type `T`.
    #[must_use]
    pub fn downcast<T>(&self) -> Option<Arc<T>>
    where
        T: Send + Sync + 'static,
    {
        self.inner.clone().downcast::<T>().ok()
    }
}

impl Debug for ActorSystemSerializationRegistry {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("ActorSystemSerializationRegistry")
            .finish_non_exhaustive()
    }
}

/// Local actor-system runtime settings.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActorSystemRuntimeSettings {
    default_mailbox_capacity: usize,
}

impl ActorSystemRuntimeSettings {
    /// Creates runtime settings with the supplied mailbox capacity.
    #[must_use]
    pub const fn new(default_mailbox_capacity: usize) -> Self {
        Self {
            default_mailbox_capacity,
        }
    }

    /// Returns the default mailbox capacity used by future facade spawn APIs.
    #[must_use]
    pub const fn default_mailbox_capacity(&self) -> usize {
        self.default_mailbox_capacity
    }
}

impl Default for ActorSystemRuntimeSettings {
    fn default() -> Self {
        Self {
            default_mailbox_capacity: crate::actor::DEFAULT_MAILBOX_CAPACITY,
        }
    }
}

/// Graceful shutdown settings for an actor system.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActorSystemShutdownConfig {
    termination_timeout: Duration,
    coordinated_shutdown_settings: CoordinatedShutdownSettings,
}

impl ActorSystemShutdownConfig {
    /// Creates shutdown settings with the supplied termination timeout.
    #[must_use]
    pub const fn new(termination_timeout: Duration) -> Self {
        Self {
            termination_timeout,
            coordinated_shutdown_settings: CoordinatedShutdownSettings::new()
                .with_default_task_timeout(termination_timeout),
        }
    }

    /// Returns a copy with coordinated shutdown settings configured.
    #[must_use]
    pub const fn with_coordinated_shutdown_settings(
        mut self,
        settings: CoordinatedShutdownSettings,
    ) -> Self {
        self.coordinated_shutdown_settings = settings;
        self
    }

    /// Returns how long `terminate` waits for actors to stop.
    #[must_use]
    pub const fn termination_timeout(&self) -> Duration {
        self.termination_timeout
    }

    /// Settings used to create the actor system coordinated shutdown registry.
    #[must_use]
    pub const fn coordinated_shutdown_settings(&self) -> CoordinatedShutdownSettings {
        self.coordinated_shutdown_settings
    }
}

impl Default for ActorSystemShutdownConfig {
    fn default() -> Self {
        Self {
            termination_timeout: DEFAULT_SYSTEM_TERMINATION_TIMEOUT,
            coordinated_shutdown_settings: CoordinatedShutdownSettings::new()
                .with_default_task_timeout(DEFAULT_SYSTEM_TERMINATION_TIMEOUT),
        }
    }
}

/// Resolver for serializing and resolving local typed actor references.
#[derive(Clone)]
pub struct ActorRefResolver {
    system: ActorSystem,
}

impl ActorRefResolver {
    /// Creates a resolver for an actor system.
    #[must_use]
    pub fn new(system: ActorSystem) -> Self {
        Self { system }
    }

    /// Serializes an actor reference.
    #[must_use]
    pub fn to_serialized_ref<M>(&self, actor_ref: &ActorRef<M>) -> SerializedActorRef
    where
        M: Message,
    {
        actor_ref.to_serialized_ref()
    }

    /// Resolves a serialized actor reference in this local actor system.
    pub fn resolve<M>(&self, serialized: &SerializedActorRef) -> RakkaResult<ActorRef<M>>
    where
        M: Message,
    {
        self.system.resolve_actor_ref(serialized)
    }
}

/// Serializable actor-system snapshot used by operational diagnostics.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActorSystemSnapshot {
    name: String,
    active_actors: usize,
    total_actors: usize,
    actors: Vec<ActorRuntimeSnapshot>,
}

impl ActorSystemSnapshot {
    /// Creates an actor-system snapshot.
    #[must_use]
    pub fn new(name: impl Into<String>, actors: Vec<ActorRuntimeSnapshot>) -> Self {
        let active_actors = actors.iter().filter(|actor| !actor.terminated()).count();
        let total_actors = actors.len();
        Self {
            name: name.into(),
            active_actors,
            total_actors,
            actors,
        }
    }

    /// Actor system name.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Number of actors that have not terminated.
    #[must_use]
    pub const fn active_actors(&self) -> usize {
        self.active_actors
    }

    /// Number of actors ever started in this system, stopped ones included.
    #[must_use]
    pub const fn total_actors(&self) -> usize {
        self.total_actors
    }

    /// Runtime snapshots of the actors that have not terminated.
    #[must_use]
    pub fn actors(&self) -> &[ActorRuntimeSnapshot] {
        &self.actors
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ActorNamespace {
    User,
    System,
}

impl ActorNamespace {
    const fn as_str(self) -> &'static str {
        match self {
            Self::User => "user",
            Self::System => "system",
        }
    }
}

impl ActorSystem {
    /// Creates an actor-system builder.
    #[must_use]
    pub fn builder(name: impl Into<String>) -> ActorSystemBuilder {
        ActorSystemBuilder::new(name)
    }

    /// Creates a new local actor system.
    #[must_use]
    pub fn new(name: impl Into<String>) -> Self {
        Self::with_metrics(name, Arc::new(NoopMetricsRecorder))
    }

    /// Creates a new local actor system with a metrics recorder.
    #[must_use]
    pub fn with_metrics(name: impl Into<String>, metrics: Arc<dyn MetricsRecorder>) -> Self {
        Self::builder(name)
            .with_metrics(metrics)
            .build_sync()
            .expect("default actor-system builder should be valid")
    }

    fn from_builder(builder: ActorSystemBuilder) -> RakkaResult<Self> {
        if builder.name.is_empty() {
            return Err(RakkaError::core(
                "invalid-system-name",
                "actor system name must not be empty",
            ));
        }

        validate_actor_path_segment(&builder.name)?;
        let (dead_letters, _) = broadcast::channel(DEAD_LETTERS_KEPT);
        let system_name = builder.name.clone();
        let metrics = builder.metrics.clone();
        let system = Self {
            inner: Arc::new(ActorSystemInner {
                name: builder.name,
                next_actor_id: AtomicU64::new(1),
                dead_letters,
                metrics: builder.metrics,
                serialization_registry: builder.serialization_registry,
                runtime_settings: builder.runtime_settings,
                shutdown_config: builder.shutdown_config,
                coordinated_shutdown: CoordinatedShutdown::with_settings_and_metrics(
                    builder.shutdown_config.coordinated_shutdown_settings(),
                    system_name,
                    metrics,
                ),
                receptionist: Arc::new(ReceptionistRegistry::new()),
                live_actors: Mutex::new(HashMap::new()),
                started_actors: AtomicUsize::new(0),
                recorded_backlogs: Mutex::new(HashSet::new()),
                terminating: std::sync::atomic::AtomicBool::new(false),
                terminated: std::sync::atomic::AtomicBool::new(false),
                termination_notify: Notify::new(),
            }),
        };
        system.register_actor_system_shutdown_tasks()?;
        Ok(system)
    }

    /// Returns the actor system name.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.inner.name
    }

    /// Subscribes to local dead-letter events.
    ///
    /// The system keeps the newest 1,024 dead letters for its subscribers. One
    /// that falls further behind misses the oldest, and its next `recv` answers
    /// `RecvError::Lagged` with how many. An actor that ends with a full mailbox
    /// or a full stash publishes one for each message it held, at once, so by
    /// default that alone can be 1,024.
    #[must_use]
    pub fn subscribe_dead_letters(&self) -> broadcast::Receiver<DeadLetter> {
        self.inner.dead_letters.subscribe()
    }

    /// Publishes a dead letter to this system's subscribers.
    ///
    /// For an actor runtime reporting a message it took but did not handle,
    /// such as one it answered as unhandled or a stashed one it discarded. A
    /// dead letter with no subscriber is dropped, as the core's own are.
    pub fn publish_dead_letter(&self, dead_letter: DeadLetter) {
        let _ = self.inner.dead_letters.send(dead_letter);
    }

    /// Shared metrics recorder configured for this actor system.
    #[must_use]
    pub fn metrics(&self) -> Arc<dyn MetricsRecorder> {
        self.inner.metrics.clone()
    }

    /// Configured serialization registry handle, if one was supplied.
    #[must_use]
    pub fn serialization_registry(&self) -> Option<ActorSystemSerializationRegistry> {
        self.inner.serialization_registry.clone()
    }

    /// Configured runtime settings.
    #[must_use]
    pub fn runtime_settings(&self) -> &ActorSystemRuntimeSettings {
        &self.inner.runtime_settings
    }

    /// Configured shutdown settings.
    #[must_use]
    pub fn shutdown_config(&self) -> &ActorSystemShutdownConfig {
        &self.inner.shutdown_config
    }

    /// Coordinated shutdown registry owned by this actor system.
    #[must_use]
    pub fn coordinated_shutdown(&self) -> CoordinatedShutdown {
        self.inner.coordinated_shutdown.clone()
    }

    /// Returns an actor reference resolver for this system.
    #[must_use]
    pub fn actor_ref_resolver(&self) -> ActorRefResolver {
        ActorRefResolver::new(self.clone())
    }

    pub(crate) fn receptionist_registry(&self) -> Arc<ReceptionistRegistry> {
        self.inner.receptionist.clone()
    }

    /// Returns a serializable actor-system snapshot.
    ///
    /// It lists the actors that have not terminated, in the order they started, and
    /// counts every actor ever started. The snapshot of a stopped actor, with its
    /// termination reason, is available from [`ActorRef::snapshot`].
    #[must_use]
    pub fn snapshot(&self) -> ActorSystemSnapshot {
        let actors = self
            .live_actors()
            .iter()
            .map(ActorStopHandle::snapshot)
            .filter(|actor| !actor.terminated())
            .collect();
        let mut snapshot = ActorSystemSnapshot::new(self.name(), actors);
        snapshot.total_actors = self.inner.started_actors.load(Ordering::Relaxed);
        snapshot
    }

    /// Records actor-count and mailbox-depth metrics and returns the same snapshot.
    ///
    /// An actor that stopped since the last call and had messages queued then is
    /// recorded once more with a depth of zero, so an exporter that keeps the last
    /// value of each series does not go on showing its old backlog. Overlapping calls
    /// record one after the other, so the recorder must not call this itself.
    pub fn record_metrics(&self) -> ActorSystemSnapshot {
        // Held to the end, so that overlapping calls record one after the other: a
        // backlog recorded after the zero that ends it would never be corrected.
        let mut recorded_backlogs = self
            .inner
            .recorded_backlogs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let snapshot = self.snapshot();
        let total = snapshot.total_actors().to_string();
        let active = snapshot.active_actors().to_string();
        self.inner.metrics.record_gauge(
            METRIC_ACTOR_COUNT,
            snapshot.active_actors() as f64,
            &[
                ("system", snapshot.name()),
                ("state", "active"),
                ("total", total.as_str()),
                ("active", active.as_str()),
            ],
        );

        let mut emptied = std::mem::take(&mut *recorded_backlogs);
        for actor in snapshot.actors() {
            emptied.remove(&(actor.path().clone(), actor.mailbox_capacity()));
        }
        for (path, capacity) in emptied {
            self.record_mailbox_depth(&path, capacity, 0);
        }
        for actor in snapshot.actors() {
            let (path, capacity) = (actor.path(), actor.mailbox_capacity());
            self.record_mailbox_depth(path, capacity, actor.mailbox_depth());
            if actor.mailbox_depth() > 0 {
                recorded_backlogs.insert((path.clone(), capacity));
            }
        }

        snapshot
    }

    fn record_mailbox_depth(&self, path: &ActorPath, capacity: usize, depth: usize) {
        self.inner.metrics.record_gauge(
            METRIC_ACTOR_MAILBOX_DEPTH,
            depth as f64,
            &[
                ("system", self.name()),
                ("actor", path.as_str()),
                ("capacity", capacity.to_string().as_str()),
            ],
        );
    }

    /// Spawns a local actor with default options.
    pub fn spawn<A>(&self, name: impl AsRef<str>, actor: A) -> RakkaResult<ActorRef<A::Msg>>
    where
        A: Actor,
    {
        self.spawn_actor(name, actor)
    }

    /// Spawns a local actor using a restartable factory and default options.
    pub fn spawn_factory<A, F>(
        &self,
        name: impl AsRef<str>,
        factory: F,
    ) -> RakkaResult<ActorRef<A::Msg>>
    where
        A: Actor,
        F: Fn() -> A + Send + Sync + 'static,
    {
        self.spawn_actor_factory(name, factory)
    }

    /// Spawns a local actor using a restartable factory and explicit options.
    pub fn spawn_with_options<A, F>(
        &self,
        name: impl AsRef<str>,
        factory: F,
        options: ActorOptions,
    ) -> RakkaResult<ActorRef<A::Msg>>
    where
        A: Actor,
        F: Fn() -> A + Send + Sync + 'static,
    {
        self.spawn_actor_with_options(name, factory, options)
    }

    /// Spawns an anonymous user actor with default options.
    pub fn spawn_anonymous<A>(&self, actor: A) -> RakkaResult<ActorRef<A::Msg>>
    where
        A: Actor,
    {
        let actor = Mutex::new(Some(actor));
        self.spawn_anonymous_with_options(
            move || {
                actor
                    .lock()
                    .expect("actor factory mutex poisoned")
                    .take()
                    .expect("single-use actor factory cannot restart")
            },
            ActorOptions::default(),
        )
    }

    /// Spawns an anonymous user actor using a restartable factory and default options.
    pub fn spawn_anonymous_factory<A, F>(&self, factory: F) -> RakkaResult<ActorRef<A::Msg>>
    where
        A: Actor,
        F: Fn() -> A + Send + Sync + 'static,
    {
        self.spawn_anonymous_with_options(factory, ActorOptions::default())
    }

    /// Spawns an anonymous user actor using a restartable factory and explicit options.
    pub fn spawn_anonymous_with_options<A, F>(
        &self,
        factory: F,
        options: ActorOptions,
    ) -> RakkaResult<ActorRef<A::Msg>>
    where
        A: Actor,
        F: Fn() -> A + Send + Sync + 'static,
    {
        if options.mailbox_capacity == 0 {
            return Err(RakkaError::core(
                "invalid-mailbox-capacity",
                "actor mailbox capacity must be greater than zero",
            ));
        }

        let (path, uid) = self.next_anonymous_user_identity();
        spawn_actor_task(self.clone(), path, uid, factory, options)
    }

    /// Spawns a local actor with default options.
    pub fn spawn_actor<A>(&self, name: impl AsRef<str>, actor: A) -> RakkaResult<ActorRef<A::Msg>>
    where
        A: Actor,
    {
        let actor = Mutex::new(Some(actor));
        self.spawn_actor_with_options(
            name,
            move || {
                actor
                    .lock()
                    .expect("actor factory mutex poisoned")
                    .take()
                    .expect("single-use actor factory cannot restart")
            },
            ActorOptions::default(),
        )
    }

    /// Spawns a local actor using a restartable factory and default options.
    pub fn spawn_actor_factory<A, F>(
        &self,
        name: impl AsRef<str>,
        factory: F,
    ) -> RakkaResult<ActorRef<A::Msg>>
    where
        A: Actor,
        F: Fn() -> A + Send + Sync + 'static,
    {
        self.spawn_actor_with_options(name, factory, ActorOptions::default())
    }

    /// Spawns a local actor using a restartable factory and explicit options.
    pub fn spawn_actor_with_options<A, F>(
        &self,
        name: impl AsRef<str>,
        factory: F,
        options: ActorOptions,
    ) -> RakkaResult<ActorRef<A::Msg>>
    where
        A: Actor,
        F: Fn() -> A + Send + Sync + 'static,
    {
        if options.mailbox_capacity == 0 {
            return Err(RakkaError::core(
                "invalid-mailbox-capacity",
                "actor mailbox capacity must be greater than zero",
            ));
        }

        let (path, uid) = self.next_user_identity(name.as_ref())?;
        spawn_actor_task(self.clone(), path, uid, factory, options)
    }

    /// Spawns a system actor in the reserved `/system` namespace.
    pub fn spawn_system_actor<A>(
        &self,
        name: impl AsRef<str>,
        actor: A,
    ) -> RakkaResult<ActorRef<A::Msg>>
    where
        A: Actor,
    {
        let actor = Mutex::new(Some(actor));
        self.spawn_system_actor_with_options(
            name,
            move || {
                actor
                    .lock()
                    .expect("actor factory mutex poisoned")
                    .take()
                    .expect("single-use actor factory cannot restart")
            },
            ActorOptions::default(),
        )
    }

    /// Spawns a restartable system actor with default options.
    pub fn spawn_system_actor_factory<A, F>(
        &self,
        name: impl AsRef<str>,
        factory: F,
    ) -> RakkaResult<ActorRef<A::Msg>>
    where
        A: Actor,
        F: Fn() -> A + Send + Sync + 'static,
    {
        self.spawn_system_actor_with_options(name, factory, ActorOptions::default())
    }

    /// Spawns a restartable system actor with explicit options.
    pub fn spawn_system_actor_with_options<A, F>(
        &self,
        name: impl AsRef<str>,
        factory: F,
        options: ActorOptions,
    ) -> RakkaResult<ActorRef<A::Msg>>
    where
        A: Actor,
        F: Fn() -> A + Send + Sync + 'static,
    {
        if options.mailbox_capacity == 0 {
            return Err(RakkaError::core(
                "invalid-mailbox-capacity",
                "actor mailbox capacity must be greater than zero",
            ));
        }

        let (path, uid) = self.next_system_identity(name.as_ref())?;
        spawn_actor_task(self.clone(), path, uid, factory, options)
    }

    /// Sends stop signals to all actors known by this system.
    pub fn shutdown(&self) {
        for actor in self.live_actors() {
            actor.stop();
        }
    }

    /// Stops all actors through coordinated shutdown and waits for termination.
    pub async fn terminate(&self) -> RakkaResult<()> {
        self.terminate_with_report()
            .await
            .map(|_report| ())
            .map_err(|error| self.termination_error(error))
    }

    /// Runs coordinated shutdown and returns the final or partial shutdown report.
    pub async fn terminate_with_report(
        &self,
    ) -> CoordinatedShutdownResult<CoordinatedShutdownReport> {
        self.inner
            .terminating
            .store(true, std::sync::atomic::Ordering::Release);
        let timeout = self.inner.shutdown_config.termination_timeout();
        self.inner
            .coordinated_shutdown
            .run_with_deadline(
                CoordinatedShutdownReason::actor_system_terminate(),
                Instant::now() + timeout,
            )
            .await
    }

    /// Waits until `terminate` has completed for this actor system.
    pub async fn when_terminated(&self) {
        loop {
            let notified = self.inner.termination_notify.notified();
            if self
                .inner
                .terminated
                .load(std::sync::atomic::Ordering::Acquire)
            {
                break;
            }
            notified.await;
        }
    }

    /// Returns true once system termination has completed.
    #[must_use]
    pub fn is_terminated(&self) -> bool {
        self.inner
            .terminated
            .load(std::sync::atomic::Ordering::Acquire)
    }

    pub(crate) fn child_identity(
        &self,
        parent: &ActorPath,
        child_name: &str,
    ) -> RakkaResult<(ActorPath, ActorUid)> {
        validate_actor_path_segment(child_name)?;
        let uid = self.next_actor_uid();
        Ok((parent.child(child_name), uid))
    }

    pub(crate) fn anonymous_child_identity(
        &self,
        parent: &ActorPath,
    ) -> (String, ActorPath, ActorUid) {
        let uid = self.next_actor_uid();
        let name = format!("$anon-{}", uid.value());
        let path = parent.child(&name);
        (name, path, uid)
    }

    pub(crate) fn dead_letters(&self) -> broadcast::Sender<DeadLetter> {
        self.inner.dead_letters.clone()
    }

    pub(crate) fn register_actor(&self, actor: ActorStopHandle) -> RakkaResult<()> {
        let mut live = self
            .inner
            .live_actors
            .lock()
            .expect("live actor registry mutex poisoned");
        // Read under the registry lock: `terminate` sets the flag before it lists the
        // actors to stop, so an actor either sees it here or is in that list.
        if self
            .inner
            .terminating
            .load(std::sync::atomic::Ordering::Acquire)
        {
            return Err(RakkaError::core(
                "system-terminating",
                "cannot spawn actor while actor system is terminating",
            ));
        }
        if live
            .get(actor.path())
            .is_some_and(|registered| !registered.is_terminated())
        {
            return Err(RakkaError::core(
                "actor-path-in-use",
                format!("actor path '{}' is already live", actor.path()),
            ));
        }
        live.insert(actor.path().clone(), actor);
        self.inner.started_actors.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    /// Forgets a terminated actor, unless its path has passed to a newer one.
    pub(crate) fn unregister_actor(&self, cell: &ActorCell) {
        let mut live = self
            .inner
            .live_actors
            .lock()
            .expect("live actor registry mutex poisoned");
        if live
            .get(cell.path())
            .is_some_and(|registered| registered.cell().uid() == cell.uid())
        {
            live.remove(cell.path());
        }
        drop(live);
        self.inner.termination_notify.notify_waiters();
    }

    /// The registered actors in the order they started.
    fn live_actors(&self) -> Vec<ActorStopHandle> {
        let mut actors = self
            .inner
            .live_actors
            .lock()
            .expect("live actor registry mutex poisoned")
            .values()
            .cloned()
            .collect::<Vec<_>>();
        actors.sort_unstable_by_key(|actor| actor.cell().uid().value());
        actors
    }

    fn register_actor_system_shutdown_tasks(&self) -> RakkaResult<()> {
        let timeout = self.inner.shutdown_config.termination_timeout();
        let task_options = ShutdownTaskOptions::new()
            .with_timeout(timeout)
            .with_failure_policy(ShutdownFailurePolicy::FailFast);

        self.inner.coordinated_shutdown.add_task_with_options(
            ShutdownPhase::stop_user_actors(),
            "stop-user-actors",
            task_options.clone(),
            {
                let system = self.clone();
                move |_context| {
                    let system = system.clone();
                    async move {
                        system
                            .inner
                            .terminating
                            .store(true, std::sync::atomic::Ordering::Release);
                        system.stop_actors_in_namespace(ActorNamespace::User);
                        system.wait_for_actor_namespace(ActorNamespace::User).await;
                        Ok(())
                    }
                }
            },
        )?;

        self.inner.coordinated_shutdown.add_task_with_options(
            ShutdownPhase::stop_system_actors(),
            "stop-system-actors",
            task_options,
            {
                let system = self.clone();
                move |_context| {
                    let system = system.clone();
                    async move {
                        system
                            .inner
                            .terminating
                            .store(true, std::sync::atomic::Ordering::Release);
                        system.stop_actors_in_namespace(ActorNamespace::System);
                        system.wait_for_actor_namespace(ActorNamespace::System).await;
                        if system.active_actor_count() == 0 {
                            system.mark_terminated();
                            Ok(())
                        } else {
                            Err(RakkaError::core(
                                "system-termination-incomplete",
                                format!(
                                    "actor system '{}' still has {} active actors after coordinated shutdown",
                                    system.name(),
                                    system.active_actor_count()
                                ),
                            ))
                        }
                    }
                }
            },
        )?;

        Ok(())
    }

    fn stop_actors_in_namespace(&self, namespace: ActorNamespace) -> usize {
        let mut stopped = 0usize;
        for actor in self.live_actors() {
            if !actor.is_terminated() && self.actor_in_namespace(actor.path(), namespace) {
                actor.stop();
                stopped += 1;
            }
        }
        stopped
    }

    async fn wait_for_actor_namespace(&self, namespace: ActorNamespace) {
        loop {
            let notified = self.inner.termination_notify.notified();
            if self.active_actor_count_in_namespace(namespace) == 0 {
                break;
            }
            notified.await;
        }
    }

    fn active_actor_count(&self) -> usize {
        self.inner
            .live_actors
            .lock()
            .expect("live actor registry mutex poisoned")
            .len()
    }

    fn active_actor_count_in_namespace(&self, namespace: ActorNamespace) -> usize {
        self.inner
            .live_actors
            .lock()
            .expect("live actor registry mutex poisoned")
            .keys()
            .filter(|path| self.actor_in_namespace(path, namespace))
            .count()
    }

    fn actor_in_namespace(&self, path: &ActorPath, namespace: ActorNamespace) -> bool {
        let prefix = format!("rakka://local/{}/{}/", self.name(), namespace.as_str());
        path.as_str().starts_with(&prefix)
    }

    fn mark_terminated(&self) {
        self.inner
            .terminated
            .store(true, std::sync::atomic::Ordering::Release);
        self.inner.termination_notify.notify_waiters();
    }

    fn termination_error(&self, error: CoordinatedShutdownError) -> RakkaError {
        match error {
            CoordinatedShutdownError::Registry { error } => error,
            CoordinatedShutdownError::Failed { report } => RakkaError::core(
                "system-coordinated-shutdown-failed",
                format!(
                    "actor system '{}' coordinated shutdown failed with outcome {:?} after {} phase reports",
                    self.name(),
                    report.outcome(),
                    report.phases().len()
                ),
            ),
            CoordinatedShutdownError::TimedOut { report } => RakkaError::core(
                "system-termination-timeout",
                format!(
                    "actor system '{}' did not terminate within {:?}; shutdown outcome {:?} after {} phase reports",
                    self.name(),
                    self.inner.shutdown_config.termination_timeout(),
                    report.outcome(),
                    report.phases().len()
                ),
            ),
        }
    }

    fn resolve_actor_ref<M>(&self, serialized: &SerializedActorRef) -> RakkaResult<ActorRef<M>>
    where
        M: Message,
    {
        if serialized.system_name() != self.name() {
            return Err(RakkaError::core(
                "actor-ref-system-mismatch",
                format!(
                    "actor ref belongs to system '{}' but resolver is for '{}'",
                    serialized.system_name(),
                    self.name()
                ),
            ));
        }

        let live = self
            .inner
            .live_actors
            .lock()
            .expect("live actor registry mutex poisoned");
        let cell = live
            .get(serialized.path())
            .map(ActorStopHandle::cell)
            .ok_or_else(|| {
                RakkaError::core(
                    "actor-ref-not-found",
                    format!("actor ref '{}' is not live", serialized.path()),
                )
            })?;

        if cell.uid() != serialized.uid() {
            return Err(RakkaError::core(
                "actor-ref-incarnation-mismatch",
                format!(
                    "actor ref '{}' has uid {} but live uid is {}",
                    serialized.path(),
                    serialized.uid(),
                    cell.uid()
                ),
            ));
        }

        if cell.message_type() != serialized.message_type() {
            return Err(RakkaError::core(
                "actor-ref-message-type-mismatch",
                format!(
                    "actor ref '{}' has message type '{}' but live type is '{}'",
                    serialized.path(),
                    serialized.message_type(),
                    cell.message_type()
                ),
            ));
        }

        ActorCell::typed_ref(cell).ok_or_else(|| {
            RakkaError::core(
                "actor-ref-message-type-mismatch",
                format!(
                    "actor ref '{}' could not be resolved as '{}'",
                    serialized.path(),
                    std::any::type_name::<M>()
                ),
            )
        })
    }

    fn next_user_identity(&self, actor_name: &str) -> RakkaResult<(ActorPath, ActorUid)> {
        validate_actor_path_segment(actor_name)?;
        Ok((
            ActorPath::user(self.name(), actor_name),
            self.next_actor_uid(),
        ))
    }

    fn next_anonymous_user_identity(&self) -> (ActorPath, ActorUid) {
        let uid = self.next_actor_uid();
        let name = format!("$anon-{}", uid.value());
        (ActorPath::user(self.name(), &name), uid)
    }

    fn next_system_identity(&self, actor_name: &str) -> RakkaResult<(ActorPath, ActorUid)> {
        validate_actor_path_segment(actor_name)?;
        Ok((
            ActorPath::system(self.name(), actor_name),
            self.next_actor_uid(),
        ))
    }

    fn next_actor_uid(&self) -> ActorUid {
        ActorUid::new(self.inner.next_actor_id.fetch_add(1, Ordering::Relaxed))
    }
}

trait BuildSync {
    fn build_sync(self) -> RakkaResult<ActorSystem>;
}

impl BuildSync for ActorSystemBuilder {
    fn build_sync(self) -> RakkaResult<ActorSystem> {
        ActorSystem::from_builder(self)
    }
}
