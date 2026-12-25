#![forbid(unsafe_code)]
#![warn(missing_docs)]

//! Top-level Rakka facade crate.
//!
//! This crate owns the application-facing import surface for Rakka. Component
//! crates such as `rakka-core`, `rakka-sharding`, and `rakka-persistence` remain
//! available for advanced users, tests, and implementation-specific wiring.
//!
//! The prelude is intentionally curated: it exposes the common actor,
//! persistence, cluster, sharding, and stream primitives application code
//! needs. The durable agent domain and the A2A adapter are reached through the
//! feature-gated `agent`, `agent_workflow`, and `a2a` modules rather than the
//! prelude; `docs/rakka-agents.md` describes that surface.
//!
//! ```no_run
//! use std::time::Duration;
//!
//! use rakka::prelude::*;
//!
//! enum CounterCommand {
//!     Increment { reply_to: ReplyTo<u64> },
//! }
//!
//! struct Counter;
//!
//! impl Actor for Counter {
//!     type Msg = CounterCommand;
//!
//!     fn handle<'a>(
//!         &'a mut self,
//!         _ctx: &'a mut ActorContext<Self::Msg>,
//!         msg: Self::Msg,
//!     ) -> ActorFuture<'a> {
//!         actor_future(async move {
//!             match msg {
//!                 CounterCommand::Increment { reply_to } => {
//!                     let _ = reply_to.reply(1);
//!                 }
//!             }
//!             Ok(ActorAction::Continue)
//!         })
//!     }
//! }
//!
//! async fn run() -> RakkaResult<()> {
//!     let system = ActorSystem::new("example");
//!     let counter = system.spawn_actor("counter", Counter)?;
//!     let value = counter
//!         .ask(
//!             |reply_to| CounterCommand::Increment { reply_to },
//!             Duration::from_secs(1),
//!         )
//!         .await
//!         .map_err(|error| RakkaError::core("ask-failed", error.to_string()))?;
//!     assert_eq!(value, 1);
//!     system.shutdown();
//!     Ok(())
//! }
//! ```

/// Common application imports for Rakka.
pub mod prelude {
    pub use rakka_core::{
        actor_fn, actor_future, setup, Actor, ActorAction, ActorContext, ActorFailure, ActorFn,
        ActorFuture, ActorPath, ActorProps, ActorRef, ActorRefResolver, ActorResult, ActorSystem,
        ActorSystemBuilder, ActorSystemRuntimeSettings, ActorSystemSerializationRegistry,
        ActorSystemShutdownConfig, ActorTerminated, ActorTraceContext, ActorUid, AskError,
        Behavior, BehaviorActor, CoordinatedShutdown, CoordinatedShutdownError,
        CoordinatedShutdownReason, CoordinatedShutdownReport, CoordinatedShutdownResult,
        CoordinatedShutdownSettings, CoordinatedShutdownSnapshot, DispatcherHint,
        GroupNoRouteeBehavior, GroupRouter, GroupRouterBuilder, GroupRouterSnapshot,
        GroupRouterTellError, GroupRoutingStrategy, InMemoryMetricsRecorder, Listing, Message,
        MetricsRecorder, NoopMetricsRecorder, PoolRouter, PoolRouterBuilder, PoolRouterTellError,
        PoolRoutingStrategy, RakkaError, RakkaResult, Receptionist, ReceptionistError,
        ReceptionistRegistration, ReceptionistResult, ReceptionistSubscription, ReplyTo, Routers,
        SerializedActorRef, ServiceKey, SetupActor, ShutdownFailurePolicy, ShutdownOutcome,
        ShutdownPhase, ShutdownPhaseReport, ShutdownTask, ShutdownTaskAttribute,
        ShutdownTaskContext, ShutdownTaskFuture, ShutdownTaskOptions, ShutdownTaskReport,
        ShutdownTaskResult, ShutdownTaskStatus, SpawnOptions, StopError, SupervisionStrategy,
        TellError, TerminationReason, TimerHandle, WatchHandle,
    };

    #[cfg(feature = "cluster")]
    pub use rakka_cluster::{
        register_cluster_down_self_task, register_cluster_leave_task,
        register_clustered_receptionist_prune_task, Cluster, ClusterEvent, ClusterManager,
        ClusterRuntime, ClusterSettings, ClusterState, ClusterSubscription,
        ClusterSubscriptionError, ClusterSubscriptionReplay, ClusterSubscriptions, ClusterUpdate,
        ClusteredReceptionist, ClusteredReceptionistListing, ClusteredReceptionistSettings,
        DowningStrategy, FailureDetector, NoDowningStrategy, SelfMember, TimeoutDowningStrategy,
        TimeoutFailureDetector,
    };

    #[cfg(feature = "persistence")]
    pub use rakka_persistence::{
        current_durable_state_by_id, current_durable_state_ids, current_events_by_persistence_id,
        current_events_by_tag, current_persistence_ids, durable_actor_future,
        event_sourced_actor_future, events_by_persistence_id, events_by_tag, persistence_ids,
        register_persistence_flush_task, register_persistence_query_cancel_task,
        register_persistence_shutdown_task, spawn_durable_actor, spawn_durable_actor_factory,
        spawn_durable_state_behavior, spawn_event_sourced_actor, spawn_event_sourced_actor_factory,
        spawn_event_sourced_behavior, DurableActor, DurableActorContext, DurableActorFuture,
        DurableEffect, DurableState, DurableStateBehavior, DurableStateBehaviorBuilder,
        DurableStateSignal, DurableStateStore, EventJournal, EventMetadata, EventRecord,
        EventSourcedActor, EventSourcedActorContext, EventSourcedActorFuture, EventSourcedBehavior,
        EventSourcedBehaviorBuilder, EventSourcedEffect, InMemoryDurableStateStore,
        InMemoryEventJournal, InMemorySnapshotStore, PersistFailureBackoff, PersistenceEvent,
        PersistenceId, PersistenceShutdown, PersistenceShutdownFuture, PersistenceSignal,
        RecoveryOptions, RetentionCriteria, Revision, SequenceNr, SnapshotMetadata, SnapshotRecord,
        SnapshotSelection, SnapshotStore, StashDirective, TaggedEvent,
    };

    #[cfg(feature = "sharding")]
    pub use rakka_sharding::facade::{
        ClusterSharding, ClusterShardingState, Entity, EntityContext, EntityTypeKey,
        EntityTypeRegistration, EntityTypeRegistrationState, Passivate, ShardedEntityRef,
    };

    #[cfg(feature = "sharding")]
    pub use rakka_sharding::{
        register_async_cluster_node_leave_task, register_async_cluster_sharding_leave_task,
        register_cluster_node_leave_task, register_cluster_sharding_leave_task,
        AsyncClusterNodeShutdownHandle, AsyncClusterShardingShutdownHandle,
        AsyncShardCoordinatorStore, ClusterNodeShutdownHandle, ClusterShardingShutdownHandle,
        CoordinatorLeaseFuture, CoordinatorStoreFuture, DeterministicModuloShardAllocationStrategy,
        EntityId, EntityRef, EntityType, InMemoryRememberedEntityStore,
        InMemoryShardCoordinatorLease, InMemoryShardCoordinatorStore, LeaseToken,
        LeastShardAllocationStrategy, PersistedShardCoordinatorState, RememberedEntities,
        RememberedEntityReplay, RememberedEntityReplaySettings, RememberedEntityStore,
        RememberedStoreFuture, ShardAllocationContext, ShardAllocationStrategy, ShardBufferConfig,
        ShardBufferOverflow, ShardCoordinatorLease, ShardCoordinatorStore, ShardReassignment,
        ShardRebalanceContext, ShardingConfig,
    };

    #[cfg(feature = "stream")]
    pub use rakka_stream::{
        register_stream_sink_drain, register_stream_source_drain, AckProtocol, ActorSinkMessage,
        ActorSourceError, ActorSourceMessage, ActorStreamError, BoundedStream, Flow,
        RunnableStream, Sink, Source, StreamError, StreamResult, StreamRunError, StreamRunResult,
        StreamRunSettings, StreamSink, StreamSource,
    };

    #[cfg(feature = "process")]
    pub use rakka_process::{
        configured_process_actor_stop_timeout, register_configured_process_actor_stop_task,
        register_managed_process_shutdown_task, register_process_actor_stop_task,
        PROCESS_ACTOR_STOP_TASK_GRACE,
    };

    #[cfg(feature = "a2a")]
    pub use rakka_a2a::RakkaA2AHandlerError;

    #[cfg(feature = "a2a-server")]
    pub use rakka_a2a::{
        RakkaA2ABuildError, RakkaA2ARequestHandler, RakkaA2AService, RakkaA2AServiceBuilder,
        RakkaA2ASettings,
    };
}

/// Actor runtime primitives.
pub mod actor {
    pub use rakka_core::*;
}

#[cfg(feature = "agent")]
/// Durable agent domain, loop runtime, and model adapter.
///
/// Enable with the `agent` facade feature, which brings the provider-neutral
/// agent surface and its deterministic test adapter. The optional `agent-rig`
/// and `agent-otel` passthroughs add the Rig-backed model adapter and the
/// OpenTelemetry GenAI convention mapping. `rig` is a default feature of
/// `rakka-agent` itself; the facade makes it opt-in so an application can run
/// the agent runtime without the Rig dependency.
pub mod agent {
    pub use rakka_agent::*;
}

#[cfg(feature = "agent-workflow")]
/// Agentic workflow orchestration facade.
pub mod agent_workflow {
    pub use rakka_agent_workflow::*;
}

#[cfg(feature = "agent-mcp")]
/// MCP client adapter: remote MCP servers as durable agent tools.
///
/// Enable with the `agent-mcp` facade feature, which brings `agent`;
/// `agent-mcp-testkit` adds the adapter's test kit, `agent_mcp::testkit`.
pub mod agent_mcp {
    pub use rakka_agent_mcp::*;
}

#[cfg(feature = "a2a")]
/// A2A protocol adapter for durable agent workflow runs.
///
/// Enable with the `a2a` facade feature (plus `a2a-server`, `a2a-sharding`,
/// `a2a-postgres`, `a2a-http`, `a2a-k8s`, `a2a-otel`, or `a2a-testkit` for the
/// corresponding adapter surfaces). Under `a2a-server` or `a2a-agents` this
/// also re-exports the SDK's `ServiceParams`, the one constructor input a
/// request-observer callback needs, so an application names it here rather
/// than through the SDK crate.
pub mod a2a {
    pub use rakka_a2a::*;
}

#[cfg(feature = "cluster")]
/// Cluster membership and discovery primitives.
pub mod cluster {
    pub use rakka_cluster::*;
}

#[cfg(feature = "discovery-etcd")]
/// etcd-backed external-arbiter discovery provider. A login is always
/// available; TLS (`EtcdTls`) needs the `discovery-etcd-tls` feature.
pub mod discovery_etcd {
    pub use rakka_discovery_etcd::*;
}

#[cfg(feature = "grpc")]
/// gRPC integration adapters.
pub mod grpc {
    pub use rakka_grpc::*;
}

#[cfg(feature = "http")]
/// HTTP integration adapters.
pub mod http {
    pub use rakka_http::*;
}

#[cfg(feature = "k8s")]
/// Kubernetes operation helpers.
pub mod k8s {
    pub use rakka_k8s::*;
}

#[cfg(feature = "persistence")]
/// Durable state and typed persistence primitives.
pub mod persistence {
    pub use rakka_persistence::*;
}

#[cfg(feature = "process")]
/// Supervised child-process actors and process-backed entities.
pub mod process {
    pub use rakka_process::*;
}

#[cfg(feature = "remote")]
/// Remote envelope, serialization, and transport primitives.
pub mod remote {
    pub use rakka_remote::*;
}

#[cfg(feature = "sharding")]
/// Cluster sharding and entity routing primitives.
pub mod sharding {
    pub use rakka_sharding::*;
}

#[cfg(feature = "stream")]
/// Bounded stream primitives and adapters.
pub mod stream {
    pub use rakka_stream::*;
}

#[cfg(feature = "testkit")]
/// Testkit helpers for Rakka applications and integration surfaces.
pub mod testkit {
    pub use rakka_testkit::*;
}

#[cfg(feature = "workflow")]
/// Durable inbox/outbox workflow primitives.
pub mod workflow {
    pub use rakka_workflow::*;
}

pub use rakka_core::{runtime_name, FRAMEWORK_NAME, V1_RUNTIME};
