//! A continuous goal's root task parks its wait between epochs as a `wait`
//! segment, and the transition that ends the wait closes a `wait-resolve`
//! that links it (issue #225).
//!
//! Specification: [17.4](../../../docs/plans/rakka-agent/spec.md) (a
//! "checkpoint/timer park and later resume" is a bounded segment of its own),
//! [17.5](../../../docs/plans/rakka-agent/spec.md) (after a long wait, a new
//! segment links the span that parked the wait and the trigger that ended
//! it). The root is *waiting* while it holds no epoch and could still admit
//! one; the park's identity is derived from the root's trace context, the
//! task, and the controller's admission count, at both ends, and stored
//! nowhere.

mod common;

use std::sync::atomic::Ordering;
use std::sync::Arc;

use common::*;
use rakka_agent::testkit::{CrashPoint, ScriptedDispatcher};
use rakka_agent::{
    agent_durable_span_identity, epoch_result_operation_id, epoch_task_id_for_wake,
    load_agent_task_state, wake_admission_command, AgentBudgetConsumption, AgentEntityAddress,
    AgentEpochResult, AgentExchangeEnvelope, AgentExchangeKind, AgentExchangePayload,
    AgentGoalMode, AgentOperationId, AgentOperationKind, AgentPolicyRef, AgentRevisionNumber,
    AgentSchemaPolicy, AgentTaskEntityCommand, AgentTaskEntityReply, AgentTaskScope,
    AgentTaskStatus, AgentTelemetrySegment, AgentWakeBinding, AgentWakeControllerState,
    AgentWakeLifecyclePolicy, InMemoryAgentSegmentSink, ScheduleRevision,
    AGENT_EPOCH_RESULT_PAYLOAD_TYPE, AGENT_WAIT_KIND_WAKE, ATTR_AGENT_TELEMETRY_LINK_KIND,
    LINK_KIND_PARKED_WAIT, LINK_KIND_RESUME_REQUEST, SEGMENT_ATTR_WAIT_KIND,
    SEGMENT_ATTR_WAIT_RESOLUTION,
};
use rakka_agent_workflow::{AgentCorrelationId, AgentTelemetryContext, AgentTimestampMillis};

const ROOT_PARENT: &str = "00-6cf7651916cd43dd8448eb211c803201-c7ad6b7169203401-01";
const HOST_PARENT: &str = "00-7df7651916cd43dd8448eb211c803202-d7ad6b7169203402-01";

fn context(trace_parent: &str) -> AgentTelemetryContext {
    AgentTelemetryContext {
        trace_parent: Some(trace_parent.to_string()),
        ..AgentTelemetryContext::default()
    }
}

fn span_of(trace_parent: &str) -> &str {
    trace_parent.split('-').nth(2).expect("a span id")
}

/// The span id a park at `admitted` admissions derives under the root's
/// context: the material the design fixes, through the public derivation.
fn park_span(admitted: u64) -> String {
    agent_durable_span_identity(
        &context(ROOT_PARENT),
        &[
            "wait",
            AGENT_WAIT_KIND_WAKE,
            &task_scope().key(),
            &admitted.to_string(),
        ],
    )
    .expect("a traced root derives a park identity")
    .span_id
}

fn sink() -> Arc<InMemoryAgentSegmentSink> {
    Arc::new(InMemoryAgentSegmentSink::new())
}

fn fixture(sink: &Arc<InMemoryAgentSegmentSink>) -> Fixture {
    Fixture::new(ScriptedDispatcher::new())
        .with_segments(Arc::clone(sink) as Arc<dyn rakka_agent::AgentSegmentSink>)
}

/// Creates the root control task under `mode`, traced with `telemetry`.
async fn create_root(fx: &Fixture, mode: AgentGoalMode, telemetry: AgentTelemetryContext) {
    fx.instantiate_agent().await;
    let reply = fx
        .apply_task_command(with_creation_telemetry(
            continuous_control_creation_command(mode),
            telemetry,
        ))
        .await
        .expect("the root is created");
    assert!(matches!(reply, AgentTaskEntityReply::Applied { .. }));
}

async fn traced_root(sink: &Arc<InMemoryAgentSegmentSink>) -> Fixture {
    let fx = fixture(sink);
    create_root(
        &fx,
        continuous_goal_mode(wake_policy()),
        context(ROOT_PARENT),
    )
    .await;
    fx
}

fn of_kind(sink: &InMemoryAgentSegmentSink, label: &str) -> Vec<AgentTelemetrySegment> {
    sink.segments()
        .into_iter()
        .filter(|segment| {
            segment.operation.as_label() == label
                && segment
                    .attributes
                    .get(SEGMENT_ATTR_WAIT_KIND)
                    .map(String::as_str)
                    == Some(AGENT_WAIT_KIND_WAKE)
        })
        .collect()
}

fn parks(sink: &InMemoryAgentSegmentSink) -> Vec<AgentTelemetrySegment> {
    of_kind(sink, "wait")
}

fn resolutions(sink: &InMemoryAgentSegmentSink) -> Vec<AgentTelemetrySegment> {
    of_kind(sink, "wait-resolve")
}

fn link<'a>(segment: &'a AgentTelemetrySegment, kind: &str) -> Option<&'a str> {
    segment
        .telemetry
        .span_links
        .iter()
        .find(|link| link.attributes.get(ATTR_AGENT_TELEMETRY_LINK_KIND) == Some(&kind.to_string()))
        .map(|link| link.span_id.as_str())
}

fn resolution(segment: &AgentTelemetrySegment) -> Option<&str> {
    segment
        .attributes
        .get(SEGMENT_ATTR_WAIT_RESOLUTION)
        .map(String::as_str)
}

async fn admit(fx: &Fixture, binding: AgentWakeBinding) -> AgentTaskEntityReply {
    fx.apply_task_command(wake_admission_command(binding).expect("the command derives"))
        .await
        .expect("the delivery applies")
}

async fn controller(fx: &Fixture) -> AgentWakeControllerState {
    load_agent_task_state(&fx.tasks, &task_scope(), &AgentSchemaPolicy::default())
        .await
        .expect("the root state loads")
        .expect("the root exists")
        .task()
        .expect("the root is created")
        .wake_controller
        .clone()
        .expect("the controller exists")
}

fn epoch_result(binding: &AgentWakeBinding, status: AgentTaskStatus) -> AgentExchangeEnvelope {
    let epoch_task = epoch_task_id_for_wake(binding.wake_id()).expect("the epoch derives");
    let epoch_scope = AgentTaskScope::new(tenant(), epoch_task.clone()).expect("a scope");
    let operation_id = epoch_result_operation_id(&tenant(), &goal_id(), binding.wake_id())
        .expect("the operation id derives");
    let result = AgentEpochResult {
        wake: binding.wake_id().clone(),
        task: epoch_task,
        status,
        consumed: AgentBudgetConsumption::zero(),
        result_digest: None,
        verdict: None,
    };
    AgentExchangeEnvelope::new(
        operation_id.clone(),
        AgentExchangeKind::EpochResult,
        AgentEntityAddress::Task(epoch_scope),
        AgentEntityAddress::Task(task_scope()),
        AgentExchangePayload::encode(AGENT_EPOCH_RESULT_PAYLOAD_TYPE, &result)
            .expect("the payload encodes"),
        AgentCorrelationId::new(operation_id.as_str()),
        AgentTimestampMillis::new(9_000),
    )
    .expect("the envelope builds")
}

/// Delivers an epoch's result to the root through a facade wired with the
/// fixture's sink, then runs the root's settle pass.
async fn accept_on_root(fx: &Fixture, envelope: &AgentExchangeEnvelope) {
    let mut root = rakka_agent::AgentTaskEntityStore::new(
        task_scope(),
        fx.tasks.clone(),
        fx.agents.clone(),
        fx.history.clone(),
    )
    .with_wake_timers(fx.rewake_parker.clone())
    .with_segments(fx.segments.clone().expect("the fixture carries a sink"));
    root.recover(fx.now()).await.expect("the root recovers");
    let reply = root
        .accept(envelope, &fx.router, fx.now())
        .await
        .expect("the result is answered");
    assert!(reply.result().is_accepted(), "the epoch result lands");
    fx.settle_task_at(&task_scope())
        .await
        .expect("the root settles");
}

fn lifecycle_operation(kind: AgentOperationKind, step: &str) -> AgentOperationId {
    AgentOperationId::new(kind, [TENANT, TASK, step]).expect("the operation id derives")
}

#[tokio::test]
async fn creating_a_continuous_root_parks_one_wait() {
    let sink = sink();
    let _fx = traced_root(&sink).await;

    let parks = parks(&sink);
    assert_eq!(parks.len(), 1, "the creation leaves the root waiting");
    assert_eq!(parks[0].span_id.as_deref(), Some(park_span(0).as_str()));
    assert_eq!(parks[0].identity.task.as_deref(), Some(TASK));
    assert_eq!(parks[0].identity.goal.as_deref(), Some(GOAL));
    assert_eq!(
        parks[0].telemetry.trace_parent.as_deref(),
        Some(ROOT_PARENT)
    );
    assert_eq!(parks[0].start, parks[0].end, "zero-width at the park");
    assert!(resolutions(&sink).is_empty());
}

#[tokio::test]
async fn a_scanned_admission_resolves_the_wait_and_links_the_park() {
    let sink = sink();
    let fx = traced_root(&sink).await;
    fx.schedule_wake(5, ScheduleRevision::INITIAL).await;
    fx.clock.fetch_add(1_000, Ordering::SeqCst);

    let scan = fx.wake_scanner().scan_due().await.expect("the pass runs");
    assert_eq!(scan.outcomes.len(), 1);

    let resolutions = resolutions(&sink);
    assert_eq!(resolutions.len(), 1);
    let resolve = &resolutions[0];
    assert_eq!(resolution(resolve), Some("admitted"));
    assert_eq!(
        link(resolve, LINK_KIND_PARKED_WAIT),
        parks(&sink)[0].span_id.as_deref(),
        "the resolution links the span the park exported"
    );
    assert_eq!(link(resolve, LINK_KIND_RESUME_REQUEST), None);
    assert_eq!(resolve.telemetry.trace_parent.as_deref(), Some(ROOT_PARENT));
    assert_eq!(parks(&sink).len(), 1, "an admitted root is not waiting");
}

#[tokio::test]
async fn an_admission_carrying_a_context_links_the_request() {
    let sink = sink();
    let fx = traced_root(&sink).await;

    fx.apply_task_command(
        wake_admission_command(scheduled_wake_binding(5, ScheduleRevision::INITIAL))
            .expect("the command derives")
            .with_telemetry(context(HOST_PARENT)),
    )
    .await
    .expect("the admission applies");

    let resolve = &resolutions(&sink)[0];
    assert_eq!(
        link(resolve, LINK_KIND_PARKED_WAIT),
        Some(park_span(0).as_str())
    );
    assert_eq!(
        link(resolve, LINK_KIND_RESUME_REQUEST),
        Some(span_of(HOST_PARENT))
    );
}

#[tokio::test]
async fn an_epoch_result_with_nothing_parked_parks_under_the_next_count() {
    let sink = sink();
    let fx = traced_root(&sink).await;
    let first = scheduled_wake_binding(5, ScheduleRevision::INITIAL);
    admit(&fx, first.clone()).await;

    accept_on_root(&fx, &epoch_result(&first, AgentTaskStatus::Completed)).await;

    let parks = parks(&sink);
    assert_eq!(parks.len(), 2, "the creation's park, and the release's");
    assert_eq!(parks[1].span_id.as_deref(), Some(park_span(1).as_str()));
    assert_eq!(resolutions(&sink).len(), 1);
}

#[tokio::test]
async fn a_release_that_promotes_closes_nothing() {
    let sink = sink();
    let fx = traced_root(&sink).await;
    let first = scheduled_wake_binding(5, ScheduleRevision::INITIAL);
    admit(&fx, first.clone()).await;
    admit(&fx, scheduled_wake_binding(10, ScheduleRevision::INITIAL)).await;

    accept_on_root(&fx, &epoch_result(&first, AgentTaskStatus::Completed)).await;

    assert_eq!(
        controller(&fx).await.active().len(),
        1,
        "the parked one runs"
    );
    assert_eq!(parks(&sink).len(), 1, "the root never waited in between");
    assert_eq!(resolutions(&sink).len(), 1);
}

#[tokio::test]
async fn a_delivery_while_an_epoch_runs_closes_no_wait() {
    let sink = sink();
    let fx = traced_root(&sink).await;
    admit(&fx, scheduled_wake_binding(5, ScheduleRevision::INITIAL)).await;
    admit(&fx, scheduled_wake_binding(10, ScheduleRevision::INITIAL)).await;

    assert_eq!(parks(&sink).len(), 1);
    assert_eq!(resolutions(&sink).len(), 1);
}

#[tokio::test]
async fn a_controller_retry_that_promotes_resolves_the_wait() {
    let sink = sink();
    let fx = traced_root(&sink).await;
    let first = scheduled_wake_binding(5, ScheduleRevision::INITIAL);
    admit(&fx, first.clone()).await;
    admit(&fx, scheduled_wake_binding(10, ScheduleRevision::INITIAL)).await;

    // The epoch fails: its release frees the place, and the backoff holds
    // the parked occurrence, so the root waits on its own retry timer.
    accept_on_root(&fx, &epoch_result(&first, AgentTaskStatus::Failed)).await;
    assert!(controller(&fx).await.active().is_empty());
    assert_eq!(parks(&sink).len(), 2);
    assert_eq!(
        parks(&sink)[1].span_id.as_deref(),
        Some(park_span(1).as_str())
    );

    let until = controller(&fx)
        .await
        .lifecycle()
        .backoff_until()
        .expect("the backoff is in force");
    fx.clock.store(until.as_millis() + 1, Ordering::SeqCst);
    let scan = fx
        .wake_scanner()
        .scan_due()
        .await
        .expect("the retry pass runs");
    assert_eq!(scan.outcomes.len(), 1);

    let resolutions = resolutions(&sink);
    assert_eq!(resolutions.len(), 2);
    assert_eq!(resolution(&resolutions[1]), Some("admitted"));
    assert_eq!(
        link(&resolutions[1], LINK_KIND_PARKED_WAIT),
        Some(park_span(1).as_str())
    );
}

#[tokio::test]
async fn resuming_a_suspended_goal_resolves_with_the_park_only() {
    let sink = sink();
    let fx = traced_root(&sink).await;
    let revision = controller(&fx).await.lifecycle().lifecycle_revision();
    fx.apply_task_command(AgentTaskEntityCommand::SuspendContinuousGoal {
        operation_id: lifecycle_operation(AgentOperationKind::LifecycleSuspend, "suspend-1"),
        expected_lifecycle_revision: revision,
        reason: None,
        provenance: Box::new(provenance(10)),
    })
    .await
    .expect("the suspend applies");
    admit(&fx, scheduled_wake_binding(5, ScheduleRevision::INITIAL)).await;
    assert!(
        resolutions(&sink).is_empty(),
        "a parked delivery admits nothing"
    );

    let revision = controller(&fx).await.lifecycle().lifecycle_revision();
    fx.apply_task_command(AgentTaskEntityCommand::ResumeContinuousGoal {
        operation_id: lifecycle_operation(AgentOperationKind::LifecycleResume, "resume-1"),
        expected_lifecycle_revision: revision,
        provenance: Box::new(provenance(11)),
    })
    .await
    .expect("the resume applies");

    let resolutions = resolutions(&sink);
    assert_eq!(resolutions.len(), 1);
    assert_eq!(resolution(&resolutions[0]), Some("admitted"));
    assert_eq!(
        link(&resolutions[0], LINK_KIND_PARKED_WAIT),
        Some(park_span(0).as_str())
    );
    assert_eq!(
        link(&resolutions[0], LINK_KIND_RESUME_REQUEST),
        None,
        "a resume carries no trace context"
    );
}

#[tokio::test]
async fn resuming_with_nothing_parked_keeps_the_wait_open() {
    let sink = sink();
    let fx = traced_root(&sink).await;
    let revision = controller(&fx).await.lifecycle().lifecycle_revision();
    fx.apply_task_command(AgentTaskEntityCommand::SuspendContinuousGoal {
        operation_id: lifecycle_operation(AgentOperationKind::LifecycleSuspend, "suspend-1"),
        expected_lifecycle_revision: revision,
        reason: None,
        provenance: Box::new(provenance(10)),
    })
    .await
    .expect("the suspend applies");
    let revision = controller(&fx).await.lifecycle().lifecycle_revision();
    fx.apply_task_command(AgentTaskEntityCommand::ResumeContinuousGoal {
        operation_id: lifecycle_operation(AgentOperationKind::LifecycleResume, "resume-1"),
        expected_lifecycle_revision: revision,
        provenance: Box::new(provenance(11)),
    })
    .await
    .expect("the resume applies");
    assert_eq!(parks(&sink).len(), 1);
    assert!(resolutions(&sink).is_empty());

    admit(&fx, scheduled_wake_binding(5, ScheduleRevision::INITIAL)).await;

    let resolutions = resolutions(&sink);
    assert_eq!(resolutions.len(), 1);
    assert_eq!(
        link(&resolutions[0], LINK_KIND_PARKED_WAIT),
        Some(park_span(0).as_str()),
        "the original wait, under its original count"
    );
}

/// A person who releases an epoch by hand frees its slot, so the root waits
/// again, under the admission it already counted.
#[tokio::test]
async fn releasing_an_epoch_by_hand_parks_under_the_next_count() {
    let sink = sink();
    let fx = traced_root(&sink).await;
    let binding = scheduled_wake_binding(5, ScheduleRevision::INITIAL);
    admit(&fx, binding.clone()).await;
    assert_eq!(parks(&sink).len(), 1, "the epoch runs");

    fx.apply_task_command(AgentTaskEntityCommand::CompleteWakeOccurrence {
        operation_id: lifecycle_operation(AgentOperationKind::Command, "manual-release"),
        wake: binding.wake_id().clone(),
    })
    .await
    .expect("the release applies");

    let parks = parks(&sink);
    assert_eq!(parks.len(), 2, "the release parked the wait again");
    assert_eq!(parks[1].span_id.as_deref(), Some(park_span(1).as_str()));
    assert_eq!(resolutions(&sink).len(), 1, "only the admission's");
}

/// A goal parked by its stagnation policy closes its gate, and `ResumeGoal`
/// opens it again: the occurrence that was held is admitted in the resume's
/// own commit, which ends the wait.
#[tokio::test]
async fn resuming_a_stagnant_goal_resolves_with_the_park_only() {
    let sink = sink();
    let fx = fixture(&sink);
    let mut spec = goal_spec_with_stagnation(1, rakka_agent::AgentGoalStagnationAction::Wait);
    spec.stagnation_policy.repeated_result_epochs = None;
    spec.stagnation_policy.no_progress_epochs = Some(1);
    fx.instantiate_agent().await;
    let reply = fx
        .apply_task_command(with_creation_telemetry(
            continuous_goal_control_creation_command(
                continuous_goal_mode(wake_policy()),
                goal_spec_draft(spec, true),
            ),
            context(ROOT_PARENT),
        ))
        .await
        .expect("the root is created");
    assert!(matches!(reply, AgentTaskEntityReply::Applied { .. }));
    let first = scheduled_wake_binding(5, ScheduleRevision::INITIAL);
    admit(&fx, first.clone()).await;
    accept_on_root(&fx, &epoch_result(&first, AgentTaskStatus::Completed)).await;
    admit(
        &fx,
        scheduled_wake_binding(65_000, ScheduleRevision::INITIAL),
    )
    .await;
    assert_eq!(
        resolutions(&sink).len(),
        1,
        "the closed gate holds the second"
    );
    let goal = load_agent_task_state(&fx.tasks, &task_scope(), &AgentSchemaPolicy::default())
        .await
        .expect("the root state loads")
        .expect("the root exists")
        .task()
        .expect("the root is created")
        .goal_state
        .clone()
        .expect("the goal record exists");
    assert_eq!(goal.status(), rakka_agent::AgentGoalStatus::Waiting);

    fx.apply_task_command(AgentTaskEntityCommand::ResumeGoal {
        operation_id: lifecycle_operation(AgentOperationKind::Command, "resume-goal"),
        expected_status_revision: goal.status_revision(),
        top_up: None,
        provenance: Box::new(provenance(12)),
    })
    .await
    .expect("the resume applies");

    let resolutions = resolutions(&sink);
    assert_eq!(resolutions.len(), 2);
    assert_eq!(resolution(&resolutions[1]), Some("admitted"));
    assert_eq!(
        link(&resolutions[1], LINK_KIND_PARKED_WAIT),
        Some(park_span(1).as_str())
    );
    assert_eq!(link(&resolutions[1], LINK_KIND_RESUME_REQUEST), None);
}

#[tokio::test]
async fn activating_a_proposed_goal_resolves_with_the_park_only() {
    let sink = sink();
    let fx = fixture(&sink);
    fx.instantiate_agent().await;
    fx.apply_task_command(with_creation_telemetry(
        continuous_goal_control_creation_command(
            continuous_goal_mode(wake_policy()),
            goal_spec_draft(goal_spec(), false),
        ),
        context(ROOT_PARENT),
    ))
    .await
    .expect("the proposed root is created");
    assert_eq!(parks(&sink).len(), 1, "a proposed root holds no epoch");
    admit(&fx, scheduled_wake_binding(5, ScheduleRevision::INITIAL)).await;
    assert!(
        resolutions(&sink).is_empty(),
        "a proposed goal parks its delivery"
    );

    fx.apply_task_command(AgentTaskEntityCommand::ActivateGoal {
        operation_id: lifecycle_operation(AgentOperationKind::Command, "activate"),
        expected_status_revision: AgentRevisionNumber::INITIAL,
        provenance: Box::new(provenance(10)),
    })
    .await
    .expect("the activation applies");

    let resolutions = resolutions(&sink);
    assert_eq!(resolutions.len(), 1);
    assert_eq!(resolution(&resolutions[0]), Some("admitted"));
    assert_eq!(
        link(&resolutions[0], LINK_KIND_PARKED_WAIT),
        Some(park_span(0).as_str())
    );
    assert_eq!(link(&resolutions[0], LINK_KIND_RESUME_REQUEST), None);
}

#[tokio::test]
async fn retiring_an_idle_root_resolves_it_ended() {
    let sink = sink();
    let fx = traced_root(&sink).await;
    let revision = controller(&fx).await.lifecycle().lifecycle_revision();

    fx.apply_task_command(AgentTaskEntityCommand::RetireContinuousGoal {
        operation_id: lifecycle_operation(AgentOperationKind::LifecycleTerminate, "retire-1"),
        expected_lifecycle_revision: revision,
        provenance: Box::new(provenance(13)),
    })
    .await
    .expect("the retire applies");

    let resolutions = resolutions(&sink);
    assert_eq!(resolutions.len(), 1);
    assert_eq!(resolution(&resolutions[0]), Some("ended"));
    assert_eq!(
        link(&resolutions[0], LINK_KIND_PARKED_WAIT),
        Some(park_span(0).as_str())
    );
    assert_eq!(parks(&sink).len(), 1, "a retired root waits for nothing");
}

#[tokio::test]
async fn an_expiry_observed_by_a_delivery_resolves_it_ended() {
    let sink = sink();
    let fx = fixture(&sink);
    let policy = wake_policy()
        .with_lifecycle(AgentWakeLifecyclePolicy {
            expires_at: Some(AgentTimestampMillis::new(50_000)),
            ..AgentWakeLifecyclePolicy::DEFAULT
        })
        .expect("the lifecycle policy is valid");
    create_root(&fx, continuous_goal_mode(policy), context(ROOT_PARENT)).await;

    fx.clock.store(60_000, Ordering::SeqCst);
    admit(
        &fx,
        scheduled_wake_binding(55_000, ScheduleRevision::INITIAL),
    )
    .await;

    let resolutions = resolutions(&sink);
    assert_eq!(resolutions.len(), 1, "the delivery observed the expiry");
    assert_eq!(resolution(&resolutions[0]), Some("ended"));
}

#[tokio::test]
async fn cancelling_an_idle_root_resolves_it_ended() {
    let sink = sink();
    let fx = traced_root(&sink).await;

    fx.apply_task_command(AgentTaskEntityCommand::Cancel {
        operation_id: lifecycle_operation(AgentOperationKind::Cancellation, "root-cancel"),
        reason: "operator".to_string(),
    })
    .await
    .expect("the cancel applies");

    let resolutions = resolutions(&sink);
    assert_eq!(resolutions.len(), 1);
    assert_eq!(resolution(&resolutions[0]), Some("ended"));
}

#[tokio::test]
async fn a_root_with_no_trace_context_parks_and_resolves_without_a_park_link() {
    let sink = sink();
    let fx = fixture(&sink);
    create_root(
        &fx,
        continuous_goal_mode(wake_policy()),
        AgentTelemetryContext::default(),
    )
    .await;
    admit(&fx, scheduled_wake_binding(5, ScheduleRevision::INITIAL)).await;

    assert_eq!(parks(&sink).len(), 1, "an untraced root still parks");
    let resolutions = resolutions(&sink);
    assert_eq!(resolutions.len(), 1);
    assert_eq!(link(&resolutions[0], LINK_KIND_PARKED_WAIT), None);
}

#[tokio::test]
async fn a_root_with_no_epoch_spec_parks_nothing() {
    let sink = sink();
    let fx = fixture(&sink);
    create_root(
        &fx,
        continuous_goal_mode_with_epoch(wake_policy(), None),
        context(ROOT_PARENT),
    )
    .await;

    assert!(
        parks(&sink).is_empty(),
        "a root that can never admit never waits"
    );
}

/// A human-owned epoch definition can only be a record an earlier build
/// wrote (issue #238), so the root's creation park predates the rewrite.
/// Retiring it is the transition that tells the predicates apart: a marker
/// that ignored ownership would read the root as waiting before and close a
/// `wait-resolve`.
#[tokio::test]
async fn a_root_whose_epoch_is_human_owned_waits_for_nothing() {
    let sink = sink();
    let fx = traced_root(&sink).await;
    make_epoch_definition_human_owned(&fx).await;

    let revision = controller(&fx).await.lifecycle().lifecycle_revision();
    fx.apply_task_command(AgentTaskEntityCommand::RetireContinuousGoal {
        operation_id: lifecycle_operation(AgentOperationKind::LifecycleTerminate, "retire-1"),
        expected_lifecycle_revision: revision,
        provenance: Box::new(provenance(13)),
    })
    .await
    .expect("the retire applies");

    assert_eq!(parks(&sink).len(), 1, "only the creation's park");
    assert!(
        resolutions(&sink).is_empty(),
        "a root that can never admit has no wait to resolve"
    );
}

#[tokio::test]
async fn a_parallel_root_parks_only_when_no_epoch_runs() {
    let sink = sink();
    let fx = fixture(&sink);
    let policy = wake_policy()
        .with_parallel_epochs(
            2,
            AgentPolicyRef::new("merge-results").expect("a policy ref"),
        )
        .expect("the parallel policy is valid");
    // An unbounded root, so its loop budget holds two epochs at once.
    fx.instantiate_agent().await;
    let mut command = with_creation_telemetry(
        continuous_control_creation_command(continuous_goal_mode(policy)),
        context(ROOT_PARENT),
    );
    let AgentTaskEntityCommand::Create { creation, .. } = &mut command else {
        panic!("the helper builds a creation");
    };
    creation.definition =
        unbounded_task_definition().with_ownership(rakka_agent::AgentTaskOwnership::Human);
    fx.apply_task_command(command)
        .await
        .expect("the unbounded root is created");
    let first = scheduled_wake_binding(5, ScheduleRevision::INITIAL);
    let second = scheduled_wake_binding(65_000, ScheduleRevision::INITIAL);
    admit(&fx, first.clone()).await;
    admit(&fx, second.clone()).await;
    assert_eq!(controller(&fx).await.active().len(), 2, "both epochs run");

    accept_on_root(&fx, &epoch_result(&first, AgentTaskStatus::Completed)).await;
    assert_eq!(parks(&sink).len(), 1, "one epoch still runs");

    accept_on_root(&fx, &epoch_result(&second, AgentTaskStatus::Completed)).await;
    let parks = parks(&sink);
    assert_eq!(parks.len(), 2, "no epoch runs");
    assert_eq!(parks[1].span_id.as_deref(), Some(park_span(2).as_str()));
}

#[tokio::test]
async fn a_resolution_whose_settle_pass_fails_closes_once() {
    let sink = sink();
    let fx = traced_root(&sink).await;
    let command = wake_admission_command(scheduled_wake_binding(5, ScheduleRevision::INITIAL))
        .expect("the command derives");

    // Write 1 is the admission's own commit; write 2 is the settle pass's
    // first, which the owner does not survive.
    fx.tasks.crash_at(2, CrashPoint::AfterWrite);
    let failed = fx.apply_task_command(command.clone()).await;
    assert!(failed.is_err(), "the settle pass surfaced the crash");
    assert_eq!(
        controller(&fx).await.counters().admitted,
        1,
        "the admission committed"
    );
    assert_eq!(
        resolutions(&sink).len(),
        1,
        "closed on the commit, before the settle pass"
    );
    let admits = sink
        .segments()
        .iter()
        .filter(|segment| segment.operation.as_label() == "wake-admit")
        .count();
    assert_eq!(admits, 1);

    fx.tasks.survive();
    let replay = fx
        .apply_task_command(command)
        .await
        .expect("the re-drive answers");
    assert!(matches!(replay, AgentTaskEntityReply::Duplicate { .. }));
    assert_eq!(resolutions(&sink).len(), 1, "the re-drive closes no second");
    let admits = sink
        .segments()
        .iter()
        .filter(|segment| segment.operation.as_label() == "wake-admit")
        .count();
    assert_eq!(admits, 1);
}

/// The accepted loss: a store that commits the resolving write and then
/// reports an error leaves the caller's record as it was, so that call closes
/// nothing, and the re-drive answers `Duplicate`, which made no transition.
/// The wait's segments are lost and the admission is not.
#[tokio::test]
async fn a_resolving_write_that_commits_and_then_fails_loses_its_segments() {
    let sink = sink();
    let fx = traced_root(&sink).await;
    let command = wake_admission_command(scheduled_wake_binding(5, ScheduleRevision::INITIAL))
        .expect("the command derives");

    fx.tasks.crash_at(1, CrashPoint::AfterWrite);
    let failed = fx.apply_task_command(command.clone()).await;
    assert!(failed.is_err(), "the store reported an error: {failed:?}");
    fx.tasks.assert_crash_fired(1, CrashPoint::AfterWrite);
    fx.tasks.survive();
    assert_eq!(controller(&fx).await.counters().admitted, 1);
    assert_eq!(resolutions(&sink).len(), 0);

    let replay = fx
        .apply_task_command(command)
        .await
        .expect("the re-drive answers");
    assert!(matches!(replay, AgentTaskEntityReply::Duplicate { .. }));
    assert_eq!(controller(&fx).await.counters().admitted, 1);
    assert_eq!(resolutions(&sink).len(), 0, "a duplicate closes nothing");
    assert_eq!(parks(&sink).len(), 1, "and the root still parked once");
}

/// A commit that can end or start the wake wait is compared around it, and
/// the source is where a new one that is not would show. In `task.rs` the
/// host commits in four places: `initiate_observing_wait` and `transition`,
/// whose caller `apply_once` compares, `accept`, and the drive of owed
/// exchanges, which `drive_owed` compares. A fifth has to go through one of
/// them, or compare the wait itself and be counted here. What this does not
/// see is a caller of `transition` that is not a command.
#[test]
fn every_commit_of_the_task_entity_compares_the_wake_wait() {
    let source: String = include_str!("../src/task.rs")
        .lines()
        .filter(|line| !line.trim_start().starts_with("//"))
        .flat_map(|line| line.chars().filter(|c| !c.is_whitespace()))
        .collect();
    let count = |call: &str| source.matches(call).count();

    assert_eq!(count("self.host.initiate("), 2);
    assert_eq!(count("self.host.accept("), 1);
    assert_eq!(count("drive_exchanges(&mutself.host"), 1);
    assert_eq!(count("&mutself.host"), 1, "nothing else is handed the host");
    // The host's other public writes belong to that drive.
    for write in [
        "settle",
        "record_unsettleable_refusal",
        "record_delivery_failure",
    ] {
        assert_eq!(count(&format!("self.host.{write}(")), 0, "{write}");
    }
}

/// An epoch whose creation its target refuses ends as a failed epoch that
/// consumed nothing (issue #246): the settle-pass step that settles the
/// refusal frees the slot, and its commit parks the wait again. The target
/// refuses with `task-already-created` because a task that is not the root's
/// epoch already lives at the epoch's derived scope.
#[tokio::test]
async fn an_epoch_creation_refused_by_its_target_frees_its_slot() {
    let sink = sink();
    let fx = traced_root(&sink).await;
    let binding = scheduled_wake_binding(5, ScheduleRevision::INITIAL);
    let (epoch_scope, _run) = epoch_scopes_for(binding.wake_id());
    fx.apply_task_command_at(
        &epoch_scope,
        continuous_control_creation_command(AgentGoalMode::Finite),
    )
    .await
    .expect("a squatter takes the epoch's scope");

    admit(&fx, binding).await;
    fx.settle_task_at(&task_scope())
        .await
        .expect("the root settles");

    assert!(
        controller(&fx).await.active().is_empty(),
        "the refusal settled as a failed epoch and freed the slot (issue #246)"
    );
    assert_eq!(resolutions(&sink).len(), 1, "the admission ended the wait");
    assert_eq!(
        parks(&sink).len(),
        2,
        "the settlement that freed the slot parked the wait again"
    );
}

#[tokio::test]
async fn suspending_an_idle_root_closes_nothing() {
    let sink = sink();
    let fx = traced_root(&sink).await;
    let revision = controller(&fx).await.lifecycle().lifecycle_revision();

    fx.apply_task_command(AgentTaskEntityCommand::SuspendContinuousGoal {
        operation_id: lifecycle_operation(AgentOperationKind::LifecycleSuspend, "suspend-1"),
        expected_lifecycle_revision: revision,
        reason: None,
        provenance: Box::new(provenance(10)),
    })
    .await
    .expect("the suspend applies");

    assert_eq!(parks(&sink).len(), 1, "the creation's park only");
    assert!(
        resolutions(&sink).is_empty(),
        "a suspension does not end the wait"
    );
}

/// The park and its resolution are committed by two activations with nothing
/// held between them: the identity is derived at both ends, not kept.
#[tokio::test]
async fn a_park_survives_passivation() {
    let sink = sink();
    let fx = fixture(&sink);
    fx.instantiate_agent().await;
    let activation = || {
        rakka_agent::AgentTaskEntityStore::new(
            task_scope(),
            fx.tasks.clone(),
            fx.agents.clone(),
            fx.history.clone(),
        )
        .with_wake_timers(fx.rewake_parker.clone())
        .with_segments(Arc::clone(&sink) as Arc<dyn rakka_agent::AgentSegmentSink>)
    };

    let mut first = activation();
    first
        .recover(fx.now())
        .await
        .expect("the first activation recovers");
    first
        .apply(
            with_creation_telemetry(
                continuous_control_creation_command(continuous_goal_mode(wake_policy())),
                context(ROOT_PARENT),
            ),
            &fx.router,
            fx.now(),
        )
        .await
        .expect("the root is created");
    drop(first);

    let mut second = activation();
    second
        .recover(fx.now())
        .await
        .expect("the second activation recovers");
    second
        .apply(
            wake_admission_command(scheduled_wake_binding(5, ScheduleRevision::INITIAL))
                .expect("the command derives"),
            &fx.router,
            fx.now(),
        )
        .await
        .expect("the admission applies");

    let resolutions = resolutions(&sink);
    assert_eq!(resolutions.len(), 1);
    assert_eq!(
        link(&resolutions[0], LINK_KIND_PARKED_WAIT),
        parks(&sink)[0].span_id.as_deref(),
        "the second activation links what the first exported"
    );
}

/// A settle-pass commit can end the wait too: the goal's deadline, observed
/// on the root's settle pass, retires its gate.
#[tokio::test]
async fn a_goal_deadline_observed_on_a_settle_pass_resolves_it_ended() {
    let sink = sink();
    let fx = fixture(&sink);
    fx.instantiate_agent().await;
    let mut spec = goal_spec();
    spec.deadline = Some(AgentTimestampMillis::new(50_000));
    fx.apply_task_command(with_creation_telemetry(
        continuous_goal_control_creation_command(
            continuous_goal_mode(wake_policy()),
            goal_spec_draft(spec, true),
        ),
        context(ROOT_PARENT),
    ))
    .await
    .expect("the root is created");
    assert_eq!(parks(&sink).len(), 1);

    fx.clock.store(60_000, Ordering::SeqCst);
    fx.settle_task_at(&task_scope())
        .await
        .expect("the root settles");

    let resolutions = resolutions(&sink);
    assert_eq!(
        resolutions.len(),
        1,
        "the settle pass observed the deadline"
    );
    assert_eq!(resolution(&resolutions[0]), Some("ended"));
    assert_eq!(
        link(&resolutions[0], LINK_KIND_PARKED_WAIT),
        Some(park_span(0).as_str())
    );
}

/// An idle root whose epoch agent is terminated is cancelled on its settle
/// pass (issue #236), which ends its wait.
#[tokio::test]
async fn a_terminated_agents_idle_root_resolves_it_ended_on_its_settle_pass() {
    let sink = sink();
    let fx = traced_root(&sink).await;
    fx.terminate_agent().await;

    fx.settle_task_at(&task_scope())
        .await
        .expect("the root settles");

    let resolutions = resolutions(&sink);
    assert_eq!(resolutions.len(), 1, "the idle-root step ended the wait");
    assert_eq!(resolution(&resolutions[0]), Some("ended"));
}

/// A reply's settlement can end the wait too: the root registers a
/// dependency on an upstream that already ended, the receipt carries that
/// outcome, and settling it cancels the root inside the settle pass's reply
/// drive.
#[tokio::test]
async fn a_dependency_outcome_settled_from_a_reply_resolves_it_ended() {
    let sink = sink();
    let fx = traced_root(&sink).await;
    let blocker = rakka_agent::AgentTaskId::new("blocker-1").expect("the task id is valid");
    let blocker_scope = AgentTaskScope::new(tenant(), blocker.clone()).expect("a scope");
    fx.apply_task_command_at(
        &blocker_scope,
        continuous_control_creation_command(AgentGoalMode::Finite),
    )
    .await
    .expect("the upstream is created");
    fx.apply_task_command_at(
        &blocker_scope,
        AgentTaskEntityCommand::Cancel {
            operation_id: AgentOperationId::new(
                AgentOperationKind::Cancellation,
                [TENANT, "blocker-1", "cancel"],
            )
            .expect("the operation id derives"),
            reason: "operator".to_string(),
        },
    )
    .await
    .expect("the upstream ends");
    assert!(resolutions(&sink).is_empty());

    fx.apply_task_command(AgentTaskEntityCommand::DeclareDependency {
        operation_id: lifecycle_operation(AgentOperationKind::Command, "declare-blocker"),
        declaration: Box::new(rakka_agent::AgentTaskDependencyDeclaration::new(blocker)),
    })
    .await
    .expect("the declaration applies");
    for _ in 0..4 {
        fx.settle_task_at(&task_scope())
            .await
            .expect("the root settles");
    }

    let root = load_agent_task_state(&fx.tasks, &task_scope(), &AgentSchemaPolicy::default())
        .await
        .expect("the root loads")
        .expect("the root exists");
    let task = root.task().expect("the root is created");
    assert!(
        task.status.is_terminal() || task.cancellation.is_some(),
        "the upstream's outcome ended the root, got {:?}",
        task.status
    );
    let resolutions = resolutions(&sink);
    assert_eq!(
        resolutions.len(),
        1,
        "the reply's settlement ended the wait"
    );
    assert_eq!(resolution(&resolutions[0]), Some("ended"));
}

/// The sharded actor is the driver a deployment registers, and it carries the
/// settings' sink into every entity it materializes: the park, the delivery
/// and the resolution all close through one resident entity, whose store is
/// cached between the two commands (final review I1).
#[tokio::test]
async fn a_sharded_task_entity_closes_the_wake_segments_through_its_settings_sink() {
    use rakka_agent::{
        init_agent_task_entity_sharding, registered_agent_task_entity_ref, AgentTaskEntityMessage,
        AgentTaskEntityShardingSettings,
    };
    use rakka_core::ActorSystem;
    use rakka_sharding::{ClusterSharding, EntityTypeKey};
    use std::time::Duration;

    let sink = sink();
    let fx = Fixture::new(ScriptedDispatcher::new());
    fx.instantiate_agent().await;
    let system = ActorSystem::new("wake-wait-sharded");
    let sharding = ClusterSharding::get(&system);
    let key = EntityTypeKey::new("RakkaAgentTaskWakeWait")
        .with_number_of_shards(4)
        .expect("the entity type key is valid");
    let settings = AgentTaskEntityShardingSettings::new(key)
        .with_idle_passivation(Duration::from_secs(60))
        .with_clock({
            let clock = fx.clock.clone();
            Arc::new(move || AgentTimestampMillis::new(clock.fetch_add(1, Ordering::SeqCst)))
        })
        .with_segments(Arc::clone(&sink) as Arc<dyn rakka_agent::AgentSegmentSink>);
    let registration = init_agent_task_entity_sharding(
        &sharding,
        fx.tasks.clone(),
        fx.agents.clone(),
        fx.history.clone(),
        fx.router.clone(),
        settings,
    )
    .expect("task entity sharding initializes");
    let entity = registered_agent_task_entity_ref(&registration, &task_scope());
    let send = |command: AgentTaskEntityCommand| {
        let entity = entity.clone();
        async move {
            entity
                .ask(
                    |reply_to| AgentTaskEntityMessage::Command {
                        command: Box::new(command),
                        reply_to,
                    },
                    Duration::from_secs(2),
                )
                .await
                .expect("the task entity replies")
        }
    };

    let created = send(with_creation_telemetry(
        continuous_control_creation_command(continuous_goal_mode(wake_policy())),
        context(ROOT_PARENT),
    ))
    .await;
    assert!(
        matches!(created, AgentTaskEntityReply::Applied { .. }),
        "{created:?}"
    );
    let admitted = send(
        wake_admission_command(scheduled_wake_binding(5, ScheduleRevision::INITIAL))
            .expect("the command derives")
            .with_telemetry(context(HOST_PARENT)),
    )
    .await;
    assert!(
        matches!(admitted, AgentTaskEntityReply::Applied { .. }),
        "{admitted:?}"
    );

    let parks = parks(&sink);
    assert_eq!(parks.len(), 1, "the creation parked through the actor");
    assert_eq!(parks[0].span_id.as_deref(), Some(park_span(0).as_str()));
    let admits = sink
        .segments()
        .into_iter()
        .filter(|segment| segment.operation.as_label() == "wake-admit")
        .count();
    assert_eq!(admits, 1, "the delivery closed its wake-admit");
    let resolutions = resolutions(&sink);
    assert_eq!(resolutions.len(), 1);
    assert_eq!(resolution(&resolutions[0]), Some("admitted"));
    assert_eq!(
        link(&resolutions[0], LINK_KIND_PARKED_WAIT),
        Some(park_span(0).as_str())
    );
    assert_eq!(
        link(&resolutions[0], LINK_KIND_RESUME_REQUEST),
        Some(span_of(HOST_PARENT))
    );
}
