//! A committed wake delivery closes one `wake-admit` segment (issue #225).
//!
//! Specification: [17.6](../../../docs/plans/rakka-agent/spec.md) — continuous
//! wake/epoch admission is a `rakka.agent.wake.admit` bounded span "linked to
//! timer/event/A2A trigger with bounded outcome class". The task entity
//! closes it once the `AdmitWake` transition commits, with the trigger class
//! and the disposition as attributes, under the root task's own trace
//! context, and links the request that delivered it when the command carries
//! one. A duplicate reply, a replay, and a refusal commit nothing and close
//! nothing; a committed `duplicate` disposition is a recorded transition and
//! closes one, as `rakka.agent.wake.dispositions` counts it.

mod common;

use std::sync::atomic::Ordering;
use std::sync::Arc;

use common::*;
use rakka_agent::testkit::ScriptedDispatcher;
use rakka_agent::{
    wake_admission_command, AgentOperationId, AgentOperationKind, AgentTaskEntityCommand,
    AgentTaskEntityReply, AgentTaskError, AgentTelemetrySegment, InMemoryAgentSegmentSink,
    ScheduleRevision, ATTR_AGENT_TELEMETRY_LINK_KIND, LINK_KIND_RESUME_REQUEST,
    SEGMENT_ATTR_WAKE_DISPOSITION, SEGMENT_ATTR_WAKE_TRIGGER,
};
use rakka_agent_workflow::AgentTelemetryContext;

const ROOT_PARENT: &str = "00-4af7651916cd43dd8448eb211c803101-a7ad6b7169203301-01";
const HOST_PARENT: &str = "00-5bf7651916cd43dd8448eb211c803102-b7ad6b7169203302-01";

fn context(trace_parent: &str) -> AgentTelemetryContext {
    AgentTelemetryContext {
        trace_parent: Some(trace_parent.to_string()),
        ..AgentTelemetryContext::default()
    }
}

fn span_of(trace_parent: &str) -> &str {
    trace_parent.split('-').nth(2).expect("a span id")
}

fn carried(command: &AgentTaskEntityCommand) -> &AgentTelemetryContext {
    match command {
        AgentTaskEntityCommand::AdmitWake { telemetry, .. } => telemetry,
        other => panic!("not an admission: {other:?}"),
    }
}

/// A fixture whose task entities close into `sink`, with the traced
/// continuous root control task created.
async fn traced_root(sink: &Arc<InMemoryAgentSegmentSink>) -> Fixture {
    let fx = Fixture::new(ScriptedDispatcher::new())
        .with_segments(Arc::clone(sink) as Arc<dyn rakka_agent::AgentSegmentSink>);
    fx.instantiate_agent().await;
    let reply = fx
        .apply_task_command(with_creation_telemetry(
            continuous_control_creation_command(continuous_goal_mode(wake_policy())),
            context(ROOT_PARENT),
        ))
        .await
        .expect("the traced root is created");
    assert!(matches!(reply, AgentTaskEntityReply::Applied { .. }));
    fx
}

fn admits(sink: &InMemoryAgentSegmentSink) -> Vec<AgentTelemetrySegment> {
    sink.segments()
        .into_iter()
        .filter(|segment| segment.operation.as_label() == "wake-admit")
        .collect()
}

fn attribute<'a>(segment: &'a AgentTelemetrySegment, key: &str) -> Option<&'a str> {
    segment.attributes.get(key).map(String::as_str)
}

fn request_link(segment: &AgentTelemetrySegment) -> Option<&str> {
    segment
        .telemetry
        .span_links
        .iter()
        .find(|link| {
            link.attributes.get(ATTR_AGENT_TELEMETRY_LINK_KIND)
                == Some(&LINK_KIND_RESUME_REQUEST.to_string())
        })
        .map(|link| link.span_id.as_str())
}

#[tokio::test]
async fn a_scanned_admission_closes_one_wake_admit() {
    let sink = Arc::new(InMemoryAgentSegmentSink::new());
    let fx = traced_root(&sink).await;
    fx.schedule_wake(5, ScheduleRevision::INITIAL).await;
    fx.clock.fetch_add(1_000, Ordering::SeqCst);

    let scan = fx
        .wake_scanner()
        .scan_due()
        .await
        .expect("the pass delivers the due occurrence");
    assert_eq!(
        scan.outcomes.len(),
        1,
        "the occurrence was due and delivered"
    );

    let admits = admits(&sink);
    assert_eq!(admits.len(), 1, "one committed delivery, one span");
    let admit = &admits[0];
    assert_eq!(
        attribute(admit, SEGMENT_ATTR_WAKE_TRIGGER),
        Some("durable-timer")
    );
    assert_eq!(
        attribute(admit, SEGMENT_ATTR_WAKE_DISPOSITION),
        Some("admitted")
    );
    assert_eq!(admit.identity.task.as_deref(), Some(TASK));
    assert_eq!(admit.identity.goal.as_deref(), Some(GOAL));
    assert_eq!(
        admit.telemetry.trace_parent.as_deref(),
        Some(ROOT_PARENT),
        "a child of the root task's context"
    );
    assert_eq!(request_link(admit), None, "the scanner carries no context");
}

#[tokio::test]
async fn a_delivery_carrying_a_context_links_it() {
    let sink = Arc::new(InMemoryAgentSegmentSink::new());
    let fx = traced_root(&sink).await;
    let command = wake_admission_command(scheduled_wake_binding(5, ScheduleRevision::INITIAL))
        .expect("the admission command derives")
        .with_telemetry(context(HOST_PARENT));

    fx.apply_task_command(command)
        .await
        .expect("the admission applies");

    let admits = admits(&sink);
    assert_eq!(admits.len(), 1);
    assert_eq!(request_link(&admits[0]), Some(span_of(HOST_PARENT)));
    assert_eq!(
        admits[0].telemetry.trace_parent.as_deref(),
        Some(ROOT_PARENT),
        "the request is a link, never the parent"
    );
}

#[tokio::test]
async fn a_delivery_while_an_epoch_runs_closes_a_coalesced_wake_admit() {
    let sink = Arc::new(InMemoryAgentSegmentSink::new());
    let fx = traced_root(&sink).await;
    for due in [5, 6] {
        fx.apply_task_command(
            wake_admission_command(scheduled_wake_binding(due, ScheduleRevision::INITIAL))
                .expect("the admission command derives"),
        )
        .await
        .expect("the delivery applies");
    }

    let dispositions: Vec<_> = admits(&sink)
        .iter()
        .map(|admit| attribute(admit, SEGMENT_ATTR_WAKE_DISPOSITION).map(str::to_string))
        .collect();
    assert_eq!(
        dispositions,
        vec![Some("admitted".to_string()), Some("coalesced".to_string())]
    );
}

#[tokio::test]
async fn a_replayed_admission_closes_nothing() {
    let sink = Arc::new(InMemoryAgentSegmentSink::new());
    let fx = traced_root(&sink).await;
    let command = wake_admission_command(scheduled_wake_binding(5, ScheduleRevision::INITIAL))
        .expect("the admission command derives");

    fx.apply_task_command(command.clone())
        .await
        .expect("the admission applies");
    let replay = fx
        .apply_task_command(command)
        .await
        .expect("the replay answers");

    assert!(matches!(replay, AgentTaskEntityReply::Duplicate { .. }));
    assert_eq!(admits(&sink).len(), 1, "the replay committed nothing");
}

#[tokio::test]
async fn a_refused_admission_closes_nothing() {
    let sink = Arc::new(InMemoryAgentSegmentSink::new());
    let fx = traced_root(&sink).await;

    // An operation id the binding does not derive.
    let forged = AgentTaskEntityCommand::AdmitWake {
        operation_id: AgentOperationId::new(AgentOperationKind::Command, [TENANT, "forged"])
            .expect("an operation id"),
        binding: Box::new(scheduled_wake_binding(5, ScheduleRevision::INITIAL)),
        telemetry: AgentTelemetryContext::default(),
    };
    let refused = fx.apply_task_command(forged).await;
    assert!(
        matches!(refused, Err(AgentTaskError::WakeOperationMismatch)),
        "got {refused:?}"
    );

    // A binding for another goal.
    let foreign = rakka_agent::AgentWakeBinding::new(
        tenant(),
        rakka_agent::AgentGoalId::new("another-goal").expect("a goal id"),
        ScheduleRevision::INITIAL,
        rakka_agent::AgentWakeOccurrence::Scheduled {
            due_at: rakka_agent_workflow::AgentTimestampMillis::new(5),
        },
        rakka_agent::AgentWakeTriggerKind::DurableTimer,
        rakka_agent_workflow::AgentTimestampMillis::new(5),
        rakka_agent::AgentRevisionNumber::INITIAL,
    )
    .expect("a binding");
    let refused = fx
        .apply_task_command(wake_admission_command(foreign).expect("the command derives"))
        .await;
    assert!(
        matches!(refused, Err(AgentTaskError::WakeGoalMismatch { .. })),
        "got {refused:?}"
    );

    assert!(admits(&sink).is_empty(), "a refusal commits nothing");
}

#[tokio::test]
async fn a_scheduled_occurrence_below_the_watermark_closes_a_duplicate_wake_admit() {
    let sink = Arc::new(InMemoryAgentSegmentSink::new());
    let fx = traced_root(&sink).await;
    for due in [10, 5] {
        let reply = fx
            .apply_task_command(
                wake_admission_command(scheduled_wake_binding(due, ScheduleRevision::INITIAL))
                    .expect("the admission command derives"),
            )
            .await
            .expect("the delivery applies");
        assert!(
            matches!(reply, AgentTaskEntityReply::Applied { .. }),
            "a different wake id commits: {reply:?}"
        );
    }

    let dispositions: Vec<_> = admits(&sink)
        .iter()
        .map(|admit| attribute(admit, SEGMENT_ATTR_WAKE_DISPOSITION).map(str::to_string))
        .collect();
    assert_eq!(
        dispositions,
        vec![Some("admitted".to_string()), Some("duplicate".to_string())],
        "the committed duplicate disposition is counted, as the metric counts it"
    );
}

#[test]
fn admit_wake_without_a_trace_context_decodes_to_an_empty_one() {
    let command = wake_admission_command(scheduled_wake_binding(5, ScheduleRevision::INITIAL))
        .expect("the admission command derives");
    let mut value = serde_json::to_value(&command).expect("the command encodes");
    let fields = value
        .get_mut("admit-wake")
        .and_then(serde_json::Value::as_object_mut)
        .expect("an admit-wake object");
    fields.remove("telemetry");
    // An older build ignores a key it does not know; this build does too.
    fields.insert("added-later".to_string(), serde_json::json!(true));

    let decoded: AgentTaskEntityCommand =
        serde_json::from_value(value).expect("a command written before issue #225 decodes");

    assert_eq!(carried(&decoded), &AgentTelemetryContext::default());
    assert_eq!(decoded, command);
}

#[test]
fn a_trace_context_is_set_only_on_admit_wake() {
    let admission = wake_admission_command(scheduled_wake_binding(5, ScheduleRevision::INITIAL))
        .expect("the admission command derives");
    let wake = match &admission {
        AgentTaskEntityCommand::AdmitWake { binding, .. } => binding.wake_id().clone(),
        _ => unreachable!(),
    };
    let traced = admission.with_telemetry(context(HOST_PARENT));
    assert_eq!(carried(&traced).trace_parent.as_deref(), Some(HOST_PARENT));

    let release = AgentTaskEntityCommand::CompleteWakeOccurrence {
        operation_id: AgentOperationId::new(AgentOperationKind::Command, [TENANT, "release"])
            .expect("an operation id"),
        wake,
    };
    assert_eq!(
        release.clone().with_telemetry(context(HOST_PARENT)),
        release,
        "no other command carries a trace context"
    );
}

#[tokio::test]
async fn an_unwired_task_closes_nothing_and_admits_as_before() {
    let fx = Fixture::new(ScriptedDispatcher::new());
    fx.instantiate_agent().await;
    fx.apply_task_command(with_creation_telemetry(
        continuous_control_creation_command(continuous_goal_mode(wake_policy())),
        context(ROOT_PARENT),
    ))
    .await
    .expect("the root is created");

    let reply = fx
        .apply_task_command(
            wake_admission_command(scheduled_wake_binding(5, ScheduleRevision::INITIAL))
                .expect("the admission command derives")
                .with_telemetry(context(HOST_PARENT)),
        )
        .await
        .expect("the admission applies with no sink wired");
    assert!(matches!(reply, AgentTaskEntityReply::Applied { .. }));
}
