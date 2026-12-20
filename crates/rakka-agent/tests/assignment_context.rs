//! A run's trace context is the context of the assignment that created it
//! (issue #224, [specification 17.5](../../docs/plans/rakka-agent/spec.md)).
//!
//! The run used to record the context of every assignment exchange it was
//! handed, whatever it answered: a refused generation's context, or a repeat
//! of its own assignment under another context, became the run's, and every
//! segment and derived span identity afterwards followed it. Neither path is
//! reachable through upstream's own task entity, so these proofs build the
//! assignments themselves.

mod common;

use common::*;
use rakka_agent::testkit::ScriptedDispatcher;
use rakka_agent::{AgentAssignmentGeneration, AgentExchangeReply, AgentExchangeStatus};
use rakka_agent_workflow::AgentTelemetryContext;

const INGRESS_PARENT: &str = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";
const OTHER_PARENT: &str = "00-4ef7651916cd43dd8448eb211c8031a0-f7ad6b7169203335-01";

fn context(trace_parent: &str) -> AgentTelemetryContext {
    AgentTelemetryContext {
        trace_parent: Some(trace_parent.to_string()),
        ..AgentTelemetryContext::default()
    }
}

/// Delivers one exchange through a facade of its own and returns its reply.
async fn deliver_reply(
    fixture: &Fixture,
    envelope: &rakka_agent::AgentExchangeEnvelope,
) -> AgentExchangeReply {
    let mut run = fixture.run();
    run.recover(fixture.now()).await.expect("recover");
    run.accept(envelope, &fixture.router, fixture.now())
        .await
        .expect("the delivery is answered")
}

fn refused_with(reply: &AgentExchangeReply) -> Option<&str> {
    match reply.result().status() {
        AgentExchangeStatus::Rejected { code, .. } => Some(code.as_str()),
        _ => None,
    }
}

/// A run whose assignment carried the ingress context.
async fn traced_run() -> Fixture {
    let fixture = Fixture::new(ScriptedDispatcher::new());
    fixture.instantiate_agent().await;
    fixture.create_task_traced(context(INGRESS_PARENT)).await;
    assert_eq!(
        run_context(&fixture).await.trace_parent.as_deref(),
        Some(INGRESS_PARENT),
        "the creating assignment's context is the run's"
    );
    fixture
}

/// An assignment for another generation is refused, and the refused
/// message's context does not become the run's.
#[tokio::test]
async fn a_refused_generation_leaves_the_runs_trace_context() {
    let fixture = traced_run().await;
    let before = run_context(&fixture).await;

    let reply = deliver_reply(
        &fixture,
        &assignment_envelope(&fixture, AgentAssignmentGeneration::new(2))
            .with_telemetry(context(OTHER_PARENT)),
    )
    .await;

    assert_eq!(refused_with(&reply), Some("run-generation-conflict"));
    assert_eq!(run_context(&fixture).await, before);
}

/// The run's own assignment, re-sent past the journal's window under another
/// context, is answered with the original acceptance by a transition that
/// runs again, and leaves the run's context as it was.
#[tokio::test]
async fn the_same_generation_sent_again_leaves_the_runs_trace_context() {
    let fixture = traced_run().await;
    let before = run_context(&fixture).await;
    forget_exchanges(&fixture).await;

    let reply = deliver_reply(
        &fixture,
        &assignment_envelope(&fixture, AgentAssignmentGeneration::new(1))
            .with_telemetry(context(OTHER_PARENT)),
    )
    .await;

    assert!(reply.result().is_accepted(), "{:?}", reply.result());
    assert!(
        !reply.is_replayed(),
        "past the window the transition runs again, not the journal"
    );
    assert_eq!(run_context(&fixture).await, before);
}

/// A run created without a trace context takes none from a later
/// assignment, whether a repeat of its own or another generation's: an
/// entity never invents a context, and it adopts none after the fact.
#[tokio::test]
async fn a_run_created_without_a_context_takes_none_from_a_later_assignment() {
    let fixture = Fixture::new(ScriptedDispatcher::new());
    fixture.instantiate_agent().await;
    fixture.create_task().await;
    assert_eq!(
        run_context(&fixture).await,
        AgentTelemetryContext::default()
    );

    forget_exchanges(&fixture).await;
    let repeat = deliver_reply(
        &fixture,
        &assignment_envelope(&fixture, AgentAssignmentGeneration::new(1))
            .with_telemetry(context(OTHER_PARENT)),
    )
    .await;
    assert!(repeat.result().is_accepted(), "{:?}", repeat.result());
    assert!(!repeat.is_replayed());
    assert_eq!(
        run_context(&fixture).await,
        AgentTelemetryContext::default()
    );

    let refused = deliver_reply(
        &fixture,
        &assignment_envelope(&fixture, AgentAssignmentGeneration::new(2))
            .with_telemetry(context(OTHER_PARENT)),
    )
    .await;
    assert_eq!(refused_with(&refused), Some("run-generation-conflict"));
    assert_eq!(
        run_context(&fixture).await,
        AgentTelemetryContext::default()
    );
}

/// An assignment of generation 1 under `definition`, otherwise the fixture's.
fn assignment_under(
    fixture: &Fixture,
    definition: rakka_agent::AgentTaskDefinition,
) -> rakka_agent::AgentExchangeEnvelope {
    let generation = AgentAssignmentGeneration::new(1);
    let assignment = rakka_agent::AgentRunAssignment {
        task: task_scope(),
        run: run_scope(),
        generation,
        definition,
        input: rakka_agent::AgentTaskContent::inline(serde_json::json!({ "ticket": 1 }))
            .expect("the content is inline-bounded"),
        goal: None,
        budget: rakka_agent::AgentBudgetGrant::unbounded(),
        agent_definition_revision: rakka_agent::AgentRevisionNumber::new(1),
        agent_settings_revision: rakka_agent::AgentRevisionNumber::new(1),
        delegation: None,
        assigned_at: fixture.now(),
    };
    let payload = rakka_agent::AgentExchangePayload::encode(
        rakka_agent::AGENT_RUN_ASSIGNMENT_PAYLOAD_TYPE,
        &assignment,
    )
    .expect("the assignment encodes");
    let operation_id = rakka_agent::assignment_operation_id(&task_scope(), generation)
        .expect("the operation id derives");
    rakka_agent::AgentExchangeEnvelope::new(
        operation_id.clone(),
        rakka_agent::AgentExchangeKind::Assignment,
        rakka_agent::AgentEntityAddress::Task(task_scope()),
        rakka_agent::AgentEntityAddress::Run(run_scope()),
        payload,
        rakka_agent_workflow::AgentCorrelationId::new(operation_id.as_str()),
        fixture.now(),
    )
    .expect("the envelope is valid")
}

/// The fixture definition with a description of `description` bytes and
/// `rules` one-of result rules, each at its widest.
fn padded_definition(rules: usize, description: usize) -> rakka_agent::AgentTaskDefinition {
    let mut definition = task_definition();
    definition.description = "x".repeat(description);
    for rule in 0..rules {
        let values = (0..rakka_agent::AGENT_TASK_RULE_ONE_OF_MAX_VALUES)
            .map(|value| format!("{rule:02}-{value:02}-{}", "v".repeat(250)))
            .collect();
        definition = definition.with_result_rule(rakka_agent::AgentTaskResultRule::new(
            rakka_agent::AgentTaskRuleId::new(format!("pad-{rule}")).expect("the rule id is valid"),
            rakka_agent::AgentTaskResultCheck::OneOf {
                pointer: format!("/{}", "p".repeat(200)),
                values,
            },
        ));
    }
    definition
}

/// What a fresh run does with an assignment under `definition` and, when
/// given, `telemetry`: the accepted record's size in bytes, or the code it was
/// refused under.
async fn assign(
    definition: rakka_agent::AgentTaskDefinition,
    telemetry: Option<AgentTelemetryContext>,
) -> Result<usize, String> {
    let fixture = Fixture::new(ScriptedDispatcher::new());
    fixture.instantiate_agent().await;
    let mut envelope = assignment_under(&fixture, definition);
    if let Some(telemetry) = telemetry {
        envelope = envelope.with_telemetry(telemetry);
    }
    let reply = deliver_reply(&fixture, &envelope).await;
    if let Some(code) = refused_with(&reply) {
        return Err(code.to_string());
    }
    assert!(reply.result().is_accepted(), "{:?}", reply.result());
    let mut run = fixture.run();
    run.recover(fixture.now()).await.expect("recover");
    Ok(run
        .state()
        .expect("the state reads")
        .run()
        .expect("the run exists")
        .materialized_size_bytes())
}

/// A trace context at the limit: what the gate keeps of a very wide one.
fn full_context() -> AgentTelemetryContext {
    let trace_state = format!("a={},b={}", "x".repeat(254), "y".repeat(252));
    let wide = AgentTelemetryContext {
        trace_parent: Some(INGRESS_PARENT.to_string()),
        trace_state: Some(trace_state.clone()),
        span_links: (0..8)
            .map(|index| rakka_agent_workflow::AgentSpanLink {
                trace_id: "0af7651916cd43dd8448eb211c80319c".to_string(),
                span_id: format!("00f067aa0ba9{index:04x}"),
                trace_state: Some(trace_state.clone()),
                attributes: rakka_agent_workflow::AgentAttributes::new(),
            })
            .collect(),
        ..AgentTelemetryContext::default()
    };
    let full = rakka_agent::sanitize_agent_telemetry_context(wide);
    let bytes = serde_json::to_vec(&full).expect("encodes").len();
    assert!(
        bytes > rakka_agent::AGENT_TELEMETRY_CONTEXT_MAX_BYTES - 1024,
        "the context is a full one ({bytes} bytes)"
    );
    full
}

/// Whether a run is accepted is a question about its record without the
/// context: the size check runs first and the context is recorded after it,
/// so a trace context never turns an accepted assignment into a refused one,
/// however full it is.
///
/// Only the accepting half is reachable here. An assignment travels in an
/// exchange payload held to `AGENT_EXCHANGE_PAYLOAD_MAX_BYTES` (32 KiB), so a
/// freshly accepted record stays far below the acceptance limit (the
/// materialized maximum less the growth reserve, 80 KiB) and no assignment,
/// padded or not, is refused `run-state-too-large`.
#[tokio::test]
async fn a_trace_context_never_decides_whether_a_run_is_accepted() {
    let limit = rakka_agent::AGENT_RUN_MATERIALIZED_MAX_BYTES
        - rakka_agent::AGENT_RUN_STATE_GROWTH_RESERVE_BYTES;
    // As large a definition as the payload cap lets through.
    let definition = padded_definition(3, 1024);

    let bare = assign(definition.clone(), None)
        .await
        .expect("accepted without a context");
    let traced = assign(definition, Some(full_context()))
        .await
        .expect("accepted with a full context");

    assert!(bare < limit);
    assert!(
        traced > bare,
        "the full context is in the accepted record, and did not decide it"
    );
}
