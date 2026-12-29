//! A park is counted, and leaves its segment, only where the run took it
//! (issue #297).
//!
//! A dispatcher that cannot establish an attempt's outcome tells the run the
//! generation is indeterminate. The run may hold another word for that
//! generation by then: another worker's result, another worker's park, or a
//! generation it has moved past. The tell is then no park of this pass, and
//! `parked_indeterminate` and the failed `EffectDispatch` segment used to
//! report one.
//!
//! The reply alone cannot say. Every worker's word for one generation carries
//! the same operation id, so the run answers a second one as a duplicate. A
//! delivery that applies the command again after its first answer was lost is
//! answered as a duplicate too, and there the park is this pass's own. So the
//! dispatcher reads what the run holds, with the fencing token of the claim
//! that said it.
//!
//! In each test a non-idempotent call's worker is lost after `Started`, and
//! the next claim parks the call. The delivery between that claim and the run
//! is staged.

mod common;

use std::sync::Arc;

use common::*;
use rakka_agent::testkit::{DeterministicModelAdapter, InProcessRunResultDelivery};
use rakka_agent::{
    AgentCheckpointKind, AgentDispatchFuture, AgentDispatchPass, AgentDispatchWindow,
    AgentEffectSpec, AgentEntityAuthority, AgentModelTurn, AgentRunEffectDispatcher,
    AgentRunEffectOutcome, AgentRunEffectStatus, AgentRunEntityCommand, AgentRunEntityReply,
    AgentRunResultDelivery, AgentRunScope, AgentRunState, AgentSegmentOperation, AgentTaskContent,
    AgentToolCallId, AgentToolCallRequest, AgentToolId, InMemoryAgentSegmentSink,
    CURRENT_AGENT_LOOP_ADAPTER_VERSION,
};
use rakka_agent_workflow::substrate::OutboxStatus;
use rakka_agent_workflow::{AgentDispatcherFleetSettings, AgentDispatcherWorkerId};

const TOOL: &str = "charge-card";

type Delivery = InProcessRunResultDelivery<RunStore, WorkflowSink>;

/// What reaches the run around the park a [`StagedDelivery`] is handed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stage {
    /// The park, and nothing else.
    Plain,
    /// The park, applied, its answer lost, and then applied again: what a
    /// deployment's delivery does when the run's settle pass loses a write.
    AnswerLost,
    /// Another worker's result first. The park is then a duplicate.
    ResultFirst,
    /// Another worker's result first, with its operation id forgotten since.
    /// The run then refuses the park as stale.
    ResultFirstAndForgotten,
    /// Another worker's park first, under its own fencing token.
    AnotherParkFirst,
    /// The run settles the generation as executed on the park's own delivery,
    /// as it does a handoff send whose transfer its task already answered.
    SettledAsExecuted,
}

struct StagedDelivery {
    inner: Delivery,
    runs: RunStore,
    stage: Stage,
    /// The store the dispatcher reads the run from, taken away once the park
    /// is delivered when set.
    outage: Option<FailingLoadStore<AgentRunState>>,
}

/// `command` with its outcome and fencing token replaced.
fn said_by_another(
    command: &AgentRunEntityCommand,
    outcome: Option<AgentRunEffectOutcome>,
    fence_past: u64,
) -> AgentRunEntityCommand {
    let mut said = command.clone();
    if let AgentRunEntityCommand::RecordEffectResult {
        outcome: told,
        fence,
        ..
    } = &mut said
    {
        if let Some(outcome) = outcome {
            **told = outcome;
        }
        *fence += fence_past;
    }
    said
}

fn charged() -> AgentRunEffectOutcome {
    AgentRunEffectOutcome::Tool {
        call_id: AgentToolCallId::new("call-1").expect("the call id is valid"),
        content: AgentTaskContent::inline(serde_json::json!({ "charged": true }))
            .expect("the result is inline-bounded"),
    }
}

impl AgentRunResultDelivery for StagedDelivery {
    fn deliver<'a>(
        &'a self,
        scope: &'a AgentRunScope,
        command: AgentRunEntityCommand,
    ) -> AgentDispatchFuture<'a, AgentRunEntityReply> {
        Box::pin(async move {
            let command = match self.stage {
                Stage::Plain => command,
                Stage::AnswerLost => {
                    self.inner.deliver(scope, command.clone()).await?;
                    command
                }
                Stage::ResultFirst | Stage::ResultFirstAndForgotten => {
                    let result = said_by_another(&command, Some(charged()), 1);
                    self.inner.deliver(scope, result).await?;
                    if self.stage == Stage::ResultFirstAndForgotten {
                        forget_operations(&self.runs, &scope.persistence_id(), false).await;
                    }
                    command
                }
                Stage::AnotherParkFirst => {
                    self.inner
                        .deliver(scope, said_by_another(&command, None, 1))
                        .await?;
                    command
                }
                Stage::SettledAsExecuted => said_by_another(&command, Some(charged()), 0),
            };
            let reply = self.inner.deliver(scope, command).await;
            if let Some(outage) = &self.outage {
                outage.fail_loads(true);
            }
            reply
        })
    }
}

/// A run whose tool call was lost after `Started`, with its lease lapsed.
async fn a_lost_call() -> AuthorityFixture {
    a_lost_call_among(1).await
}

/// The same, where the turn asked for `calls` calls: the first is the lost
/// one, and the others were never started.
async fn a_lost_call_among(calls: usize) -> AuthorityFixture {
    let turn = (1..=calls).fold(
        AgentModelTurn::new(CURRENT_AGENT_LOOP_ADAPTER_VERSION).with_text("Let me do that."),
        |turn, call| {
            turn.with_tool_call(
                AgentToolCallRequest::new(
                    AgentToolCallId::new(format!("call-{call}")).expect("the call id is valid"),
                    AgentToolId::new(TOOL).expect("the tool id is valid"),
                    serde_json::json!({ "amount": 42 }),
                )
                .expect("the tool call is bounded"),
            )
        },
    );
    let fx = AuthorityFixture::over(
        DeterministicModelAdapter::new()
            .with_turn_for(1, turn)
            .with_turn_for(2, proposing_turn()),
        tool_registry_for_spec(TOOL, &AgentEffectSpec::non_idempotent()),
        None,
    );
    fx.start().await;
    fx.pump_until_tool_ticket().await;
    fx.probe.arm(AgentDispatchWindow::AfterStarted);
    fx.expire_lease();
    assert!(fx.one_pass().await.died, "the first attempt is lost");
    fx.expire_lease();
    fx
}

/// What the pass that parks the lost call reports, and how many failed
/// `EffectDispatch` segments with status `indeterminate` it closed.
async fn the_parking_pass(
    fx: &AuthorityFixture,
    stage: Stage,
    unreadable_after: bool,
) -> (AgentDispatchPass, usize) {
    let segments = Arc::new(InMemoryAgentSegmentSink::new());
    let runs = FailingLoadStore::over(fx.fx.runs.clone());
    let delivery = StagedDelivery {
        inner: InProcessRunResultDelivery::new(
            fx.fx.runs.clone(),
            fx.fx.effects.clone(),
            fx.fx.router.clone(),
            fx.fx.clock.clone(),
        )
        .with_effect_policies(fx.fx.policies.clone()),
        runs: fx.fx.runs.clone(),
        stage,
        outage: unreadable_after.then(|| runs.clone()),
    };
    let mut worker = AgentRunEffectDispatcher::new(
        AgentDispatcherWorkerId::new("worker-two"),
        fx.workflow_store.clone(),
        fx.fleet_store.clone(),
        runs.clone(),
        fx.wf_clock.clone(),
        Arc::new(fx.adapter.clone()),
        Arc::new(fx.tools.clone()),
        Arc::new(AgentEntityAuthority::new(
            fx.fx.agents.clone(),
            fx.authority.clone(),
        )),
        Arc::new(delivery),
    )
    .with_fleet_settings(AgentDispatcherFleetSettings::new(1, LEASE_MS))
    .with_segments(segments.clone());

    let pass = worker
        .claim_and_execute()
        .await
        .unwrap_or_else(|error| panic!("{stage:?}: the pass runs: {error}"));

    let parks = segments
        .segments()
        .iter()
        .filter(|segment| {
            matches!(
                segment.operation,
                AgentSegmentOperation::EffectDispatch { .. }
            ) && segment
                .attributes
                .get("rakka.agent.effect.status")
                .is_some_and(|status| status == AgentRunEffectStatus::Indeterminate.as_label())
        })
        .count();
    (pass, parks)
}

/// The run's word for the lost call, and whether its reconciliation
/// checkpoint is open.
async fn the_run_holds(fx: &AuthorityFixture) -> (Option<AgentRunEffectStatus>, bool) {
    let state = rakka_agent::load_agent_run_state(
        &fx.fx.runs,
        &run_scope(),
        &rakka_agent::AgentSchemaPolicy::default(),
    )
    .await
    .expect("the run state loads")
    .expect("the run exists");
    let held = state.loop_state().expect("the loop is started");
    (
        held.effects()
            .iter()
            .find(|effect| effect.request.tool_call().is_some())
            .map(|effect| effect.status),
        held.open_checkpoints().iter().any(|checkpoint| {
            checkpoint.kind == AgentCheckpointKind::IndeterminateEffectReconciliation
        }),
    )
}

/// The ticket is ended whatever the run answered: it is never claimed again.
async fn the_ticket_is_ended(fx: &AuthorityFixture, call: &rakka_agent::AgentRunEffect) {
    let row = fx.outbox_row(call).await.expect("the ticket's row exists");
    assert_eq!(row.status(), OutboxStatus::Cancelled);
}

#[tokio::test]
async fn a_park_the_run_takes_is_counted_and_leaves_its_segment() {
    for stage in [Stage::Plain, Stage::AnswerLost] {
        let fx = a_lost_call().await;
        let call = fx.effect_at(1).await.expect("the run holds the call");

        let (pass, segments) = the_parking_pass(&fx, stage, false).await;

        assert_eq!((pass.parked_indeterminate, segments), (1, 1), "{stage:?}");
        assert_eq!(
            the_run_holds(&fx).await,
            (Some(AgentRunEffectStatus::Indeterminate), true),
            "{stage:?}"
        );
        the_ticket_is_ended(&fx, &call).await;
    }
}

#[tokio::test]
async fn a_park_told_over_another_workers_result_is_not_counted() {
    for stage in [Stage::ResultFirst, Stage::ResultFirstAndForgotten] {
        let fx = a_lost_call().await;
        let call = fx.effect_at(1).await.expect("the run holds the call");

        let (pass, segments) = the_parking_pass(&fx, stage, false).await;

        assert_eq!((pass.parked_indeterminate, segments), (0, 0), "{stage:?}");
        assert!(
            !the_run_holds(&fx).await.1,
            "{stage:?}: the run holds the other worker's result"
        );
        the_ticket_is_ended(&fx, &call).await;
    }
}

#[tokio::test]
async fn a_park_told_over_another_workers_park_is_not_counted_again() {
    let fx = a_lost_call().await;

    let (pass, segments) = the_parking_pass(&fx, Stage::AnotherParkFirst, false).await;

    assert_eq!((pass.parked_indeterminate, segments), (0, 0));
    assert_eq!(
        the_run_holds(&fx).await,
        (Some(AgentRunEffectStatus::Indeterminate), true),
        "the run is parked once, on the other worker's word"
    );
}

/// The turn has a second call still out, so the run's record keeps the
/// settled one: under this pass's own fencing token, and not parked.
#[tokio::test]
async fn a_tell_the_run_settles_as_executed_is_no_park() {
    let fx = a_lost_call_among(2).await;

    let (pass, segments) = the_parking_pass(&fx, Stage::SettledAsExecuted, false).await;

    assert_eq!(
        (pass.delivered, pass.parked_indeterminate, segments),
        (1, 0, 0),
        "the word is delivered, and the run holds no park"
    );
    assert_eq!(
        the_run_holds(&fx).await,
        (Some(AgentRunEffectStatus::Succeeded), false),
        "the record still holds the call, as executed"
    );
}

/// Reading what the run holds is telemetry's own read. When it fails the pass
/// goes on, and the reply decides: applied is a park, and a duplicate is not.
#[tokio::test]
async fn a_run_that_cannot_be_read_back_fails_no_pass() {
    for (stage, counted) in [(Stage::Plain, 1), (Stage::AnotherParkFirst, 0)] {
        let fx = a_lost_call().await;
        let call = fx.effect_at(1).await.expect("the run holds the call");

        let (pass, segments) = the_parking_pass(&fx, stage, true).await;

        assert_eq!(
            (pass.parked_indeterminate, segments),
            (counted, counted),
            "{stage:?}"
        );
        the_ticket_is_ended(&fx, &call).await;
    }
}
