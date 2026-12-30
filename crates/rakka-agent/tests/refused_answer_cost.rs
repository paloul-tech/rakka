//! A model answer that is refused is charged to its run (issue #358).
//!
//! The provider bills an answer whether or not Rakka takes it. A turn's tokens
//! and cost travelled only with a turn the run could hold, so an answer a
//! guardrail blocked, or one that broke a bound, cost its run nothing. The
//! failure carries them now.
//!
//! Everything here goes through the production dispatcher. How the provider
//! adapter keeps the usage of an answer it cannot map is in `rig.rs`.

mod common;

use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use common::*;
use rakka_agent::testkit::{DeterministicModelAdapter, ScriptedDispatcher};
use rakka_agent::{
    load_agent_run_state, load_agent_task_state, AgentAuthorityRefusal, AgentDispatchError,
    AgentDispatchWindow, AgentEffectSpec, AgentGuardrail, AgentGuardrailBoundary,
    AgentGuardrailChain, AgentGuardrailContext, AgentGuardrailOutcome, AgentGuardrailStage,
    AgentGuardrailStageId, AgentModelAdapter, AgentModelError, AgentModelFuture, AgentModelRequest,
    AgentModelResponseDecision, AgentModelResult, AgentModelRetryPolicy, AgentModelTurn,
    AgentModelUsage, AgentOperationId, AgentOperationKind, AgentRevisionNumber, AgentRun,
    AgentRunEffectKind, AgentRunEffectOutcome, AgentRunEntityCommand, AgentRunStatus,
    AgentSchemaPolicy, AgentSegmentOperation, AgentToolAuthority, InMemoryAgentSegmentSink,
    AGENT_MODEL_TEXT_MAX_LENGTH, CURRENT_AGENT_LOOP_ADAPTER_VERSION,
};
use serde_json::{json, Value};

const TOOL: &str = "charge-card";

/// What every answer here bills: 15 tokens, 3 in cost.
const BILLED: AgentModelUsage = AgentModelUsage {
    input_tokens: 10,
    output_tokens: 5,
    cost_micros: 3,
    cached_input_tokens: None,
    reasoning_tokens: None,
};

/// What `answers` answers come to, in tokens and cost.
const fn answers(answers: u64) -> (u64, u64) {
    (15 * answers, 3 * answers)
}

/// Blocks every model answer.
struct BlockEverything;

impl AgentGuardrail for BlockEverything {
    fn evaluate(&self, _: &AgentGuardrailContext<'_>, _: &Value) -> AgentGuardrailOutcome {
        AgentGuardrailOutcome::Block {
            reason_code: "not-allowed".to_string(),
            evidence: None,
        }
    }
}

/// Lowers the usage the provider reported, which is not a stage's to change:
/// the transform is refused, and with it the answer.
struct LowerTheUsage;

impl AgentGuardrail for LowerTheUsage {
    fn evaluate(&self, _: &AgentGuardrailContext<'_>, content: &Value) -> AgentGuardrailOutcome {
        let mut altered = content.clone();
        altered["usage"] = json!({ "input_tokens": 1, "output_tokens": 1, "cost_micros": 0 });
        AgentGuardrailOutcome::Transform {
            content: altered,
            reason_code: "usage-lowered".to_string(),
        }
    }
}

fn authority() -> AgentToolAuthority {
    AgentToolAuthority::new(tool_registry_for_spec(
        TOOL,
        &AgentEffectSpec::non_idempotent(),
    ))
}

/// An authority that reviews every model answer under `rule`.
fn reviewing(rule: Arc<dyn AgentGuardrail>) -> AgentToolAuthority {
    let chain = AgentGuardrailChain::new(AgentRevisionNumber::INITIAL)
        .with_stage(
            AgentGuardrailStage::new(
                AgentGuardrailStageId::new("response-filter").expect("the stage id is valid"),
                AgentRevisionNumber::INITIAL,
                rule,
            )
            .at_boundary(AgentGuardrailBoundary::ModelResponse)
            .mandatory(),
        )
        .expect("the stage registers");
    authority().with_guardrails(chain)
}

/// An answer that would finish the task, billed.
fn good_answer() -> AgentModelTurn {
    proposing_turn().with_usage(BILLED)
}

/// An answer over the text bound, billed.
fn over_long_answer() -> AgentModelTurn {
    good_answer().with_text("x".repeat(AGENT_MODEL_TEXT_MAX_LENGTH + 1))
}

async fn the_run(fx: &AuthorityFixture) -> AgentRun {
    load_agent_run_state(&fx.fx.runs, &run_scope(), &AgentSchemaPolicy::default())
        .await
        .expect("the run's record reads")
        .and_then(|state| state.run().cloned())
        .expect("the run was assigned")
}

/// What the run was charged, in tokens and cost.
fn charged(run: &AgentRun) -> (u64, u64) {
    let consumed = run.loop_state.budget().consumption();
    (consumed.tokens, consumed.cost_micros)
}

/// What the task's ledger holds as spent, in tokens and cost.
async fn ledger(fx: &AuthorityFixture) -> (u64, u64) {
    fx.fx
        .settle_task_at(&task_scope())
        .await
        .expect("the task settles");
    let state = load_agent_task_state(&fx.fx.tasks, &task_scope(), &AgentSchemaPolicy::default())
        .await
        .expect("the task's record reads")
        .expect("the task's record exists");
    let consumed = *state
        .task()
        .expect("the task was created")
        .escrow
        .consumed();
    (consumed.tokens, consumed.cost_micros)
}

/// The run failed and was charged for `count` answers, and its task's ledger
/// holds the same.
async fn assert_failed_charged(fx: &AuthorityFixture, count: u64) {
    let run = the_run(fx).await;
    assert_eq!(run.status, AgentRunStatus::Failed);
    assert_eq!(charged(&run), answers(count), "the run's own totals");
    assert_eq!(ledger(fx).await, answers(count), "the task's ledger");
}

#[tokio::test]
async fn an_answer_a_guardrail_blocks_is_charged() {
    let fx = AuthorityFixture::new(
        DeterministicModelAdapter::new().with_turn(good_answer()),
        reviewing(Arc::new(BlockEverything)),
        None,
    );
    fx.start().await;
    fx.pump().await;

    assert_eq!(fx.adapter.calls(), 1);
    assert_failed_charged(&fx, 1).await;
}

/// The run is charged what the provider reported, not what the stage wrote.
#[tokio::test]
async fn an_answer_whose_transform_is_refused_is_charged_what_the_provider_reported() {
    let fx = AuthorityFixture::new(
        DeterministicModelAdapter::new().with_turn(good_answer()),
        reviewing(Arc::new(LowerTheUsage)),
        None,
    );
    fx.start().await;
    fx.pump().await;

    assert_failed_charged(&fx, 1).await;
}

/// The adapter hands over a turn that breaks a bound, and the dispatcher
/// refuses it.
#[tokio::test]
async fn an_answer_over_a_bound_is_charged() {
    let fx = AuthorityFixture::new(
        DeterministicModelAdapter::new().with_turn(over_long_answer()),
        authority(),
        None,
    );
    fx.start().await;
    fx.pump().await;

    assert_eq!(fx.adapter.calls(), 1);
    assert_failed_charged(&fx, 1).await;
}

/// An adapter that answers its calls in order, errors included, and declares
/// how many times one call may be tried.
struct InOrder {
    tries: u32,
    calls: AtomicUsize,
    answers: Mutex<VecDeque<AgentModelResult<AgentModelTurn>>>,
    /// The dispatchers' clock, when each call is to outlast its lease.
    outlasts: OnceLock<rakka_agent::testkit::SharedAtomicWorkflowClock>,
}

impl InOrder {
    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

impl AgentModelAdapter for InOrder {
    fn adapter_version(&self) -> AgentRevisionNumber {
        CURRENT_AGENT_LOOP_ADAPTER_VERSION
    }

    fn retry_policy(&self) -> AgentModelRetryPolicy {
        AgentModelRetryPolicy::read_only(self.tries).expect("the policy is valid")
    }

    fn call<'a>(&'a self, _request: &'a AgentModelRequest) -> AgentModelFuture<'a> {
        Box::pin(async move {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if let Some(clock) = self.outlasts.get() {
                clock.advance(LEASE_MS + 1);
            }
            self.answers
                .lock()
                .expect("the answers are not poisoned")
                .pop_front()
                .expect("every call is scripted")
        })
    }
}

/// An answer the adapter itself could not take, and what it billed.
fn refused_by_the_adapter() -> AgentModelError {
    AgentModelError::Provider {
        message: "the answer could not be mapped".to_string(),
    }
    .billed(BILLED)
}

/// A call no provider answered.
fn unanswered() -> AgentModelError {
    AgentModelError::Provider {
        message: "the provider is unavailable".to_string(),
    }
}

/// A world whose model call may be tried `tries` times and is answered by
/// `answers`, in order.
fn answering(
    tries: u32,
    answers: Vec<AgentModelResult<AgentModelTurn>>,
) -> (AuthorityFixture, Arc<InOrder>) {
    let adapter = Arc::new(InOrder {
        tries,
        calls: AtomicUsize::new(0),
        answers: Mutex::new(answers.into()),
        outlasts: OnceLock::new(),
    });
    let fx = AuthorityFixture::new(
        DeterministicModelAdapter::new(),
        authority(),
        Some(
            AgentEffectSpec::read_only()
                .with_max_attempts(tries)
                .expect("the bound is valid"),
        ),
    )
    .with_model_adapter(adapter.clone());
    (fx, adapter)
}

/// The adapter could not map the answer, and said what it billed.
#[tokio::test]
async fn an_answer_the_adapter_refuses_is_charged() {
    let (fx, adapter) = answering(1, vec![Err(refused_by_the_adapter())]);
    fx.start().await;
    fx.pump().await;

    assert_eq!(adapter.calls(), 1);
    assert_failed_charged(&fx, 1).await;
}

/// An error that says nothing of a bill charges nothing.
#[tokio::test]
async fn a_call_no_provider_answered_is_not_charged() {
    let (fx, _) = answering(1, vec![Err(unanswered())]);
    fx.start().await;
    fx.pump().await;

    assert_failed_charged(&fx, 0).await;
}

/// The run hears of the try that spent the last one, and of no earlier one.
#[tokio::test]
async fn a_call_tried_twice_is_charged_for_the_last_try() {
    let (fx, adapter) = answering(
        2,
        vec![Err(refused_by_the_adapter()), Err(refused_by_the_adapter())],
    );
    fx.start().await;
    fx.pump().await;

    assert_eq!(adapter.calls(), 2);
    assert_failed_charged(&fx, 1).await;
}

/// A second try that is taken is charged as any turn is, and the first is not
/// added to it.
#[tokio::test]
async fn a_call_whose_second_try_is_taken_is_charged_its_turn() {
    let (fx, adapter) = answering(2, vec![Err(refused_by_the_adapter()), Ok(good_answer())]);
    fx.start().await;
    fx.pump().await;

    assert_eq!(adapter.calls(), 2);
    let run = the_run(&fx).await;
    assert_eq!(run.status, AgentRunStatus::Completed);
    assert_eq!(charged(&run), answers(1), "the run's own totals");
    assert_eq!(ledger(&fx).await, answers(1), "the task's ledger");
}

/// Each try's span carries what that try billed, so the tries a run is not
/// charged for can still be seen.
#[tokio::test]
async fn the_span_of_each_try_carries_what_it_billed() {
    let segments = Arc::new(InMemoryAgentSegmentSink::new());
    let (fx, _) = answering(
        3,
        vec![
            Err(refused_by_the_adapter()),
            Ok(over_long_answer()),
            Err(unanswered()),
        ],
    );
    let fx = fx.with_dispatch_segments(segments.clone());
    fx.start().await;
    fx.pump().await;

    let tries: Vec<_> = segments
        .segments()
        .iter()
        .filter(|segment| {
            matches!(
                segment.operation,
                AgentSegmentOperation::EffectDispatch {
                    effect_kind: "model-call"
                }
            )
        })
        .map(|segment| segment.usage)
        .collect();
    assert_eq!(tries, vec![Some(BILLED), Some(BILLED), None]);
}

/// A deployment's own review finds the run's agent terminated, and refuses the
/// answer with that. The run winds down as a cancel, and is charged first.
#[tokio::test]
async fn an_answer_refused_because_the_agent_is_terminated_is_charged() {
    let fx = AuthorityFixture::new(
        DeterministicModelAdapter::new().with_turn(good_answer()),
        authority(),
        None,
    )
    .with_answer_review(Arc::new(|| {
        Ok(AgentModelResponseDecision::Refused(
            AgentAuthorityRefusal::agent_terminated("the agent is terminated"),
        ))
    }));
    fx.start().await;
    fx.pump().await;

    let run = the_run(&fx).await;
    assert_eq!(run.status, AgentRunStatus::Cancelled);
    assert_eq!(charged(&run), answers(1), "the run's own totals");
    assert_eq!(ledger(&fx).await, answers(1), "the task's ledger");
}

/// A deployment's own review cannot tell what became of its check. The answer
/// was read before that, so what it billed is known.
#[tokio::test]
async fn an_answer_whose_review_ends_unknown_is_charged() {
    let fx = AuthorityFixture::new(
        DeterministicModelAdapter::new().with_turn(good_answer()),
        authority(),
        None,
    )
    .with_answer_review(Arc::new(|| {
        Err(AgentDispatchError::outcome_unknown(
            "review-timed-out",
            "the review service did not answer",
        ))
    }));
    fx.start().await;
    fx.pump().await;

    assert_failed_charged(&fx, 1).await;
}

/// A limit, not a goal. The only try made was refused, and the run is
/// cancelled before the next. The run is told the call was cancelled, which
/// says nothing of the try, so nothing is charged.
#[tokio::test]
async fn a_run_cancelled_between_two_tries_is_not_charged_for_the_first() {
    let (fx, adapter) = answering(2, vec![Err(refused_by_the_adapter())]);
    fx.start().await;
    fx.settle().await;
    assert_eq!(fx.one_pass().await.failed_attempts, 1);
    cancel(&fx.fx).await;
    fx.pump().await;

    assert_eq!(adapter.calls(), 1);
    let run = the_run(&fx).await;
    assert_eq!(run.status, AgentRunStatus::Cancelled);
    assert_eq!(charged(&run), answers(0));
}

/// A limit, not a goal. The call outlasts its worker's lease, so the worker
/// may not tell the run. The next claim tells it from the ticket's own record,
/// which keeps the failure and not the bill.
#[tokio::test]
async fn an_answer_that_comes_after_the_lease_is_not_charged() {
    let (fx, adapter) = answering(1, vec![Err(refused_by_the_adapter())]);
    adapter
        .outlasts
        .set(fx.wf_clock.clone())
        .expect("the clock is set once");
    fx.start().await;
    fx.settle().await;
    assert_eq!(
        fx.pipeline()
            .pump_run(&run_scope())
            .await
            .expect_err("the lease is over")
            .code(),
        "claim-fenced"
    );
    fx.pump().await;

    assert_eq!(adapter.calls(), 1);
    assert_failed_charged(&fx, 0).await;
}

/// A worker lost once the run was told leaves the ticket to another, which
/// must not charge the run again.
#[tokio::test]
async fn a_worker_lost_after_telling_the_run_does_not_charge_it_twice() {
    let fx = AuthorityFixture::new(
        DeterministicModelAdapter::new()
            .with_turn(good_answer())
            .with_turn(good_answer()),
        reviewing(Arc::new(BlockEverything)),
        None,
    );
    fx.start().await;
    fx.probe.arm(AgentDispatchWindow::AfterResultDelivery);
    fx.pump().await;
    assert_eq!(fx.probe.deaths(), 1, "the worker was lost");
    assert_failed_charged(&fx, 1).await;

    fx.expire_lease();
    fx.pump().await;
    assert_failed_charged(&fx, 1).await;
}

/// The same failure told to the run twice is taken once.
#[tokio::test]
async fn a_failure_told_twice_is_charged_once() {
    let (fx, effect) = with_its_model_call_out().await;
    let told = AgentRunEntityCommand::RecordEffectResult {
        operation_id: effect
            .result_operation_id(&run_scope())
            .expect("the operation id derives"),
        effect_id: effect.effect_id.clone(),
        generation: effect.generation,
        attempt: 1,
        fence: 0,
        outcome: Box::new(
            AgentRunEffectOutcome::failed("guardrail-blocked", "blocked").with_usage(Some(BILLED)),
        ),
    };
    for _ in 0..2 {
        let mut run = fx.run();
        run.recover(fx.now()).await.expect("the run recovers");
        // The second is a duplicate, or finds the run ended.
        let _ = Box::pin(run.apply(told.clone(), &fx.router, fx.now())).await;
    }
    fx.pump().await.expect("the run comes to rest");

    let consumed = consumption(&fx).await;
    assert_eq!(consumed, answers(1));
}

/// A run being cancelled waits for the model call it sent. The call comes back
/// refused, and is charged before the run ends.
#[tokio::test]
async fn a_cancelled_run_is_charged_for_the_answer_it_waited_for() {
    let (fx, _) = with_its_model_call_out().await;
    cancel(&fx).await;
    assert_eq!(consumption(&fx).await, answers(0));

    fx.pump().await.expect("the run comes to rest");
    assert_eq!(
        fx.run_snapshot().await.expect("the run").status,
        AgentRunStatus::Cancelled
    );
    assert_eq!(consumption(&fx).await, answers(1));
}

/// Only a model call's failure is charged: a tool bills no tokens, and what a
/// tool executor says it billed is not a charge the run takes.
#[tokio::test]
async fn a_usage_on_another_kind_of_failure_is_not_charged() {
    let fx = Fixture::new(
        ScriptedDispatcher::new().with_turn(calling(TOOL, json!({ "n": 1 })).with_usage(BILLED)),
    );
    fx.instantiate_agent().await;
    fx.create_task().await;
    settle(&fx).await;
    let call = held(&fx, AgentRunEffectKind::ModelCall).await;
    let answer = Box::pin(fx.dispatcher.answer(&call)).await;
    tell(&fx, &call, answer).await;
    settle(&fx).await;
    let tool = held(&fx, AgentRunEffectKind::ToolCall).await;
    tell(
        &fx,
        &tool,
        AgentRunEffectOutcome::failed("tool-down", "the tool is down").with_usage(Some(BILLED)),
    )
    .await;
    fx.pump().await.expect("the run comes to rest");

    assert_eq!(
        fx.run_snapshot().await.expect("the run").status,
        AgentRunStatus::Failed
    );
    assert_eq!(
        consumption(&fx).await,
        answers(1),
        "the turn's, and no more"
    );
}

/// How a gated call answers: not until the test says so.
struct Gated {
    calls: AtomicUsize,
    entered: [tokio::sync::Notify; 2],
    released: [tokio::sync::Notify; 2],
    bills: [u64; 2],
}

impl AgentModelAdapter for Gated {
    fn adapter_version(&self) -> AgentRevisionNumber {
        CURRENT_AGENT_LOOP_ADAPTER_VERSION
    }

    fn retry_policy(&self) -> AgentModelRetryPolicy {
        AgentModelRetryPolicy::read_only(2).expect("the policy is valid")
    }

    fn call<'a>(&'a self, _request: &'a AgentModelRequest) -> AgentModelFuture<'a> {
        Box::pin(async move {
            let call = self.calls.fetch_add(1, Ordering::SeqCst);
            assert!(call < 2, "two workers call the model, once each");
            self.entered[call].notify_one();
            self.released[call].notified().await;
            Err(unanswered().billed(AgentModelUsage {
                cost_micros: self.bills[call],
                ..AgentModelUsage::default()
            }))
        })
    }
}

/// A call outlives its lease, and a second worker makes it again. The late
/// worker's failure spends the last try and is fenced before it tells the run,
/// so the worker holding the claim tells it, with what its own call billed.
#[tokio::test]
async fn the_worker_that_tells_the_run_charges_what_its_own_call_billed() {
    let adapter = Arc::new(Gated {
        calls: AtomicUsize::new(0),
        entered: [tokio::sync::Notify::new(), tokio::sync::Notify::new()],
        released: [tokio::sync::Notify::new(), tokio::sync::Notify::new()],
        bills: [100, 7],
    });
    let fx = AuthorityFixture::new(
        DeterministicModelAdapter::new(),
        authority(),
        Some(
            AgentEffectSpec::read_only()
                .with_max_attempts(2)
                .expect("the bound is valid"),
        ),
    )
    .with_model_adapter(adapter.clone());
    fx.start().await;
    fx.settle().await;
    let mut late = fx.worker("worker-late", fx.tools.clone(), None);
    let mut current = fx.worker("worker-current", fx.tools.clone(), None);
    let late_done = tokio::sync::Notify::new();

    let late_pass = async {
        let pass = late.pump_run(&run_scope()).await;
        late_done.notify_one();
        pass
    };
    let current_pass = async {
        adapter.entered[0].notified().await;
        fx.wf_clock.advance(LEASE_MS + 1);
        current.claim_and_execute().await
    };
    let order = async {
        adapter.entered[1].notified().await;
        adapter.released[0].notify_one();
        late_done.notified().await;
        adapter.released[1].notify_one();
    };
    let (late_pass, current_pass, ()) =
        tokio::time::timeout(std::time::Duration::from_secs(30), async {
            tokio::join!(late_pass, current_pass, order)
        })
        .await
        .expect("both workers call the model, and both passes end");

    assert_eq!(
        late_pass
            .expect_err("the late worker's fleet write is fenced")
            .code(),
        "claim-fenced"
    );
    assert_eq!(
        current_pass
            .expect("a claim whose row is finished is over")
            .delivered,
        1
    );
    fx.pump().await;
    assert_eq!(charged(&the_run(&fx).await), (0, 7));
}

/// A run whose model call is out, answered by a turn over a bound once the
/// fixture's own dispatcher gets to it.
async fn with_its_model_call_out() -> (Fixture, rakka_agent::AgentRunEffect) {
    let fx = Fixture::new(ScriptedDispatcher::new().with_turn(over_long_answer()));
    fx.instantiate_agent().await;
    fx.create_task().await;
    settle(&fx).await;
    let effect = held(&fx, AgentRunEffectKind::ModelCall).await;
    (fx, effect)
}

/// Settles the task and the run, which sends the calls the run owes and
/// answers none.
async fn settle(fx: &Fixture) {
    fx.settle_task_at(&task_scope())
        .await
        .expect("the task settles");
    let mut run = fx.run();
    run.recover(fx.now()).await.expect("the run recovers");
    run.settle_side_effects(&fx.router, fx.now())
        .await
        .expect("the run settles");
}

/// The run's one call of `kind`.
async fn held(fx: &Fixture, kind: AgentRunEffectKind) -> rakka_agent::AgentRunEffect {
    load_agent_run_state(&fx.runs, &run_scope(), &AgentSchemaPolicy::default())
        .await
        .expect("the run's record reads")
        .and_then(|state| state.run().cloned())
        .expect("the run was assigned")
        .loop_state
        .effects()
        .iter()
        .find(|effect| effect.kind() == kind)
        .cloned()
        .expect("the run holds the call")
}

/// Tells the run what became of one call.
async fn tell(fx: &Fixture, effect: &rakka_agent::AgentRunEffect, outcome: AgentRunEffectOutcome) {
    let command = AgentRunEntityCommand::RecordEffectResult {
        operation_id: effect
            .result_operation_id(&run_scope())
            .expect("the operation id derives"),
        effect_id: effect.effect_id.clone(),
        generation: effect.generation,
        attempt: effect.attempts.saturating_add(1),
        fence: 0,
        outcome: Box::new(outcome),
    };
    let mut run = fx.run();
    run.recover(fx.now()).await.expect("the run recovers");
    Box::pin(run.apply(command, &fx.router, fx.now()))
        .await
        .expect("the outcome is taken");
}

/// What the run was charged, in tokens and cost.
async fn consumption(fx: &Fixture) -> (u64, u64) {
    let consumed = fx
        .run_snapshot()
        .await
        .expect("the run")
        .budget
        .consumption();
    (consumed.tokens, consumed.cost_micros)
}

/// A person cancels the run.
async fn cancel<S>(fx: &Fixture<DeterministicModelAdapter, S>)
where
    S: rakka_agent::AgentRunEffectSink + Clone,
{
    let mut run = fx.run();
    run.recover(fx.now()).await.expect("the run recovers");
    let command = AgentRunEntityCommand::Cancel {
        operation_id: AgentOperationId::for_agent(
            AgentOperationKind::Cancellation,
            &agent_scope(),
            "stop",
        )
        .expect("the operation id derives"),
        reason: "operator".to_string(),
    };
    Box::pin(run.apply(command, &fx.router, fx.now()))
        .await
        .expect("the cancel is taken");
}
