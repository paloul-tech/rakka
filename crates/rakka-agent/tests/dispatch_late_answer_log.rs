//! A late answer that is not acted on leaves a log line (issue #297).
//!
//! A claim whose lease lapsed while the dispatch authority or the reconciler
//! answered ends out of lease and acts on nothing (issues #207 and #212). The
//! pass counts it in `AgentDispatchPass::lapsed`, which does not say which
//! effect it was, or that a grant or an "executed" finding was thrown away.
//! The log line names the effect, its generation and the answer.
//!
//! The capture is one buffer for the whole binary, and every fixture's
//! effects have the same ids, so the tests take turns.

mod common;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use common::*;
use rakka_agent::testkit::{
    CapturingSubscriber, DeterministicModelAdapter, InProcessRunResultDelivery,
    RecordingToolExecutor, ScriptedReconciler, SharedAtomicWorkflowClock,
};
use rakka_agent::{
    AgentAuthorityRefusal, AgentDispatchAuthority, AgentDispatchDecision, AgentDispatchFuture,
    AgentDispatchPass, AgentEffectReconciler, AgentEffectSafetyClass, AgentEffectSpec,
    AgentEntityAuthority, AgentModelRetryPolicy, AgentModelTurn, AgentReconciliationFinding,
    AgentReconciliationProtocolRef, AgentRunEffect, AgentRunEffectDispatcher,
    AgentRunEffectOutcome, AgentRunScope, AgentRunState, AgentTaskContent, AgentToolCallId,
    AgentToolCallRequest, AgentToolId, CURRENT_AGENT_LOOP_ADAPTER_VERSION,
};
use rakka_agent_workflow::{
    AgentDispatcherFleetSettings, AgentDispatcherWorkerId, AgentTimestampMillis,
};

const TOOL: &str = "charge-card";
const LATE_AUTHORITY: &str = "the dispatch authority answered after the claim's lease lapsed";
const LATE_FINDING: &str = "the reconciler answered after the claim's lease lapsed";
const LATE_REFUSAL: &str = "the attempt was refused after the claim's lease lapsed";
/// Text an application puts in a refusal's message or a tool's result. None
/// of it may reach the log.
const CONTENT: &str = "content-that-stays-out-of-the-log";

/// One test at a time: see the file's own notes.
static TURN: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Moves the clock past the lease once, before the first answer.
struct Late {
    clock: SharedAtomicWorkflowClock,
    pending: AtomicBool,
}

impl Late {
    fn on(fx: &AuthorityFixture) -> Self {
        Self {
            clock: fx.wf_clock.clone(),
            pending: AtomicBool::new(true),
        }
    }

    fn outlast_the_lease(&self) {
        if self.pending.swap(false, Ordering::SeqCst) {
            self.clock.advance(LEASE_MS + 1);
        }
    }
}

/// The fixture's authority, or `refusal`, answering late once when given.
struct Authority {
    inner: Arc<dyn AgentDispatchAuthority>,
    late: Option<Late>,
    refusal: Option<AgentAuthorityRefusal>,
}

impl AgentDispatchAuthority for Authority {
    fn authorize<'a>(
        &'a self,
        scope: &'a AgentRunScope,
        run: &'a AgentRunState,
        intent: &'a AgentRunEffect,
        attempt: u32,
        now: AgentTimestampMillis,
    ) -> AgentDispatchFuture<'a, AgentDispatchDecision> {
        Box::pin(async move {
            let decision = match &self.refusal {
                Some(refusal) => AgentDispatchDecision::Refused(refusal.clone()),
                None => {
                    self.inner
                        .authorize(scope, run, intent, attempt, now)
                        .await?
                }
            };
            if let Some(late) = &self.late {
                late.outlast_the_lease();
            }
            Ok(decision)
        })
    }

    fn review_tool_response<'a>(
        &'a self,
        scope: &'a AgentRunScope,
        intent: &'a AgentRunEffect,
        tool: Option<&'a AgentToolId>,
        content: AgentTaskContent,
    ) -> AgentDispatchFuture<'a, rakka_agent::AgentToolResponseDecision> {
        self.inner
            .review_tool_response(scope, intent, tool, content)
    }

    fn review_model_response<'a>(
        &'a self,
        scope: &'a AgentRunScope,
        intent: &'a AgentRunEffect,
        turn: AgentModelTurn,
    ) -> AgentDispatchFuture<'a, rakka_agent::AgentModelResponseDecision> {
        self.inner.review_model_response(scope, intent, turn)
    }
}

/// A reconciler whose first answer comes late when `late` is given.
struct Reconciler {
    answers: ScriptedReconciler,
    late: Option<Late>,
}

impl AgentEffectReconciler for Reconciler {
    fn reconcile<'a>(
        &'a self,
        protocol: &'a AgentReconciliationProtocolRef,
        scope: &'a AgentRunScope,
        effect: &'a AgentRunEffect,
    ) -> AgentDispatchFuture<'a, AgentReconciliationFinding> {
        Box::pin(async move {
            if let Some(late) = &self.late {
                late.outlast_the_lease();
            }
            self.answers.reconcile(protocol, scope, effect).await
        })
    }
}

/// A run whose tool call of `spec` is ready to claim.
async fn a_ready_call(spec: &AgentEffectSpec, tools: RecordingToolExecutor) -> AuthorityFixture {
    let mut fx = AuthorityFixture::over(
        DeterministicModelAdapter::new()
            .with_turn_for(
                1,
                AgentModelTurn::new(CURRENT_AGENT_LOOP_ADAPTER_VERSION)
                    .with_text("Let me do that.")
                    .with_tool_call(
                        AgentToolCallRequest::new(
                            AgentToolCallId::new("call-1").expect("the call id is valid"),
                            AgentToolId::new(TOOL).expect("the tool id is valid"),
                            serde_json::json!({ "amount": 42 }),
                        )
                        .expect("the tool call is bounded"),
                    ),
            )
            .with_turn_for(2, proposing_turn()),
        tool_registry_for_spec(TOOL, spec),
        None,
    );
    fx.tools = tools;
    fx.start().await;
    fx.pump_until_tool_ticket().await;
    fx.expire_lease();
    fx.settle().await;
    fx
}

/// A reconcileable call whose first attempt failed, so the next claim asks
/// the reconciler.
async fn a_call_to_reconcile() -> AuthorityFixture {
    let spec = AgentEffectSpec::reconcileable(
        AgentReconciliationProtocolRef::new("payment-ledger").expect("the ref is valid"),
        3,
    )
    .expect("the spec is valid");
    let fx = a_ready_call(
        &spec,
        RecordingToolExecutor::new().with_failure(TOOL, "upstream-unavailable", "later"),
    )
    .await;
    assert_eq!(fx.one_pass().await.failed_attempts, 1);
    fx.expire_lease();
    fx.settle().await;
    fx
}

/// One pass of a worker with `authority` and `reconciler`, and the warnings
/// it logged with `message`.
async fn a_pass(
    fx: &AuthorityFixture,
    logs: &CapturingSubscriber,
    message: &str,
    late_authority: bool,
    refusal: Option<AgentAuthorityRefusal>,
    reconciler: Option<Reconciler>,
) -> (AgentDispatchPass, Vec<String>) {
    let authority = Authority {
        inner: Arc::new(AgentEntityAuthority::new(
            fx.fx.agents.clone(),
            fx.authority.clone(),
        )),
        late: late_authority.then(|| Late::on(fx)),
        refusal,
    };
    let mut worker = AgentRunEffectDispatcher::new(
        AgentDispatcherWorkerId::new("worker-late"),
        fx.workflow_store.clone(),
        fx.fleet_store.clone(),
        fx.fx.runs.clone(),
        fx.wf_clock.clone(),
        Arc::new(fx.adapter.clone()),
        Arc::new(fx.tools.clone()),
        Arc::new(authority),
        Arc::new(
            InProcessRunResultDelivery::new(
                fx.fx.runs.clone(),
                fx.fx.effects.clone(),
                fx.fx.router.clone(),
                fx.fx.clock.clone(),
            )
            .with_effect_policies(fx.fx.policies.clone()),
        ),
    )
    .with_fleet_settings(AgentDispatcherFleetSettings::new(16, LEASE_MS));
    if let Some(reconciler) = reconciler {
        worker = worker.with_reconciler(Arc::new(reconciler));
    }
    logs.clear();
    let pass = worker.pump_run(&run_scope()).await.expect("the pass runs");
    let events = logs.events();
    assert!(
        !events.iter().any(|event| event.contains(CONTENT)),
        "no application content is logged: {events:?}"
    );
    let warned = events
        .into_iter()
        .filter(|event| event.contains(&format!("|WARN|{message}")))
        .collect();
    (pass, warned)
}

/// Asserts `warned` is one line, naming `call` and saying `answer`.
fn assert_names(warned: &[String], call: &AgentRunEffect, answer: &str) {
    assert_eq!(warned.len(), 1, "one line for the one answer: {warned:?}");
    for field in [
        format!("effect_id=\"{}\"", call.effect_id.as_str()),
        format!("generation={}", call.generation),
        format!("answer=\"{answer}\""),
        "worker=\"worker-late\"".to_string(),
        "fence=".to_string(),
    ] {
        assert!(
            warned[0].contains(&field),
            "the line says {field}: {}",
            warned[0]
        );
    }
}

#[tokio::test]
async fn a_late_grant_is_logged_with_the_call_it_was_for() {
    let _turn = TURN.lock().await;
    let logs = CapturingSubscriber::install_global();
    let fx = a_ready_call(
        &AgentEffectSpec::non_idempotent(),
        RecordingToolExecutor::new(),
    )
    .await;
    let call = fx.effect_at(1).await.expect("the run holds the call");

    let (pass, warned) = a_pass(&fx, &logs, LATE_AUTHORITY, true, None, None).await;

    assert_eq!((pass.lapsed, pass.invoked), (1, 0));
    assert_names(&warned, &call, "granted");
}

#[tokio::test]
async fn a_late_refusal_is_logged_with_its_code_and_not_its_message() {
    let _turn = TURN.lock().await;
    let logs = CapturingSubscriber::install_global();
    let fx = a_ready_call(
        &AgentEffectSpec::non_idempotent(),
        RecordingToolExecutor::new(),
    )
    .await;
    let call = fx.effect_at(1).await.expect("the run holds the call");

    let (pass, warned) = a_pass(
        &fx,
        &logs,
        LATE_AUTHORITY,
        true,
        Some(AgentAuthorityRefusal::of("tool-revoked", CONTENT)),
        None,
    )
    .await;

    assert_eq!((pass.lapsed, pass.delivered), (1, 0));
    assert_names(&warned, &call, "refused");
    assert!(warned[0].contains("code=\"tool-revoked\""), "{}", warned[0]);
}

#[tokio::test]
async fn a_late_finding_is_logged_with_what_was_found() {
    let _turn = TURN.lock().await;
    let logs = CapturingSubscriber::install_global();
    let executed = AgentReconciliationFinding::Executed {
        outcome: Box::new(AgentRunEffectOutcome::Tool {
            call_id: AgentToolCallId::new("call-1").expect("the call id is valid"),
            content: AgentTaskContent::inline(serde_json::json!({ "note": CONTENT }))
                .expect("the result is inline-bounded"),
        }),
    };
    for (finding, answer) in [
        (executed, "executed"),
        (AgentReconciliationFinding::NotExecuted, "not-executed"),
        (AgentReconciliationFinding::Unknown, "unknown"),
    ] {
        let fx = a_call_to_reconcile().await;
        let call = fx.effect_at(1).await.expect("the run holds the call");

        let (pass, warned) = a_pass(
            &fx,
            &logs,
            LATE_FINDING,
            false,
            None,
            Some(Reconciler {
                answers: ScriptedReconciler::new().with_finding(finding),
                late: Some(Late::on(&fx)),
            }),
        )
        .await;

        assert_eq!((pass.lapsed, pass.delivered), (1, 0), "{answer}");
        assert_names(&warned, &call, answer);
    }
}

/// A model call's policy conflict is the dispatcher's own refusal, which it
/// makes before any authority is asked. Met on a lapsed lease it is thrown
/// away as a late answer is, and leaves a line too.
#[tokio::test]
async fn a_late_policy_conflict_is_logged_with_its_code() {
    let _turn = TURN.lock().await;
    let logs = CapturingSubscriber::install_global();
    let fx = AuthorityFixture::over(
        DeterministicModelAdapter::new()
            .with_turn(proposing_turn())
            .with_retry_policy(AgentModelRetryPolicy {
                safety_class: AgentEffectSafetyClass::NonIdempotent,
                max_attempts: 1,
            })
            .expect("the adapter policy is valid"),
        tool_registry_for_spec(TOOL, &AgentEffectSpec::non_idempotent()),
        Some(
            AgentEffectSpec::read_only()
                .with_max_attempts(3)
                .expect("the spec is valid"),
        ),
    );
    fx.start().await;
    fx.settle().await;
    let call = fx.effect_at(0).await.expect("the run holds the model call");
    let mut worker = fx.pipeline();
    worker
        .register_run(&run_scope())
        .await
        .expect("the registration runs");
    let clock = fx.wf_clock.clone();
    fx.workflow_store.before_next_load(Box::new(move || {
        Box::pin(async move { clock.advance(LEASE_MS + 1) })
    }));
    logs.clear();

    let pass = worker.claim_and_execute().await.expect("the pass runs");

    assert_eq!((pass.lapsed, pass.delivered), (1, 0));
    let warned: Vec<String> = logs
        .events()
        .into_iter()
        .filter(|event| event.contains(&format!("|WARN|{LATE_REFUSAL}")))
        .collect();
    assert_eq!(warned.len(), 1, "{warned:?}");
    for field in [
        format!("effect_id=\"{}\"", call.effect_id.as_str()),
        format!("generation={}", call.generation),
        "code=\"model-policy-conflict\"".to_string(),
    ] {
        assert!(warned[0].contains(&field), "{field}: {}", warned[0]);
    }
}

/// An answer inside the lease is acted on and logs nothing.
#[tokio::test]
async fn an_answer_inside_the_lease_logs_nothing() {
    let _turn = TURN.lock().await;
    let logs = CapturingSubscriber::install_global();
    let fx = a_call_to_reconcile().await;
    let on_time = |answers: ScriptedReconciler| Reconciler {
        answers,
        late: None,
    };

    let (pass, warned) = a_pass(
        &fx,
        &logs,
        "",
        false,
        None,
        Some(on_time(
            ScriptedReconciler::new().with_finding(AgentReconciliationFinding::NotExecuted),
        )),
    )
    .await;

    assert_eq!((pass.lapsed, pass.invoked), (0, 1));
    assert_eq!(warned, Vec::<String>::new());
}
