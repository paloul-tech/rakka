//! The dependents registry
//! ([specification 9.2](../../../docs/plans/rakka-agent/spec.md), the sending
//! half deferred from slice 4.6 to 5.4): a dependent registers its forward
//! edge with the upstream in the same compare-and-set that declares it, the
//! upstream walks its bounded registry at terminalization to owe each
//! dependent its outcome, and every leg is sender-fenced, deduplicated, and
//! answerable past the journal's bounded window.

mod common;

use std::sync::Arc;

use common::{task_definition, task_scope, tenant, Fixture, TASK, TENANT};
use rakka_agent::testkit::{DeterministicModelAdapter, ScriptedDispatcher};
use rakka_agent::{
    agent_task_operational_snapshot, agent_task_struggle_signals, dependency_outcome_operation_id,
    dependency_registration_operation_id, human_result_operation_id, load_agent_task_state,
    AgentDependencyFailurePolicy, AgentDependencyOutcomeNotice, AgentDependencyRegistration,
    AgentEntityAddress, AgentExchangeEnvelope, AgentExchangeKind, AgentExchangePayload,
    AgentExchangeState, AgentHumanResultSubmission, AgentOperationId, AgentRevisionNumber,
    AgentSchemaPolicy, AgentStrugglePolicy, AgentStruggleSignalKind, AgentTaskContent,
    AgentTaskCreation, AgentTaskDependency, AgentTaskDependencyDeclaration,
    AgentTaskDependencyOutcome, AgentTaskEntityCommand, AgentTaskEntityStore, AgentTaskHistoryKind,
    AgentTaskId, AgentTaskOwnership, AgentTaskScope, AgentTaskState, AgentTaskStatus,
    AgentTaskTerminalReason, AGENT_DEPENDENCY_OUTCOME_PAYLOAD_TYPE,
    AGENT_DEPENDENCY_REGISTRATION_PAYLOAD_TYPE, AGENT_TASK_MAX_DEPENDENCIES,
    AGENT_TASK_MAX_DEPENDENTS, METRIC_AGENT_EXCHANGE_UNSETTLEABLE,
};
use rakka_agent_workflow::{AgentCausationId, AgentCorrelationId, AgentTimestampMillis};
use rakka_core::InMemoryMetricsRecorder;
use serde_json::json;

const UPSTREAM: &str = "human-upstream";

fn upstream_scope() -> AgentTaskScope {
    AgentTaskScope::new(
        tenant(),
        AgentTaskId::new(UPSTREAM).expect("the task id is valid"),
    )
    .expect("the scope is valid")
}

fn scope_for(task: &str) -> AgentTaskScope {
    AgentTaskScope::new(
        tenant(),
        AgentTaskId::new(task).expect("the task id is valid"),
    )
    .expect("the scope is valid")
}

fn creation(
    task: &str,
    human: bool,
    dependencies: Vec<AgentTaskDependencyDeclaration>,
) -> AgentTaskEntityCommand {
    let definition = if human {
        task_definition().with_ownership(AgentTaskOwnership::Human)
    } else {
        task_definition()
    };
    AgentTaskEntityCommand::Create {
        operation_id: AgentOperationId::new(
            rakka_agent::AgentOperationKind::TaskCreation,
            [TENANT, task, "1"],
        )
        .expect("the operation id derives"),
        creation: Box::new(AgentTaskCreation {
            definition,
            input: AgentTaskContent::inline(json!({ "ticket": 1 }))
                .expect("the input is inline-bounded"),
            assignee: None,
            team: None,
            goal: None,
            goal_mode: Default::default(),
            goal_spec: None,
            parent: None,
            dependencies,
            escrow: None,
            wake: None,
            delegation: None,
            telemetry: Default::default(),
        }),
    }
}

fn fixture() -> Fixture {
    Fixture::new(ScriptedDispatcher::with_adapter(
        DeterministicModelAdapter::new(),
    ))
}

async fn state_at(fx: &Fixture, scope: &AgentTaskScope) -> AgentTaskState {
    load_agent_task_state(&fx.tasks, scope, &AgentSchemaPolicy::default())
        .await
        .expect("the state loads")
        .expect("the task exists")
}

/// Delivers one hand-built exchange and returns its refusal code, if any.
async fn deliver_to_task(
    fx: &Fixture,
    scope: &AgentTaskScope,
    envelope: &AgentExchangeEnvelope,
) -> Option<String> {
    let mut task = AgentTaskEntityStore::new(
        scope.clone(),
        fx.tasks.clone(),
        fx.agents.clone(),
        fx.history.clone(),
    );
    let reply = task
        .accept(envelope, &fx.router, fx.now())
        .await
        .expect("the delivery succeeds");
    reply
        .result()
        .status()
        .rejection_code()
        .map(ToString::to_string)
}

fn registration_envelope(
    fx: &Fixture,
    claimed_dependent: &AgentTaskScope,
    initiator: AgentEntityAddress,
    upstream: &AgentTaskId,
) -> AgentExchangeEnvelope {
    let operation_id =
        dependency_registration_operation_id(&tenant(), upstream, claimed_dependent.task())
            .expect("the operation id derives");
    let payload = AgentExchangePayload::encode(
        AGENT_DEPENDENCY_REGISTRATION_PAYLOAD_TYPE,
        &AgentDependencyRegistration {
            dependent: claimed_dependent.clone(),
            upstream: upstream.clone(),
            policy: AgentDependencyFailurePolicy::CancelDependents,
        },
    )
    .expect("the payload encodes");
    AgentExchangeEnvelope::new(
        operation_id.clone(),
        AgentExchangeKind::DependencyRegistration,
        initiator,
        AgentEntityAddress::Task(scope_for(upstream.as_str())),
        payload,
        AgentCorrelationId::new(operation_id.as_str()),
        fx.now(),
    )
    .expect("the envelope is valid")
}

fn outcome_envelope(
    fx: &Fixture,
    claimed_upstream: &AgentTaskScope,
    initiator: AgentEntityAddress,
    dependent: &AgentTaskScope,
    outcome: AgentTaskDependencyOutcome,
) -> AgentExchangeEnvelope {
    let operation_id =
        dependency_outcome_operation_id(&tenant(), claimed_upstream.task(), dependent.task())
            .expect("the operation id derives");
    let payload = AgentExchangePayload::encode(
        AGENT_DEPENDENCY_OUTCOME_PAYLOAD_TYPE,
        &AgentDependencyOutcomeNotice {
            upstream: claimed_upstream.clone(),
            outcome,
            terminal_reason: Some("result-accepted".to_string()),
            result_digest: None,
        },
    )
    .expect("the payload encodes");
    AgentExchangeEnvelope::new(
        operation_id.clone(),
        AgentExchangeKind::DependencyOutcome,
        initiator,
        AgentEntityAddress::Task(dependent.clone()),
        payload,
        AgentCorrelationId::new(operation_id.as_str()),
        fx.now(),
    )
    .expect("the envelope is valid")
}

/// A registration arriving at an already-terminal upstream is answered with
/// the outcome on the receipt: the dependent unblocks from the receipt
/// alone, no registry entry grows, and no notification is ever owed.
#[tokio::test]
async fn an_already_terminal_upstream_answers_the_registration_with_its_outcome() {
    let fx = fixture();
    fx.apply_task_command_at(&upstream_scope(), creation(UPSTREAM, true, Vec::new()))
        .await
        .expect("the upstream creates");
    // Cancel it terminal before any dependent exists.
    fx.apply_task_command_at(
        &upstream_scope(),
        AgentTaskEntityCommand::Cancel {
            operation_id: AgentOperationId::new(
                rakka_agent::AgentOperationKind::Cancellation,
                [TENANT, UPSTREAM, "operator"],
            )
            .expect("the operation id derives"),
            reason: "no longer needed".to_string(),
        },
    )
    .await
    .expect("the cancellation applies");

    // The dependent declares the edge afterwards; its registration settles
    // from the receipt, applying `Cancelled` through the same core the
    // notification would — the dependent cancels under its declared policy.
    fx.apply_task_command_at(
        &task_scope(),
        creation(
            TASK,
            true,
            vec![AgentTaskDependencyDeclaration::new(
                upstream_scope().task().clone(),
            )],
        ),
    )
    .await
    .expect("the dependent creates");
    for _round in 0..4 {
        let _ = fx.settle_task_at(&task_scope()).await;
    }

    let upstream = state_at(&fx, &upstream_scope()).await;
    assert!(
        upstream
            .task()
            .expect("the upstream exists")
            .dependents
            .is_empty(),
        "a moot registration records nothing"
    );
    let dependent = state_at(&fx, &task_scope()).await;
    let dependent_task = dependent.task().expect("the dependent exists");
    assert_eq!(dependent_task.status, AgentTaskStatus::Cancelled);
    let edge = dependent_task
        .dependencies
        .get(upstream_scope().task())
        .expect("the edge stands");
    assert_eq!(edge.outcome, Some(AgentTaskDependencyOutcome::Cancelled));
    assert!(edge.registration_settled);
}

/// A `ContinueWithEvidence` edge is satisfied by any resolution: the failed
/// upstream's outcome becomes evidence, never a cancellation.
#[tokio::test]
async fn a_continue_with_evidence_dependent_proceeds_past_the_failure() {
    let fx = fixture();
    fx.apply_task_command_at(&upstream_scope(), creation(UPSTREAM, true, Vec::new()))
        .await
        .expect("the upstream creates");
    fx.apply_task_command_at(
        &task_scope(),
        creation(
            TASK,
            true,
            vec![
                AgentTaskDependencyDeclaration::new(upstream_scope().task().clone())
                    .with_policy(AgentDependencyFailurePolicy::ContinueWithEvidence),
            ],
        ),
    )
    .await
    .expect("the dependent creates");
    for _round in 0..4 {
        let _ = fx.settle_task_at(&task_scope()).await;
        let _ = fx.settle_task_at(&upstream_scope()).await;
    }

    // The upstream is cancelled; the notification still reports it.
    fx.apply_task_command_at(
        &upstream_scope(),
        AgentTaskEntityCommand::Cancel {
            operation_id: AgentOperationId::new(
                rakka_agent::AgentOperationKind::Cancellation,
                [TENANT, UPSTREAM, "operator"],
            )
            .expect("the operation id derives"),
            reason: "abandoned".to_string(),
        },
    )
    .await
    .expect("the cancellation applies");
    for _round in 0..4 {
        let _ = fx.settle_task_at(&upstream_scope()).await;
        let _ = fx.settle_task_at(&task_scope()).await;
    }

    let dependent = state_at(&fx, &task_scope()).await;
    let dependent_task = dependent.task().expect("the dependent exists");
    assert_eq!(
        dependent_task.status,
        AgentTaskStatus::WaitingForInput,
        "the human dependent became eligible with the outcome as evidence"
    );
    let edge = dependent_task
        .dependencies
        .get(upstream_scope().task())
        .expect("the edge stands");
    assert_eq!(edge.outcome, Some(AgentTaskDependencyOutcome::Cancelled));
    assert!(dependent_task.cancellation.is_none());
}

/// The fencing matrix: forged initiators, unknown edges, and conflicting
/// outcomes fail closed with their exact codes, and nothing durable moves.
#[tokio::test]
async fn forged_and_conflicting_dependency_exchanges_fail_closed() {
    let fx = fixture();
    fx.apply_task_command_at(&upstream_scope(), creation(UPSTREAM, true, Vec::new()))
        .await
        .expect("the upstream creates");
    fx.apply_task_command_at(
        &task_scope(),
        creation(
            TASK,
            true,
            vec![
                AgentTaskDependencyDeclaration::new(upstream_scope().task().clone()),
                AgentTaskDependencyDeclaration::new(
                    AgentTaskId::new("upstream-2").expect("the id is valid"),
                ),
            ],
        ),
    )
    .await
    .expect("the dependent creates");
    for _round in 0..4 {
        let _ = fx.settle_task_at(&task_scope()).await;
    }

    // A registration whose initiator is not the claimed dependent is forged.
    // The claimed dependent is one that never registered — a claim over an
    // already-applied operation id is answered from the journal instead,
    // which teaches a forger nothing.
    let imposter = scope_for("imposter");
    let victim = scope_for("victim");
    let forged = registration_envelope(
        &fx,
        &victim,
        AgentEntityAddress::Task(imposter.clone()),
        upstream_scope().task(),
    );
    assert_eq!(
        deliver_to_task(&fx, &upstream_scope(), &forged).await,
        Some("dependency-registration-forged".to_string())
    );

    // A registration from a run address is forged whatever it claims.
    let second_victim = scope_for("victim-2");
    let from_run = registration_envelope(
        &fx,
        &second_victim,
        AgentEntityAddress::Run(common::run_scope()),
        upstream_scope().task(),
    );
    assert_eq!(
        deliver_to_task(&fx, &upstream_scope(), &from_run).await,
        Some("dependency-registration-forged".to_string())
    );

    // An outcome from a task that is not any recorded upstream edge is
    // unknown at the dependent. Each delivery below uses its own derived
    // operation id: the journal answers a replayed id with its first
    // decision, so every arm needs a fresh one.
    let stranger = scope_for("stranger");
    let unknown = outcome_envelope(
        &fx,
        &stranger,
        AgentEntityAddress::Task(stranger.clone()),
        &task_scope(),
        AgentTaskDependencyOutcome::Completed,
    );
    assert_eq!(
        deliver_to_task(&fx, &task_scope(), &unknown).await,
        Some("task-unknown-dependency".to_string())
    );

    // An outcome whose initiator is not the claimed upstream is forged —
    // claimed over the second edge, whose operation id no other delivery
    // has consumed.
    let second_upstream = scope_for("upstream-2");
    let misclaimed = outcome_envelope(
        &fx,
        &second_upstream,
        AgentEntityAddress::Task(stranger.clone()),
        &task_scope(),
        AgentTaskDependencyOutcome::Completed,
    );
    assert_eq!(
        deliver_to_task(&fx, &task_scope(), &misclaimed).await,
        Some("dependency-outcome-forged".to_string())
    );

    // The relay resolves the first edge; the exchange then delivering a
    // *different* outcome under its own fresh operation id is a conflict,
    // never a correction. (The same-outcome idempotent echo is proven in
    // the relay-coexistence test.)
    fx.apply_task_command_at(
        &task_scope(),
        AgentTaskEntityCommand::RecordDependencyOutcome {
            operation_id: AgentOperationId::new(
                rakka_agent::AgentOperationKind::Command,
                [TENANT, TASK, "relay-first-edge"],
            )
            .expect("the operation id derives"),
            dependency: upstream_scope().task().clone(),
            outcome: AgentTaskDependencyOutcome::Completed,
        },
    )
    .await
    .expect("the relay resolves");
    let conflicting = outcome_envelope(
        &fx,
        &upstream_scope(),
        AgentEntityAddress::Task(upstream_scope()),
        &task_scope(),
        AgentTaskDependencyOutcome::Failed,
    );
    assert_eq!(
        deliver_to_task(&fx, &task_scope(), &conflicting).await,
        Some("task-dependency-conflict".to_string())
    );

    let dependent = state_at(&fx, &task_scope()).await;
    let edge = dependent
        .task()
        .expect("the dependent exists")
        .dependencies
        .get(upstream_scope().task())
        .expect("the edge stands")
        .clone();
    assert_eq!(edge.outcome, Some(AgentTaskDependencyOutcome::Completed));
}

/// A dependent created before its upstream converges: the registration is
/// refused `task-not-created`, which the upstream does *not* memoize, so the
/// next re-drive re-runs the arm against the now-created task.
#[tokio::test]
async fn a_registration_racing_its_upstreams_creation_converges() {
    let fx = fixture();
    // The dependent goes first, so its registration lands at a task that does
    // not exist yet.
    fx.apply_task_command_at(
        &task_scope(),
        creation(
            TASK,
            true,
            vec![AgentTaskDependencyDeclaration::new(
                upstream_scope().task().clone(),
            )],
        ),
    )
    .await
    .expect("the dependent creates");
    for _round in 0..4 {
        let _ = fx.settle_task_at(&task_scope()).await;
    }
    let dependent = state_at(&fx, &task_scope()).await;
    assert!(
        !dependent
            .task()
            .expect("the dependent exists")
            .dependencies
            .get(upstream_scope().task())
            .expect("the edge stands")
            .registration_settled,
        "the refusal is retryable, so nothing settled"
    );

    // The upstream is created a moment later. Nothing re-declares the edge:
    // the still-outstanding registration is simply re-driven.
    fx.apply_task_command_at(&upstream_scope(), creation(UPSTREAM, true, Vec::new()))
        .await
        .expect("the upstream creates");
    for _round in 0..4 {
        let _ = fx.settle_task_at(&task_scope()).await;
    }

    let upstream = state_at(&fx, &upstream_scope()).await;
    assert!(
        upstream
            .task()
            .expect("the upstream exists")
            .dependents
            .contains_key(task_scope().task()),
        "the re-drive registered the dependent"
    );
    let dependent = state_at(&fx, &task_scope()).await;
    assert!(
        dependent
            .task()
            .expect("the dependent exists")
            .dependencies
            .get(upstream_scope().task())
            .expect("the edge stands")
            .registration_settled
    );
    let progress = fx
        .settle_task_at(&task_scope())
        .await
        .expect("the pass settles");
    assert_eq!(progress.outstanding, 0, "the derivation quiesced");
}

/// A permanently unanswerable exchange is *reported*, not swallowed. The pass
/// still succeeds — one stuck envelope must never wedge the other exchanges an
/// entity owes — but the caller can tell a durably wedged entity from a
/// healthy one, and standing wedged stops costing a durable write once the
/// refusal is recorded.
#[tokio::test]
async fn a_permanently_unanswerable_exchange_is_reported_not_swallowed() {
    let metrics = Arc::new(InMemoryMetricsRecorder::new());
    let fx = Fixture::new(ScriptedDispatcher::with_adapter(
        DeterministicModelAdapter::new(),
    ))
    .with_metrics(metrics.clone());
    // The upstream is never created, so the registration is answered
    // `task-not-created` — the class `check_settle` leaves outstanding
    // because only a future receiver could resolve it.
    fx.apply_task_command_at(
        &task_scope(),
        creation(
            TASK,
            true,
            vec![AgentTaskDependencyDeclaration::new(
                upstream_scope().task().clone(),
            )],
        ),
    )
    .await
    .expect("the dependent creates");

    // The creation's own settle pass already met the wedge, so the loop is
    // measured as a delta.
    let before = metrics.snapshot();
    let counted_before = before
        .observations_named(METRIC_AGENT_EXCHANGE_UNSETTLEABLE)
        .len();
    assert_eq!(counted_before, 1, "the creation's own pass counted it once");

    const ROUNDS: usize = 4;
    for round in 0..ROUNDS {
        let progress = fx
            .settle_task_at(&task_scope())
            .await
            .expect("one unanswerable envelope does not fail the pass");
        assert_eq!(progress.unsettleable, 1, "round {round}");
        assert_eq!(progress.outstanding, 1, "round {round}");
    }

    let observations = metrics.snapshot();
    assert_eq!(
        observations
            .observations_named(METRIC_AGENT_EXCHANGE_UNSETTLEABLE)
            .len()
            - counted_before,
        ROUNDS,
        "a standing wedge counts on every sweep, so it is alertable as a rate"
    );

    // The refusal is durably legible, and re-driving it costs nothing further:
    // the attempt counter moved exactly once, not once per pass.
    let state = state_at(&fx, &task_scope()).await;
    let pending = state.exchange_journal().outstanding();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].last_failure_code(), Some("task-not-created"));
    assert_eq!(
        pending[0].attempts(),
        1,
        "an unchanged refusal writes nothing further"
    );
}

/// Fills the upstream's registry with `count` dependents that exist only as
/// the envelopes they registered with.
async fn fill_the_registry(fx: &Fixture, count: usize) {
    for index in 0..count {
        let dependent = scope_for(&format!("filler-{index}"));
        let registration = registration_envelope(
            fx,
            &dependent,
            AgentEntityAddress::Task(dependent.clone()),
            upstream_scope().task(),
        );
        assert_eq!(
            deliver_to_task(fx, &upstream_scope(), &registration).await,
            None,
            "registration {index} records"
        );
    }
}

/// Creates a human-owned dependent at `scope` with one edge to the upstream.
async fn create_dependent(
    fx: &Fixture,
    scope: &AgentTaskScope,
    policy: AgentDependencyFailurePolicy,
) {
    fx.apply_task_command_at(
        scope,
        creation(
            scope.task().as_str(),
            true,
            vec![
                AgentTaskDependencyDeclaration::new(upstream_scope().task().clone())
                    .with_policy(policy),
            ],
        ),
    )
    .await
    .expect("the dependent creates");
}

/// Settles each scope in turn for `rounds` rounds. A failed pass is ignored;
/// the assertions read durable state.
async fn settle_all(fx: &Fixture, scopes: &[AgentTaskScope], rounds: usize) {
    for _round in 0..rounds {
        for scope in scopes {
            let _ = fx.settle_task_at(scope).await;
        }
    }
}

/// Completes the human-owned upstream with a submitted result.
async fn complete_upstream(fx: &Fixture) {
    fx.apply_task_command_at(
        &upstream_scope(),
        AgentTaskEntityCommand::SubmitHumanResult {
            operation_id: human_result_operation_id(&tenant(), upstream_scope().task(), "done")
                .expect("the operation id derives"),
            submission: Box::new(AgentHumanResultSubmission {
                principal: "human:alice".to_string(),
                definition_id: common::task_definition_id(),
                definition_version: AgentRevisionNumber::INITIAL,
                result_schema: common::schema("ticket-result"),
                content: AgentTaskContent::inline(json!({ "answer": "ready" }))
                    .expect("the content is inline-bounded"),
                evidence: Vec::new(),
                causation_id: AgentCausationId::new("cause-done"),
                submitted_at: AgentTimestampMillis::new(0),
            }),
        },
    )
    .await
    .expect("the upstream completes");
}

/// Cancels the upstream, as a person would.
async fn cancel_upstream(fx: &Fixture) {
    fx.apply_task_command_at(
        &upstream_scope(),
        AgentTaskEntityCommand::Cancel {
            operation_id: AgentOperationId::new(
                rakka_agent::AgentOperationKind::Cancellation,
                [TENANT, UPSTREAM, "operator"],
            )
            .expect("the operation id derives"),
            reason: "no longer needed".to_string(),
        },
    )
    .await
    .expect("the cancellation applies");
}

/// The `DependentRegistrationRefused` rows recorded at `task_scope()`,
/// published or not.
async fn refused_rows(fx: &Fixture) -> usize {
    use common::ended_run::{task_history, unpublished};
    let published = task_history(fx)
        .await
        .iter()
        .filter(|entry| entry.kind == AgentTaskHistoryKind::DependentRegistrationRefused)
        .count();
    let pending = unpublished(&state_at(fx, &task_scope()).await)
        .into_iter()
        .filter(|kind| *kind == AgentTaskHistoryKind::DependentRegistrationRefused)
        .count();
    published + pending
}

/// The dependent's status and its edge to the upstream.
async fn dependent_at(
    fx: &Fixture,
    scope: &AgentTaskScope,
) -> (AgentTaskStatus, AgentTaskDependency, AgentTaskState) {
    let state = state_at(fx, scope).await;
    let task = state.task().expect("the dependent exists");
    let status = task.status;
    let edge = task
        .dependencies
        .get(upstream_scope().task())
        .expect("the edge stands")
        .clone();
    (status, edge, state)
}

/// A registration refused at the dependents ceiling stays outstanding: an
/// upstream that has ended answers a registration with its outcome before it
/// checks the ceiling, so the dependent waits `Blocked` for that answer
/// rather than failing its edge over an outcome the upstream may never have.
/// While the upstream is open, however often the dependent is settled, the
/// upstream records nothing for it, and neither task is written again.
#[tokio::test]
async fn a_registration_refused_at_the_ceiling_stays_outstanding() {
    let fx = fixture();
    fx.apply_task_command_at(&upstream_scope(), creation(UPSTREAM, true, Vec::new()))
        .await
        .expect("the upstream creates");
    fill_the_registry(&fx, AGENT_TASK_MAX_DEPENDENTS).await;

    // A real dependent now declares the edge against the full registry.
    create_dependent(&fx, &task_scope(), AgentDependencyFailurePolicy::default()).await;
    settle_all(&fx, &[task_scope()], 4).await;

    let (status, edge, dependent) = dependent_at(&fx, &task_scope()).await;
    assert!(
        !edge.registration_settled,
        "the ceiling is a bound the exchange waits out"
    );
    assert!(edge.outcome.is_none(), "the edge is not resolved failed");
    assert_eq!(status, AgentTaskStatus::Blocked);
    assert!(dependent
        .task()
        .expect("the dependent exists")
        .cancellation
        .is_none());
    assert_eq!(refused_rows(&fx).await, 0, "no refusal is recorded");
    let progress = fx
        .settle_task_at(&task_scope())
        .await
        .expect("the pass settles");
    assert_eq!(progress.outstanding, 1, "the registration is still owed");

    fx.tasks.reset_writes();
    let again = fx
        .settle_task_at(&task_scope())
        .await
        .expect("the pass settles");
    assert_eq!(again.unsettleable, 1, "each pass reports the refusal");
    assert_eq!(
        fx.tasks.writes(),
        0,
        "an unchanged refusal writes nothing, at either task"
    );
    let dependent = state_at(&fx, &task_scope()).await;
    let pending = dependent.exchange_journal().outstanding();
    assert_eq!(pending.len(), 1);
    assert_eq!(
        pending[0].last_failure_code(),
        Some("task-dependents-exhausted")
    );
    assert_eq!(pending[0].attempts(), 1);

    let operation = dependency_registration_operation_id(
        &tenant(),
        upstream_scope().task(),
        task_scope().task(),
    )
    .expect("the operation id derives");
    let upstream = state_at(&fx, &upstream_scope()).await;
    assert!(
        upstream
            .exchange_journal()
            .applied_result(&operation, AgentExchangeKind::DependencyRegistration)
            .expect("the journal reads")
            .is_none(),
        "the upstream memoizes nothing"
    );
    assert_eq!(
        upstream
            .task()
            .expect("the upstream exists")
            .dependents
            .len(),
        AGENT_TASK_MAX_DEPENDENTS
    );
}

/// The 33rd dependent waits while its upstream is open, and the first settle
/// after the upstream completes gives it the completion, as the 32nd gets it
/// from the upstream's notification.
#[tokio::test]
async fn the_thirty_third_dependent_gets_the_upstreams_completion_after_it_ends() {
    let fx = fixture();
    fx.apply_task_command_at(&upstream_scope(), creation(UPSTREAM, true, Vec::new()))
        .await
        .expect("the upstream creates");
    fill_the_registry(&fx, AGENT_TASK_MAX_DEPENDENTS - 1).await;
    let thirty_second = scope_for("dependent-31");
    create_dependent(&fx, &thirty_second, AgentDependencyFailurePolicy::default()).await;
    settle_all(&fx, std::slice::from_ref(&thirty_second), 4).await;
    create_dependent(&fx, &task_scope(), AgentDependencyFailurePolicy::default()).await;
    settle_all(&fx, &[task_scope()], 4).await;

    let (status, edge, _) = dependent_at(&fx, &thirty_second).await;
    assert_eq!(status, AgentTaskStatus::Blocked);
    assert!(edge.registration_settled, "the 32nd is registered");
    assert!(edge.outcome.is_none());
    let (status, edge, _) = dependent_at(&fx, &task_scope()).await;
    assert_eq!(status, AgentTaskStatus::Blocked, "the 33rd waits");
    assert!(
        !edge.registration_settled,
        "the 33rd still owes its registration"
    );
    assert!(edge.outcome.is_none());

    complete_upstream(&fx).await;
    fx.settle_task_at(&task_scope())
        .await
        .expect("the 33rd settles");
    let (status, edge, _) = dependent_at(&fx, &task_scope()).await;
    assert_eq!(
        (status, edge.outcome),
        (
            AgentTaskStatus::WaitingForInput,
            Some(AgentTaskDependencyOutcome::Completed)
        ),
        "the 33rd's own first pass after the end is enough"
    );
    settle_all(
        &fx,
        &[upstream_scope(), thirty_second.clone(), task_scope()],
        8,
    )
    .await;

    for (name, scope) in [("32nd", &thirty_second), ("33rd", &task_scope())] {
        let (status, edge, _) = dependent_at(&fx, scope).await;
        assert_eq!(
            edge.outcome,
            Some(AgentTaskDependencyOutcome::Completed),
            "the {name} gets the completion"
        );
        assert!(
            edge.registration_settled,
            "the {name}'s registration settled"
        );
        assert_eq!(
            status,
            AgentTaskStatus::WaitingForInput,
            "the {name} goes on"
        );
    }
    let upstream = state_at(&fx, &upstream_scope()).await;
    assert_eq!(
        upstream
            .task()
            .expect("the upstream exists")
            .dependents
            .len(),
        AGENT_TASK_MAX_DEPENDENTS,
        "the ended upstream answered the 33rd without registering it"
    );
}

/// A dependent waiting past the ceiling shows as a stuck dependency, the
/// signal an operator watches for, until its upstream ends.
#[tokio::test]
async fn a_dependent_past_the_ceiling_is_reported_as_stuck() {
    let fx = fixture();
    fx.apply_task_command_at(&upstream_scope(), creation(UPSTREAM, true, Vec::new()))
        .await
        .expect("the upstream creates");
    fill_the_registry(&fx, AGENT_TASK_MAX_DEPENDENTS).await;
    create_dependent(&fx, &task_scope(), AgentDependencyFailurePolicy::default()).await;
    settle_all(&fx, &[task_scope()], 4).await;
    let mut policy = AgentStrugglePolicy::new();
    policy.dependency_stall_millis = 0;
    let signals = || async {
        let snapshot = agent_task_operational_snapshot(
            &fx.tasks,
            &task_scope(),
            &AgentSchemaPolicy::default(),
            fx.now(),
        )
        .await
        .expect("the snapshot reads")
        .expect("the dependent exists");
        agent_task_struggle_signals(&snapshot, &policy)
            .iter()
            .map(|signal| signal.kind)
            .collect::<Vec<_>>()
    };

    assert_eq!(signals().await, [AgentStruggleSignalKind::StuckDependency]);

    complete_upstream(&fx).await;
    settle_all(&fx, &[task_scope()], 1).await;
    assert_eq!(signals().await, []);
}

/// The spec's upstream that does not complete: a human-owned upstream has no
/// command that fails it, so it is cancelled. The 33rd dependent waits, and
/// gets the upstream's true outcome only once the upstream has ended; the
/// default policy cancels it then, not before.
#[tokio::test]
async fn the_thirty_third_dependent_gets_the_upstreams_cancellation_after_it_ends() {
    let fx = fixture();
    fx.apply_task_command_at(&upstream_scope(), creation(UPSTREAM, true, Vec::new()))
        .await
        .expect("the upstream creates");
    fill_the_registry(&fx, AGENT_TASK_MAX_DEPENDENTS).await;
    create_dependent(&fx, &task_scope(), AgentDependencyFailurePolicy::default()).await;
    settle_all(&fx, &[task_scope()], 4).await;

    let (status, _, dependent) = dependent_at(&fx, &task_scope()).await;
    assert_eq!(status, AgentTaskStatus::Blocked);
    assert!(dependent
        .task()
        .expect("the dependent exists")
        .cancellation
        .is_none());

    cancel_upstream(&fx).await;
    settle_all(&fx, &[upstream_scope(), task_scope()], 8).await;

    let (status, edge, dependent) = dependent_at(&fx, &task_scope()).await;
    assert_eq!(edge.outcome, Some(AgentTaskDependencyOutcome::Cancelled));
    assert_eq!(status, AgentTaskStatus::Cancelled);
    assert_eq!(
        dependent
            .task()
            .expect("the dependent exists")
            .terminal_reason,
        Some(AgentTaskTerminalReason::DependencyNotSatisfied {
            dependency: upstream_scope().task().clone(),
            outcome: AgentTaskDependencyOutcome::Cancelled,
        })
    );
}

/// A forged registration is the one refusal the dependent settles as
/// definitive: no re-drive will be accepted, so the edge resolves failed in
/// the same transition, the refusal is recorded with its code, and the edge's
/// default policy cancels the dependent.
#[tokio::test]
async fn a_forged_registration_refusal_resolves_the_dependents_edge() {
    let fx = fixture();
    create_dependent(&fx, &task_scope(), AgentDependencyFailurePolicy::default()).await;

    let forged = scripted_router(
        rakka_agent::AgentExchangeResult::rejected(
            "dependency-registration-forged",
            "the sender is not the dependent it claims to be",
            AgentExchangePayload::empty(
                rakka_agent::AGENT_DEPENDENCY_REGISTRATION_RECEIPT_PAYLOAD_TYPE,
            ),
        ),
        50,
    );
    settle_dependent_with(&fx, &forged).await;

    let (status, edge, dependent) = dependent_at(&fx, &task_scope()).await;
    assert!(edge.registration_settled, "a forged refusal settles");
    assert_eq!(edge.outcome, Some(AgentTaskDependencyOutcome::Failed));
    assert_eq!(status, AgentTaskStatus::Cancelled);
    assert_eq!(
        dependent
            .task()
            .expect("the dependent exists")
            .terminal_reason,
        Some(AgentTaskTerminalReason::DependencyNotSatisfied {
            dependency: upstream_scope().task().clone(),
            outcome: AgentTaskDependencyOutcome::Failed,
        })
    );
    let details: Vec<String> = common::ended_run::task_history(&fx)
        .await
        .into_iter()
        .chain(dependent.pending_history().iter().cloned())
        .filter(|entry| entry.kind == AgentTaskHistoryKind::DependentRegistrationRefused)
        .map(|entry| entry.detail)
        .collect();
    assert_eq!(
        details,
        ["dependency-registration-forged"],
        "one row, with its code"
    );
    let progress = fx
        .settle_task_at(&task_scope())
        .await
        .expect("the pass settles");
    assert_eq!(progress.outstanding, 0, "nothing is left owed");
}

/// A `ContinueWithEvidence` edge past the ceiling waits too, and proceeds
/// with the upstream's true outcome, never a failure the upstream did not
/// have.
#[tokio::test]
async fn a_continue_with_evidence_dependent_past_the_ceiling_waits_for_the_true_outcome() {
    let fx = fixture();
    fx.apply_task_command_at(&upstream_scope(), creation(UPSTREAM, true, Vec::new()))
        .await
        .expect("the upstream creates");
    fill_the_registry(&fx, AGENT_TASK_MAX_DEPENDENTS).await;
    create_dependent(
        &fx,
        &task_scope(),
        AgentDependencyFailurePolicy::ContinueWithEvidence,
    )
    .await;
    settle_all(&fx, &[task_scope()], 4).await;

    let (status, edge, _) = dependent_at(&fx, &task_scope()).await;
    assert_eq!(status, AgentTaskStatus::Blocked);
    assert!(edge.outcome.is_none(), "no failure is carried as evidence");

    complete_upstream(&fx).await;
    settle_all(&fx, &[upstream_scope(), task_scope()], 8).await;

    let (status, edge, _) = dependent_at(&fx, &task_scope()).await;
    assert_eq!(edge.outcome, Some(AgentTaskDependencyOutcome::Completed));
    assert_eq!(status, AgentTaskStatus::WaitingForInput);
    assert_eq!(refused_rows(&fx).await, 0);
}

/// A task whose forward edges and dependents both sit at their ceilings
/// terminalizes and notifies every one of them: the moot registrations a
/// terminal task can no longer act on are withdrawn, so the two bounded
/// sides of the graph never contend for the journal's single pending list.
#[tokio::test]
async fn a_terminal_task_notifies_every_dependent_past_the_pending_bound() {
    let fx = fixture();
    let dependencies: Vec<AgentTaskDependencyDeclaration> = (0..AGENT_TASK_MAX_DEPENDENCIES)
        .map(|index| {
            AgentTaskDependencyDeclaration::new(
                AgentTaskId::new(format!("upstream-{index}")).expect("the task id is valid"),
            )
        })
        .collect();
    fx.apply_task_command_at(&task_scope(), creation(TASK, true, dependencies))
        .await
        .expect("the task creates");
    // None of the upstreams exist, so every registration is refused
    // `task-not-created` and stays outstanding — the documented posture.
    for _round in 0..4 {
        let _ = fx.settle_task_at(&task_scope()).await;
    }
    for index in 0..AGENT_TASK_MAX_DEPENDENTS {
        let dependent = scope_for(&format!("dependent-{index}"));
        let registration = registration_envelope(
            &fx,
            &dependent,
            AgentEntityAddress::Task(dependent.clone()),
            task_scope().task(),
        );
        assert_eq!(
            deliver_to_task(&fx, &task_scope(), &registration).await,
            None,
            "registration {index} records"
        );
    }

    fx.apply_task_command_at(
        &task_scope(),
        AgentTaskEntityCommand::Cancel {
            operation_id: AgentOperationId::new(
                rakka_agent::AgentOperationKind::Cancellation,
                [TENANT, TASK, "operator"],
            )
            .expect("the operation id derives"),
            reason: "abandoned".to_string(),
        },
    )
    .await
    .expect("a full dependency graph does not block terminalization");

    let mut progress = None;
    for _round in 0..8 {
        progress = fx.settle_task_at(&task_scope()).await.ok();
    }
    assert_eq!(
        progress.expect("the pass settles").outstanding,
        0,
        "every notification settled and no moot registration is left owed"
    );
    let task_state = state_at(&fx, &task_scope()).await;
    let task = task_state.task().expect("the task exists");
    assert_eq!(task.status, AgentTaskStatus::Cancelled);
    assert_eq!(task.dependents.len(), AGENT_TASK_MAX_DEPENDENTS);
    assert!(
        task.dependents
            .values()
            .all(|record| record.outcome_settled),
        "every registered dependent was notified"
    );
}

/// The thirty-third dependent is refused with its exact code, and the
/// registry stays at its ceiling. The refusal is outstanding, not definitive
/// (`a_registration_refused_at_the_ceiling_stays_outstanding`).
#[tokio::test]
async fn the_dependents_ceiling_refuses_the_thirty_third_registration() {
    let fx = fixture();
    fx.apply_task_command_at(&upstream_scope(), creation(UPSTREAM, true, Vec::new()))
        .await
        .expect("the upstream creates");
    fill_the_registry(&fx, AGENT_TASK_MAX_DEPENDENTS).await;

    let overflowing = scope_for("overflowing");
    let refused = registration_envelope(
        &fx,
        &overflowing,
        AgentEntityAddress::Task(overflowing.clone()),
        upstream_scope().task(),
    );
    assert_eq!(
        deliver_to_task(&fx, &upstream_scope(), &refused).await,
        Some("task-dependents-exhausted".to_string())
    );

    let upstream = state_at(&fx, &upstream_scope()).await;
    assert_eq!(
        upstream
            .task()
            .expect("the upstream exists")
            .dependents
            .len(),
        AGENT_TASK_MAX_DEPENDENTS
    );

    // A replayed registration for a recorded dependent still answers
    // idempotently at the ceiling.
    let first = scope_for("filler-0");
    let replay = registration_envelope(
        &fx,
        &first,
        AgentEntityAddress::Task(first.clone()),
        upstream_scope().task(),
    );
    assert_eq!(deliver_to_task(&fx, &upstream_scope(), &replay).await, None);
}

/// The application relay and the registry converge on one resolution: the
/// relay command resolves the edge first, and the exchange's later delivery
/// of the same outcome is idempotent.
#[tokio::test]
async fn the_relay_command_and_the_exchange_converge_on_one_resolution() {
    let fx = fixture();
    fx.apply_task_command_at(&upstream_scope(), creation(UPSTREAM, true, Vec::new()))
        .await
        .expect("the upstream creates");
    fx.apply_task_command_at(
        &task_scope(),
        creation(
            TASK,
            true,
            vec![AgentTaskDependencyDeclaration::new(
                upstream_scope().task().clone(),
            )],
        ),
    )
    .await
    .expect("the dependent creates");
    for _round in 0..4 {
        let _ = fx.settle_task_at(&task_scope()).await;
    }

    // The relay resolves the edge before the registry's notification runs.
    fx.apply_task_command_at(
        &task_scope(),
        AgentTaskEntityCommand::RecordDependencyOutcome {
            operation_id: AgentOperationId::new(
                rakka_agent::AgentOperationKind::Command,
                [TENANT, TASK, "relay-resolve"],
            )
            .expect("the operation id derives"),
            dependency: upstream_scope().task().clone(),
            outcome: AgentTaskDependencyOutcome::Completed,
        },
    )
    .await
    .expect("the relay resolves");

    // The registry's own notification for the same edge is idempotent.
    let exchange = outcome_envelope(
        &fx,
        &upstream_scope(),
        AgentEntityAddress::Task(upstream_scope()),
        &task_scope(),
        AgentTaskDependencyOutcome::Completed,
    );
    assert_eq!(deliver_to_task(&fx, &task_scope(), &exchange).await, None);

    let dependent = state_at(&fx, &task_scope()).await;
    let dependent_task = dependent.task().expect("the dependent exists");
    assert_eq!(dependent_task.status, AgentTaskStatus::WaitingForInput);
}

/// A pre-registry edge — persisted before the registry existed, so its
/// settled marker loads false — registers itself on the next settle pass.
#[tokio::test]
async fn a_pre_registry_edge_registers_on_the_settle_pass() {
    let fx = fixture();
    fx.apply_task_command_at(&upstream_scope(), creation(UPSTREAM, true, Vec::new()))
        .await
        .expect("the upstream creates");
    fx.apply_task_command_at(
        &task_scope(),
        creation(
            TASK,
            true,
            vec![AgentTaskDependencyDeclaration::new(
                upstream_scope().task().clone(),
            )],
        ),
    )
    .await
    .expect("the dependent creates");
    // The creation itself owed the registration; a settle pass delivers it,
    // and a *second* pass finds nothing left to owe — the settled marker
    // quiesces the derivation.
    for _round in 0..4 {
        let _ = fx.settle_task_at(&task_scope()).await;
    }
    let upstream = state_at(&fx, &upstream_scope()).await;
    assert!(upstream
        .task()
        .expect("the upstream exists")
        .dependents
        .contains_key(task_scope().task()));
    let dependent = state_at(&fx, &task_scope()).await;
    assert!(
        dependent
            .task()
            .expect("the dependent exists")
            .dependencies
            .get(upstream_scope().task())
            .expect("the edge stands")
            .registration_settled
    );
    let progress = fx
        .settle_task_at(&task_scope())
        .await
        .expect("the pass settles");
    assert_eq!(progress.outstanding, 0, "the derivation quiesced");
}

/// A world with the whole registry round trip ahead of it: a human-owned
/// upstream and one dependent that declared its edge at creation.
async fn registry_world() -> Fixture {
    let fx = fixture();
    fx.apply_task_command_at(&upstream_scope(), creation(UPSTREAM, true, Vec::new()))
        .await
        .expect("the upstream creates");
    fx.apply_task_command_at(
        &task_scope(),
        creation(
            TASK,
            true,
            vec![AgentTaskDependencyDeclaration::new(
                upstream_scope().task().clone(),
            )],
        ),
    )
    .await
    .expect("the dependent creates");
    fx
}

/// Drives both legs to quiescence, tolerating an injected loss: the forward
/// registration reaches the upstream, the upstream terminalizes, and the
/// outcome notification comes back. Errors are swallowed because a crashed
/// owner is supposed to fail here; convergence is asserted from durable state
/// afterwards.
async fn drive_registry(fx: &Fixture) {
    for _round in 0..4 {
        let _ = fx.settle_task_at(&task_scope()).await;
        let _ = fx.settle_task_at(&upstream_scope()).await;
    }
    let _ = fx
        .apply_task_command_at(
            &upstream_scope(),
            AgentTaskEntityCommand::Cancel {
                operation_id: AgentOperationId::new(
                    rakka_agent::AgentOperationKind::Cancellation,
                    [TENANT, UPSTREAM, "operator"],
                )
                .expect("the operation id derives"),
                reason: "abandoned".to_string(),
            },
        )
        .await;
    for _round in 0..8 {
        let _ = fx.settle_task_at(&upstream_scope()).await;
        let _ = fx.settle_task_at(&task_scope()).await;
    }
}

/// The convergence property of both registry legs, from durable state alone.
///
/// The two `settled` markers are the once-guards that quiesce the derivations
/// past the journal's bounded window, so a re-driving owner must land on
/// exactly one edge, one registration, and one outcome — never a second
/// dependent record, and never a dependent left blocked on an upstream that
/// already ended.
async fn assert_registry_converged(fx: &Fixture, context: &str) {
    let upstream_state = state_at(fx, &upstream_scope()).await;
    let upstream = upstream_state.task().expect("the upstream exists");
    assert_eq!(
        upstream.status,
        AgentTaskStatus::Cancelled,
        "{context}: the upstream reached its terminal"
    );
    assert_eq!(
        upstream.dependents.len(),
        1,
        "{context}: exactly one dependent record, however often the edge re-registered"
    );
    let record = upstream
        .dependents
        .get(task_scope().task())
        .unwrap_or_else(|| panic!("{context}: the registered dependent is the one that asked"));
    assert!(
        record.outcome_settled,
        "{context}: the upstream owes its dependent nothing further"
    );

    let dependent_state = state_at(fx, &task_scope()).await;
    let dependent = dependent_state.task().expect("the dependent exists");
    assert_eq!(
        dependent.dependencies.len(),
        1,
        "{context}: exactly one dependency edge"
    );
    let edge = dependent
        .dependencies
        .get(upstream_scope().task())
        .unwrap_or_else(|| panic!("{context}: the declared edge stands"));
    assert!(
        edge.registration_settled,
        "{context}: the forward edge registered exactly once"
    );
    assert!(
        edge.outcome.is_some(),
        "{context}: the dependent learned its upstream's outcome rather than blocking forever"
    );

    let progress = fx
        .settle_task_at(&task_scope())
        .await
        .expect("the dependent's pass settles");
    assert_eq!(
        progress.outstanding, 0,
        "{context}: the dependent's derivations quiesced"
    );
    let progress = fx
        .settle_task_at(&upstream_scope())
        .await
        .expect("the upstream's pass settles");
    assert_eq!(
        progress.outstanding, 0,
        "{context}: the upstream's derivations quiesced"
    );
}

/// The durable writes one crash-free registry round trip attempts, so the
/// sweep below covers every real write rather than a guess.
async fn reference_writes() -> usize {
    let fx = registry_world().await;
    fx.tasks.reset_writes();
    drive_registry(&fx).await;
    assert_registry_converged(&fx, "the crash-free reference").await;
    fx.tasks.writes()
}

#[tokio::test]
async fn both_registry_legs_converge_across_every_task_store_crash_point() {
    // Slice 5.6's fault-injection half of the 5.4 registry
    // ([specification 15 and 18](../../../docs/plans/rakka-agent/spec.md)).
    // Both tasks share one store, so one armed store covers the forward
    // registration, the upstream's terminal commit, and the outcome
    // notification — every compare-and-set the registry introduced.
    let writes = reference_writes().await;
    assert!(
        writes >= 4,
        "the round trip writes the task store at least four times \
         (registration owed, registration recorded, terminal commit, outcome settled), \
         saw {writes}"
    );

    for point in 1..=writes {
        for window in [
            rakka_agent::testkit::CrashPoint::BeforeWrite,
            rakka_agent::testkit::CrashPoint::AfterWrite,
        ] {
            let fx = registry_world().await;
            fx.tasks.reset_writes();
            fx.tasks.crash_at(point, window);
            drive_registry(&fx).await;
            fx.tasks.assert_crash_fired(point, window);
            fx.tasks.survive();

            // A new owner, with nothing but the durable record.
            drive_registry(&fx).await;
            assert_registry_converged(&fx, &format!("crash at write {point} ({window:?})")).await;
        }
    }
}

#[tokio::test]
async fn both_registry_exchanges_survive_every_delivery_fault() {
    // The fifteenth and sixteenth exchanges' own failure windows, at the real
    // entity rather than through the synthetic choreography probe. Each leg is
    // re-derived by every settle pass and guarded past the journal window by
    // its own settled marker, so a lost envelope, a lost reply, and a doubled
    // delivery must all land on one edge and one notification.
    for fault in [
        rakka_agent::testkit::ExchangeFault::LoseEnvelope,
        rakka_agent::testkit::ExchangeFault::LoseReply,
        rakka_agent::testkit::ExchangeFault::DeliverTwice,
    ] {
        let fx = registry_world().await;
        fx.task_transport.inject(fault);
        drive_registry(&fx).await;
        assert_registry_converged(&fx, &format!("{fault:?}")).await;
    }
}

/// Answers every delivered exchange with one scripted result — the
/// upstream's half of the wire, without an upstream — so the initiator-side
/// settle discipline can be probed against answers the real entity would
/// only produce under faults: an encode-failure fallback receipt, a newer
/// binary's payload, a growth-reserve refusal.
struct ScriptedAnswer {
    result: rakka_agent::AgentExchangeResult,
    now: rakka_agent_workflow::AgentTimestampMillis,
}

impl rakka_agent::AgentExchangeTransport for ScriptedAnswer {
    fn deliver<'a>(
        &'a self,
        envelope: &'a AgentExchangeEnvelope,
    ) -> rakka_agent::AgentExchangeDeliveryFuture<'a> {
        Box::pin(async move {
            Ok(rakka_agent::AgentExchangeReply::applied(
                envelope,
                self.result.clone(),
                self.now,
            ))
        })
    }
}

fn scripted_router(
    result: rakka_agent::AgentExchangeResult,
    at: u64,
) -> rakka_agent::AgentExchangeRouter {
    rakka_agent::AgentExchangeRouter::new().with_route(
        rakka_agent::AgentEntityClass::Task,
        Arc::new(ScriptedAnswer {
            result,
            now: rakka_agent_workflow::AgentTimestampMillis::new(at),
        }),
    )
}

/// One settle pass of the dependent over a scripted wire.
async fn settle_dependent_with(fx: &Fixture, router: &rakka_agent::AgentExchangeRouter) {
    let mut task = AgentTaskEntityStore::new(
        task_scope(),
        fx.tasks.clone(),
        fx.agents.clone(),
        fx.history.clone(),
    );
    task.recover(fx.now()).await.expect("the task recovers");
    task.settle_side_effects(router, fx.now())
        .await
        .expect("the settle pass runs");
}

/// The readable answer the re-driven registration converges on: an accepted
/// receipt carrying the upstream's terminal outcome.
fn outcome_receipt_router(at: u64) -> rakka_agent::AgentExchangeRouter {
    let receipt = rakka_agent::AgentDependencyRegistrationReceipt {
        upstream: upstream_scope(),
        outcome: Some(AgentTaskDependencyOutcome::Completed),
        terminal_reason: Some("result-accepted".to_string()),
        result_digest: None,
    };
    scripted_router(
        rakka_agent::AgentExchangeResult::accepted(
            AgentExchangePayload::encode(
                rakka_agent::AGENT_DEPENDENCY_REGISTRATION_RECEIPT_PAYLOAD_TYPE,
                &receipt,
            )
            .expect("the receipt encodes"),
        ),
        at,
    )
}

/// An accepted registration receipt this binary cannot decode must not
/// settle the edge. The receipt may carry an already-terminal upstream's
/// outcome — the only answer a moot registration ever gets, because the
/// upstream records no registry entry for it — so settling on unreadable
/// bytes would flip the marker both re-derivation sites quiesce on and
/// strand the dependent `Blocked` with nothing left to arrive. The exchange
/// stays outstanding instead, and the re-driven send converges on a readable
/// receipt.
#[tokio::test]
async fn an_undecodable_accepted_receipt_leaves_the_registration_unsettled() {
    let fx = fixture();
    // The dependent declares one edge; the upstream never materializes —
    // the scripted wire answers in its place.
    fx.apply_task_command_at(
        &task_scope(),
        creation(
            TASK,
            true,
            vec![AgentTaskDependencyDeclaration::new(
                upstream_scope().task().clone(),
            )],
        ),
    )
    .await
    .expect("the dependent creates");

    // The answer arrives accepted but unreadable: the encode-failure
    // fallback's empty payload, whose empty bytes never decode.
    let unreadable = scripted_router(
        rakka_agent::AgentExchangeResult::accepted(AgentExchangePayload::empty(
            rakka_agent::AGENT_DEPENDENCY_REGISTRATION_RECEIPT_PAYLOAD_TYPE,
        )),
        50,
    );
    settle_dependent_with(&fx, &unreadable).await;

    let state = state_at(&fx, &task_scope()).await;
    let task = state.task().expect("the dependent exists");
    let edge = task
        .dependencies
        .get(upstream_scope().task())
        .expect("the edge stands");
    assert!(
        !edge.registration_settled,
        "an unreadable receipt settles nothing"
    );
    assert!(edge.outcome.is_none(), "no outcome was guessed");
    assert_eq!(task.status, AgentTaskStatus::Blocked, "still waiting");

    // The re-driven exchange finds a readable receipt carrying the
    // upstream's terminal outcome; the dependent resolves from it exactly
    // as a first delivery would have.
    settle_dependent_with(&fx, &outcome_receipt_router(60)).await;

    let state = state_at(&fx, &task_scope()).await;
    let task = state.task().expect("the dependent exists");
    let edge = task
        .dependencies
        .get(upstream_scope().task())
        .expect("the edge stands");
    assert!(edge.registration_settled, "the readable receipt settles");
    assert_eq!(edge.outcome, Some(AgentTaskDependencyOutcome::Completed));
    assert_eq!(
        task.status,
        AgentTaskStatus::WaitingForInput,
        "the human dependent unblocked from the carried outcome"
    );
}

/// A refused `task-state-too-large` registration stays outstanding: the
/// bound that refused is one the upstream itself relaxes — its terminal
/// transition stops charging the growth reserve, and the terminal-answer
/// path precedes the bounds check — so the dependent must keep asking
/// rather than fail the edge and cancel itself over an outcome the upstream
/// was still going to deliver.
#[tokio::test]
async fn a_too_large_registration_refusal_stays_outstanding() {
    let fx = fixture();
    fx.apply_task_command_at(
        &task_scope(),
        creation(
            TASK,
            true,
            vec![AgentTaskDependencyDeclaration::new(
                upstream_scope().task().clone(),
            )],
        ),
    )
    .await
    .expect("the dependent creates");

    let refused = scripted_router(
        rakka_agent::AgentExchangeResult::rejected(
            "task-state-too-large",
            "the record cannot hold the registration inside its growth reserve",
            AgentExchangePayload::empty(
                rakka_agent::AGENT_DEPENDENCY_REGISTRATION_RECEIPT_PAYLOAD_TYPE,
            ),
        ),
        50,
    );
    settle_dependent_with(&fx, &refused).await;

    let state = state_at(&fx, &task_scope()).await;
    let task = state.task().expect("the dependent exists");
    let edge = task
        .dependencies
        .get(upstream_scope().task())
        .expect("the edge stands");
    assert!(
        !edge.registration_settled,
        "a bound the upstream will relax settles nothing"
    );
    assert!(edge.outcome.is_none(), "the edge is not resolved failed");
    assert_eq!(
        task.status,
        AgentTaskStatus::Blocked,
        "still waiting, never cancelling over a transient bound"
    );
    assert!(task.cancellation.is_none());

    // The upstream terminalizes — its record stops charging the reserve and
    // the terminal-answer path serves the re-driven registration the true
    // outcome. The dependent unblocks instead of having cancelled itself.
    settle_dependent_with(&fx, &outcome_receipt_router(60)).await;

    let state = state_at(&fx, &task_scope()).await;
    let task = state.task().expect("the dependent exists");
    let edge = task
        .dependencies
        .get(upstream_scope().task())
        .expect("the edge stands");
    assert!(edge.registration_settled);
    assert_eq!(edge.outcome, Some(AgentTaskDependencyOutcome::Completed));
    assert_eq!(task.status, AgentTaskStatus::WaitingForInput);
}

/// Creates the upstream and cancels it, as a person would.
async fn cancelled_upstream(fx: &Fixture) {
    fx.apply_task_command_at(&upstream_scope(), creation(UPSTREAM, true, Vec::new()))
        .await
        .expect("the upstream creates");
    fx.apply_task_command_at(
        &upstream_scope(),
        AgentTaskEntityCommand::Cancel {
            operation_id: AgentOperationId::new(
                rakka_agent::AgentOperationKind::Cancellation,
                [TENANT, UPSTREAM, "operator"],
            )
            .expect("the operation id derives"),
            reason: "no longer needed".to_string(),
        },
    )
    .await
    .expect("the cancellation applies");
}

/// Creates the dependent with a default-policy edge to the upstream. Over a
/// cancelled upstream, the creation's settle pass ends the dependent in its
/// drive. Its last two writes are the settlement that ends the dependent and
/// the publish after the drive.
async fn create_the_dependent(fx: &Fixture) -> Result<(), String> {
    fx.apply_task_command_at(
        &task_scope(),
        creation(
            TASK,
            true,
            vec![AgentTaskDependencyDeclaration::new(
                upstream_scope().task().clone(),
            )],
        ),
    )
    .await
    .map(|_| ())
    .map_err(|error| format!("{error:?}"))
}

/// How many writes the dependent's creation makes when nothing fails. The
/// store counts every task's writes, the upstream's included, so a test
/// arms its crash points from this count rather than from literals.
async fn writes_of_the_creation() -> usize {
    let fx = fixture();
    cancelled_upstream(&fx).await;
    fx.tasks.reset_writes();
    create_the_dependent(&fx)
        .await
        .expect("the dependent creates");
    fx.tasks.writes()
}

/// A dependent its registration's receipt cancels ends inside its creation's
/// settle pass, and that pass publishes the end before the create returns
/// (issue #272).
#[tokio::test]
async fn a_dependent_its_receipt_ends_publishes_its_end_before_the_create_returns() {
    use common::ended_run::{stored_state, task_history, unpublished};

    let fx = fixture();
    cancelled_upstream(&fx).await;
    create_the_dependent(&fx)
        .await
        .expect("the dependent creates");

    let state = stored_state(&fx).await;
    assert_eq!(
        state.task().expect("the dependent exists").status,
        AgentTaskStatus::Cancelled
    );
    let published: Vec<_> = task_history(&fx)
        .await
        .iter()
        .map(|entry| entry.kind)
        .collect();
    assert_eq!(
        unpublished(&state),
        [],
        "the pass that ended the task publishes its rows; published so far: {published:?}"
    );
    for kind in [
        rakka_agent::AgentTaskHistoryKind::CancellationRequested,
        rakka_agent::AgentTaskHistoryKind::Terminated,
    ] {
        assert!(
            published.contains(&kind),
            "{kind:?} is published: {published:?}"
        );
    }
}

/// The owner is lost around the publish after the drive: after the
/// settlement that ended the dependent, which is what an earlier build left on
/// record; after the rows reached the history but before they were marked so;
/// and after both. The next pass publishes what is owed, once (issue #272).
#[tokio::test]
async fn an_end_its_lost_owner_did_not_publish_is_published_by_the_next_pass() {
    use common::ended_run::{stored_state, task_history, unpublished};
    use rakka_agent::testkit::CrashPoint;
    use rakka_agent::AgentTaskHistoryKind;

    let ended = [
        AgentTaskHistoryKind::CancellationRequested,
        AgentTaskHistoryKind::Terminated,
    ];
    let count = |history: &[rakka_agent::AgentTaskHistoryEntry], kind| {
        history.iter().filter(|entry| entry.kind == kind).count()
    };
    let last = writes_of_the_creation().await;
    for (nth, point, published, owed) in [
        (last - 1, CrashPoint::AfterWrite, 0, 2),
        (last, CrashPoint::BeforeWrite, 1, 2),
        (last, CrashPoint::AfterWrite, 1, 0),
    ] {
        let fx = fixture();
        cancelled_upstream(&fx).await;
        fx.tasks.crash_at(nth, point);
        create_the_dependent(&fx)
            .await
            .expect_err("the owner is lost");
        fx.tasks.assert_crash_fired(nth, point);
        fx.tasks.survive();

        let state = stored_state(&fx).await;
        assert_eq!(
            state.task().expect("the dependent exists").status,
            AgentTaskStatus::Cancelled,
            "{point:?} at write {nth}: the end is on record"
        );
        let history = task_history(&fx).await;
        for kind in ended {
            assert_eq!(
                count(&history, kind),
                published,
                "{point:?} at write {nth}: {kind:?} published"
            );
        }
        let expected_owed: &[AgentTaskHistoryKind] = if owed == 0 { &[] } else { &ended };
        assert_eq!(
            unpublished(&state),
            expected_owed,
            "{point:?} at write {nth}: owed"
        );

        let progress = fx
            .settle_task_at(&task_scope())
            .await
            .expect("the next pass settles");
        assert_eq!(progress.history_flushed, owed, "{point:?} at write {nth}");
        assert_eq!(unpublished(&stored_state(&fx).await), []);
        let history = task_history(&fx).await;
        for kind in ended {
            assert_eq!(
                count(&history, kind),
                1,
                "{point:?} at write {nth}: {kind:?} once"
            );
        }
    }
}

/// A pass that starts with more rows owed than leave room for one transition
/// publishes them at its headroom fence, and counts them (issue #272).
#[tokio::test]
async fn a_pass_counts_the_rows_its_headroom_fence_published() {
    use common::ended_run::{stored_state, task_history, unpublished};
    use rakka_agent::testkit::CrashPoint;

    let fx = fixture();
    let dependencies: Vec<AgentTaskDependencyDeclaration> = (0..AGENT_TASK_MAX_DEPENDENCIES)
        .map(|index| {
            AgentTaskDependencyDeclaration::new(
                AgentTaskId::new(format!("upstream-{index}")).expect("the task id is valid"),
            )
        })
        .collect();
    // The owner is lost right after the creation commits: its rows are owed.
    fx.tasks.crash_at(1, CrashPoint::AfterWrite);
    fx.apply_task_command_at(&task_scope(), creation(TASK, true, dependencies))
        .await
        .expect_err("the owner is lost");
    fx.tasks.assert_crash_fired(1, CrashPoint::AfterWrite);
    fx.tasks.survive();

    let owed = unpublished(&stored_state(&fx).await).len();
    assert!(
        owed > rakka_agent::AGENT_TASK_PENDING_HISTORY_CAPACITY
            - rakka_agent::AGENT_TASK_MAX_HISTORY_PER_TRANSITION,
        "{owed} rows owed leave too little room, so the fence publishes them"
    );
    let before = task_history(&fx).await.len();
    let progress = fx
        .settle_task_at(&task_scope())
        .await
        .expect("the next pass settles");
    assert_eq!(
        progress.history_flushed,
        task_history(&fx).await.len() - before,
        "history_flushed counts every row the pass published"
    );
    assert_eq!(unpublished(&stored_state(&fx).await), []);
}
