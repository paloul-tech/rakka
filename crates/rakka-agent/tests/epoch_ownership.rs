//! A continuous goal's epochs must be agent-owned (issue #238).
//!
//! An epoch is "a finite child task and run", and only an agent-owned
//! definition has a run. A human-owned epoch definition named an agent that
//! was never assigned the work, so a terminate of that agent held the goal
//! open until a person finished the epoch, and then cancelled it.
//!
//! Creation now refuses a continuous goal whose epoch definition is not
//! agent-owned, `task-epoch-not-agent-owned`, through a plain `Create` and a
//! delegated one alike. A goal an earlier build created that way admits no
//! further epoch by any door: `AdmitWake` is refused with the same code and
//! records nothing; an epoch's result, a hand release, a resume and an
//! activation still apply but promote nothing, as an ended goal's release
//! does (issue #181). An epoch already running runs to its end, and an
//! occurrence already parked stays parked.

use rakka_agent::testkit::ScriptedDispatcher;
use rakka_agent::{
    epoch_result_operation_id, epoch_task_id_for_wake, load_agent_task_state,
    wake_admission_command, AgentBudgetConsumption, AgentEntityAddress, AgentEpochResult,
    AgentEpochSpec, AgentExchangeEnvelope, AgentExchangeKind, AgentExchangePayload,
    AgentExchangeReply, AgentGoalLifecycleStatus, AgentGoalStatus, AgentOperationId,
    AgentOperationKind, AgentPolicyRef, AgentSchemaPolicy, AgentTask, AgentTaskEntityCommand,
    AgentTaskEntityReply, AgentTaskEntityStore, AgentTaskError, AgentTaskOwnership, AgentTaskScope,
    AgentTaskStatus, AgentTaskTerminalReason, AgentWakeBinding, AgentWakeDisposition,
    AgentWakeOutcome, AgentWakePolicy, AgentWakeScanOutcome, ScheduleRevision,
    AGENT_EPOCH_RESULT_PAYLOAD_TYPE,
};
use rakka_agent_workflow::{AgentCorrelationId, AgentTimestampMillis};
use rakka_persistence::DurableStateStore;
use std::sync::atomic::Ordering;

mod common;

use common::{
    agent_id, continuous_control_creation_command, continuous_goal_control_creation_command,
    continuous_goal_mode, continuous_goal_mode_with_epoch, epoch_scopes_for, goal_spec,
    goal_spec_draft, make_epoch_definition_human_owned, provenance, scheduled_wake_binding,
    task_definition, task_scope, wake_policy, Fixture, TASK, TENANT,
};

const NOT_AGENT_OWNED: &str = "task-epoch-not-agent-owned";

fn fixture() -> Fixture {
    Fixture::new(ScriptedDispatcher::new())
}

fn wake(due_at: u64) -> AgentWakeBinding {
    scheduled_wake_binding(due_at, ScheduleRevision::INITIAL)
}

fn admission(binding: &AgentWakeBinding) -> AgentTaskEntityCommand {
    wake_admission_command(binding.clone()).expect("the command derives")
}

fn operation(kind: AgentOperationKind, step: &str) -> AgentOperationId {
    AgentOperationId::new(kind, [TENANT, TASK, step]).expect("the operation id derives")
}

/// A continuous goal mode whose epochs run a human-owned definition.
fn human_owned_epoch_mode(policy: AgentWakePolicy) -> rakka_agent::AgentGoalMode {
    continuous_goal_mode_with_epoch(
        policy,
        Some(AgentEpochSpec {
            definition: task_definition().with_ownership(AgentTaskOwnership::Human),
            assignee: agent_id(),
            observation_scope: None,
        }),
    )
}

/// The code a command was refused with, whichever way the refusal came.
fn refusal_code(reply: Result<AgentTaskEntityReply, AgentTaskError>) -> Option<String> {
    match reply {
        Ok(AgentTaskEntityReply::Rejected { code, .. }) => Some(code),
        Err(error) => Some(error.code().to_string()),
        Ok(_) => None,
    }
}

/// Whether `reply` admitted its occurrence's epoch.
fn admitted(reply: &AgentTaskEntityReply) -> bool {
    matches!(
        reply,
        AgentTaskEntityReply::Applied { outcome }
            if matches!(
                outcome.wake,
                Some(AgentWakeOutcome::Disposition(AgentWakeDisposition::Admitted { .. }))
            )
    )
}

async fn stored_task(fx: &Fixture, scope: &AgentTaskScope) -> Option<AgentTask> {
    load_agent_task_state(&fx.tasks, scope, &AgentSchemaPolicy::default())
        .await
        .expect("the task state loads")
        .and_then(|state| state.task().cloned())
}

/// The root's gate, and its controller's admitted, released, active and
/// pending counts.
async fn controller(fx: &Fixture) -> (AgentGoalLifecycleStatus, u64, u64, usize, usize) {
    let root = stored_task(fx, &task_scope())
        .await
        .expect("the root exists");
    let controller = root
        .wake_controller
        .as_ref()
        .expect("the controller exists");
    (
        controller.lifecycle().status(),
        controller.counters().admitted,
        controller.counters().released,
        controller.active().len(),
        controller.pending().len(),
    )
}

/// The stored root record's revision.
async fn stored_revision(fx: &Fixture) -> u64 {
    fx.tasks
        .load(&task_scope().persistence_id())
        .await
        .expect("the record loads")
        .expect("the record exists")
        .revision
        .get()
}

async fn no_epoch_for(fx: &Fixture, binding: &AgentWakeBinding) -> bool {
    let (epoch, _) = epoch_scopes_for(binding.wake_id());
    stored_task(fx, &epoch).await.is_none()
}

/// The result the epoch of `binding`'s occurrence would send its goal.
fn epoch_result(binding: &AgentWakeBinding, status: AgentTaskStatus) -> AgentExchangeEnvelope {
    let epoch_task = epoch_task_id_for_wake(binding.wake_id()).expect("the epoch derives");
    let epoch_scope =
        AgentTaskScope::new(common::tenant(), epoch_task.clone()).expect("the scope is valid");
    let operation_id =
        epoch_result_operation_id(&common::tenant(), &common::goal_id(), binding.wake_id())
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

/// Hands the root an epoch's result, and returns its reply.
async fn hand_the_root(fx: &Fixture, envelope: &AgentExchangeEnvelope) -> AgentExchangeReply {
    let mut root = AgentTaskEntityStore::new(
        task_scope(),
        fx.tasks.clone(),
        fx.agents.clone(),
        fx.history.clone(),
    )
    .with_wake_timers(fx.rewake_parker.clone());
    root.recover(fx.now()).await.expect("the root recovers");
    root.accept(envelope, &fx.router, fx.now())
        .await
        .expect("the result is answered")
}

/// Creates a human-owned continuous root whose own ledger is unbounded, so it
/// can pay for a second epoch while the first still holds its budget: a
/// promotion that would happen is then never held back by the ledger, and a
/// test that sees nothing admitted sees the ownership rule.
async fn create_an_unbounded_control_root(fx: &Fixture, policy: AgentWakePolicy) {
    let mut command = continuous_control_creation_command(continuous_goal_mode(policy));
    let AgentTaskEntityCommand::Create { creation, .. } = &mut command else {
        panic!("the helper builds a creation");
    };
    creation.definition =
        common::unbounded_task_definition().with_ownership(AgentTaskOwnership::Human);
    let reply = fx
        .apply_task_command(command)
        .await
        .expect("the control root creates");
    assert!(
        matches!(reply, AgentTaskEntityReply::Applied { .. }),
        "{reply:?}"
    );
}

/// A goal an earlier build created: an agent-owned epoch at creation, its
/// first occurrence's epoch running, a second occurrence parked behind it,
/// and then the stored epoch definition made human-owned.
async fn an_existing_goal_with_an_epoch_running_and_one_parked(
    policy: AgentWakePolicy,
) -> (Fixture, AgentWakeBinding, AgentWakeBinding) {
    let fx = fixture();
    fx.instantiate_agent().await;
    create_an_unbounded_control_root(&fx, policy).await;
    let first = wake(5);
    let reply = fx
        .apply_task_command(admission(&first))
        .await
        .expect("the first wake applies");
    assert!(admitted(&reply), "{reply:?}");
    let second = wake(65_000);
    let reply = fx
        .apply_task_command(admission(&second))
        .await
        .expect("the second wake applies");
    assert!(!admitted(&reply), "the second wake parks: {reply:?}");
    make_epoch_definition_human_owned(&fx).await;
    (fx, first, second)
}

// --- creation -------------------------------------------------------------------

#[tokio::test]
async fn create_refuses_a_human_owned_epoch_definition() {
    let fx = fixture();
    fx.instantiate_agent().await;
    let reply = fx
        .apply_task_command(continuous_control_creation_command(human_owned_epoch_mode(
            wake_policy(),
        )))
        .await;
    assert_eq!(refusal_code(reply), Some(NOT_AGENT_OWNED.to_string()));
    assert!(
        stored_task(&fx, &task_scope()).await.is_none(),
        "the refused creation committed nothing"
    );
}

#[tokio::test]
async fn a_delegated_continuous_child_with_a_human_owned_epoch_is_refused() {
    let fx = fixture();
    fx.instantiate_agent().await;
    let mut command = continuous_control_creation_command(human_owned_epoch_mode(wake_policy()));
    let AgentTaskEntityCommand::Create { creation, .. } = &mut command else {
        panic!("the helper builds a creation");
    };
    let parent_task = rakka_agent::AgentTaskId::new("parent-task").expect("the id is valid");
    let parent_run = rakka_agent::AgentRunScope::new(
        common::tenant(),
        rakka_agent::AgentId::new("coordinator").expect("the id is valid"),
        rakka_agent::AgentRunId::new("parent-task-gen-1").expect("the id is valid"),
    )
    .expect("the scope is valid");
    creation.delegation = Some(Box::new(rakka_agent::AgentTaskDelegationProvenance {
        environments: Default::default(),
        knowledge_spaces: Default::default(),
        read_capabilities: Default::default(),
        delegation: rakka_agent::AgentDelegationId::new("delegation-1").expect("the id is valid"),
        parent_task: parent_task.clone(),
        parent_run,
        lineage: Vec::new(),
        ancestors: Vec::new(),
        depth: 1,
        requested_skill: rakka_agent::AgentCapabilityId::new("billing").expect("the id is valid"),
        capability_scopes: Default::default(),
        credential_bindings: Vec::new(),
        result_schema: None,
        budget: None,
        deadline: None,
    }));
    creation.parent = Some(parent_task);

    let reply = fx.apply_task_command(command).await;
    assert_eq!(refusal_code(reply), Some(NOT_AGENT_OWNED.to_string()));
    assert!(stored_task(&fx, &task_scope()).await.is_none());
}

#[tokio::test]
async fn a_human_owned_root_with_an_agent_owned_epoch_is_created() {
    let fx = fixture();
    fx.instantiate_agent().await;
    let reply = fx
        .apply_task_command(continuous_control_creation_command(continuous_goal_mode(
            wake_policy(),
        )))
        .await
        .expect("the creation applies");
    assert!(matches!(reply, AgentTaskEntityReply::Applied { .. }));
    let root = stored_task(&fx, &task_scope())
        .await
        .expect("the root exists");
    assert!(
        !root.definition.is_agent_owned(),
        "the root itself is human-owned"
    );
}

// --- an existing goal's doors -------------------------------------------------------

#[tokio::test]
async fn an_existing_human_owned_epoch_goal_refuses_a_wake() {
    let fx = fixture();
    fx.instantiate_agent().await;
    fx.create_continuous_control_task(continuous_goal_mode(wake_policy()))
        .await;
    make_epoch_definition_human_owned(&fx).await;

    let revision_before = stored_revision(&fx).await;
    let first = wake(5);
    let reply = fx.apply_task_command(admission(&first)).await;
    assert_eq!(refusal_code(reply), Some(NOT_AGENT_OWNED.to_string()));
    let reply = fx.apply_task_command(admission(&first)).await;
    assert_eq!(
        refusal_code(reply),
        Some(NOT_AGENT_OWNED.to_string()),
        "the same wake sent again is refused the same way"
    );

    let root = stored_task(&fx, &task_scope())
        .await
        .expect("the root exists");
    let counters = *root
        .wake_controller
        .as_ref()
        .expect("the controller exists")
        .counters();
    assert_eq!(
        (counters.admitted, counters.coalesced),
        (0, 0),
        "nothing was recorded"
    );
    assert_eq!(
        stored_revision(&fx).await,
        revision_before,
        "neither refusal wrote the record"
    );
    assert!(no_epoch_for(&fx, &first).await);
}

#[tokio::test]
async fn its_running_epochs_result_is_accepted_and_promotes_nothing() {
    let (fx, first, second) =
        an_existing_goal_with_an_epoch_running_and_one_parked(wake_policy()).await;
    assert_eq!(
        controller(&fx).await,
        (AgentGoalLifecycleStatus::Active, 1, 0, 1, 1)
    );

    let reply = hand_the_root(&fx, &epoch_result(&first, AgentTaskStatus::Completed)).await;

    assert!(reply.result().is_accepted(), "got {:?}", reply.result());
    assert_eq!(
        controller(&fx).await,
        (AgentGoalLifecycleStatus::Active, 1, 1, 0, 1),
        "the result is settled and released, and the parked occurrence is not admitted"
    );
    assert!(no_epoch_for(&fx, &second).await);
}

#[tokio::test]
async fn under_parallel_a_release_admits_none_of_the_parked() {
    // Two epochs run at the bound and two occurrences park behind them; a
    // bounded catch-up of two lets the controller hold both.
    let policy = wake_policy()
        .with_parallel_epochs(
            2,
            AgentPolicyRef::new("merge-results").expect("the policy ref is valid"),
        )
        .expect("the parallel policy is valid")
        .with_bounded_catch_up(2)
        .expect("the catch-up policy is valid");
    let fx = fixture();
    fx.instantiate_agent().await;
    create_an_unbounded_control_root(&fx, policy).await;
    let bindings = [wake(5), wake(65_000), wake(125_000), wake(185_000)];
    for binding in &bindings {
        fx.apply_task_command(admission(binding))
            .await
            .expect("the wake applies");
    }
    assert_eq!(
        controller(&fx).await,
        (AgentGoalLifecycleStatus::Active, 2, 0, 2, 2),
        "two epochs run at the bound and two occurrences are parked"
    );
    make_epoch_definition_human_owned(&fx).await;

    for running in &bindings[..2] {
        let reply = hand_the_root(&fx, &epoch_result(running, AgentTaskStatus::Completed)).await;
        assert!(reply.result().is_accepted(), "got {:?}", reply.result());
    }

    assert_eq!(
        controller(&fx).await,
        (AgentGoalLifecycleStatus::Active, 2, 2, 0, 2),
        "both places are freed and nothing is admitted into either"
    );
    for parked in &bindings[2..] {
        assert!(no_epoch_for(&fx, parked).await);
    }
}

#[tokio::test]
async fn complete_wake_occurrence_applies_and_admits_nothing() {
    let (fx, first, second) =
        an_existing_goal_with_an_epoch_running_and_one_parked(wake_policy()).await;

    let reply = fx
        .apply_task_command(AgentTaskEntityCommand::CompleteWakeOccurrence {
            operation_id: operation(AgentOperationKind::Command, "manual-release"),
            wake: first.wake_id().clone(),
        })
        .await
        .expect("the hand release applies");
    assert!(
        matches!(reply, AgentTaskEntityReply::Applied { .. }),
        "{reply:?}"
    );

    assert_eq!(
        controller(&fx).await,
        (AgentGoalLifecycleStatus::Active, 1, 1, 0, 1),
        "the place is freed and nothing is admitted into it"
    );
    assert!(no_epoch_for(&fx, &second).await);
}

#[tokio::test]
async fn resume_continuous_goal_applies_and_admits_nothing() {
    let fx = fixture();
    fx.instantiate_agent().await;
    fx.create_continuous_control_task(continuous_goal_mode(wake_policy()))
        .await;
    let revision = stored_task(&fx, &task_scope())
        .await
        .expect("the root exists")
        .wake_controller
        .expect("the controller exists")
        .lifecycle()
        .lifecycle_revision();
    fx.apply_task_command(AgentTaskEntityCommand::SuspendContinuousGoal {
        operation_id: operation(AgentOperationKind::LifecycleSuspend, "suspend-1"),
        expected_lifecycle_revision: revision,
        reason: Some("maintenance".to_string()),
        provenance: Box::new(provenance(10)),
    })
    .await
    .expect("the suspend applies");
    let held = wake(5);
    fx.apply_task_command(admission(&held))
        .await
        .expect("the wake applies");
    let (status, admitted_count, _, _, pending) = controller(&fx).await;
    assert_eq!(
        (status, admitted_count, pending),
        (AgentGoalLifecycleStatus::Suspended, 0, 1),
        "the suspension holds the occurrence"
    );
    make_epoch_definition_human_owned(&fx).await;
    let suspended = stored_task(&fx, &task_scope())
        .await
        .expect("the root exists")
        .wake_controller
        .expect("the controller exists")
        .lifecycle()
        .lifecycle_revision();

    let reply = fx
        .apply_task_command(AgentTaskEntityCommand::ResumeContinuousGoal {
            operation_id: operation(AgentOperationKind::LifecycleResume, "resume-1"),
            expected_lifecycle_revision: suspended,
            provenance: Box::new(provenance(11)),
        })
        .await
        .expect("the resume applies");
    assert!(
        matches!(reply, AgentTaskEntityReply::Applied { .. }),
        "{reply:?}"
    );

    assert_eq!(
        controller(&fx).await,
        (AgentGoalLifecycleStatus::Active, 0, 0, 0, 1),
        "the gate resumes and nothing is admitted"
    );
    assert!(no_epoch_for(&fx, &held).await);
}

#[tokio::test]
async fn activate_goal_applies_and_admits_nothing() {
    let fx = fixture();
    fx.instantiate_agent().await;
    fx.apply_task_command(continuous_goal_control_creation_command(
        continuous_goal_mode(wake_policy()),
        goal_spec_draft(goal_spec(), false),
    ))
    .await
    .expect("the proposed goal creates");
    let held = wake(5);
    fx.apply_task_command(admission(&held))
        .await
        .expect("the wake applies");
    let (_, admitted_count, _, _, pending) = controller(&fx).await;
    assert_eq!(
        (admitted_count, pending),
        (0, 1),
        "the proposed goal holds the occurrence"
    );
    make_epoch_definition_human_owned(&fx).await;
    let status_revision = stored_task(&fx, &task_scope())
        .await
        .expect("the root exists")
        .goal_state
        .expect("the goal record exists")
        .status_revision();

    let reply = fx
        .apply_task_command(AgentTaskEntityCommand::ActivateGoal {
            operation_id: operation(AgentOperationKind::Command, "activate"),
            expected_status_revision: status_revision,
            provenance: Box::new(provenance(20)),
        })
        .await
        .expect("the activation applies");
    assert!(
        matches!(reply, AgentTaskEntityReply::Applied { .. }),
        "{reply:?}"
    );

    let root = stored_task(&fx, &task_scope())
        .await
        .expect("the root exists");
    assert_eq!(
        root.goal_state.as_deref().map(|goal| goal.status()),
        Some(AgentGoalStatus::Active)
    );
    let (_, admitted_count, _, active, pending) = controller(&fx).await;
    assert_eq!(
        (admitted_count, active, pending),
        (0, 0, 1),
        "the goal activates and nothing is admitted"
    );
    assert!(no_epoch_for(&fx, &held).await);
}

// --- the edges ------------------------------------------------------------------------

#[tokio::test]
async fn a_goal_without_an_epoch_spec_is_unchanged() {
    let fx = fixture();
    fx.instantiate_agent().await;
    fx.create_continuous_control_task(continuous_goal_mode_with_epoch(wake_policy(), None))
        .await;
    let reply = fx.apply_task_command(admission(&wake(5))).await;
    assert_eq!(
        refusal_code(reply),
        Some("task-epoch-undefined".to_string())
    );
}

#[tokio::test]
async fn a_dead_goal_still_ends_when_its_named_agent_is_terminated() {
    let fx = fixture();
    fx.instantiate_agent().await;
    fx.create_continuous_control_task(continuous_goal_mode(wake_policy()))
        .await;
    make_epoch_definition_human_owned(&fx).await;
    fx.terminate_agent().await;
    for _round in 0..3 {
        fx.settle_task_at(&task_scope())
            .await
            .expect("the root settles");
    }
    let root = stored_task(&fx, &task_scope())
        .await
        .expect("the root exists");
    assert_eq!(
        (root.status, root.terminal_reason),
        (
            AgentTaskStatus::Cancelled,
            Some(AgentTaskTerminalReason::CancellationRequested {
                reason: "agent-terminated".to_string(),
            })
        )
    );
}

// --- the wake scanner (parity with a goal that declares no epoch) ---------------

/// A wake the goal would not admit is recorded as it always was: a goal an
/// operator retired bars the delivery, and the scanner marks the entry
/// terminal, so it is not delivered again. Only a delivery that would admit
/// an epoch is refused, as for a goal with no epoch spec.
#[tokio::test]
async fn a_wake_the_goal_would_not_admit_is_recorded_not_refused() {
    let fx = fixture();
    fx.instantiate_agent().await;
    fx.create_continuous_control_task(continuous_goal_mode(wake_policy()))
        .await;
    make_epoch_definition_human_owned(&fx).await;
    let revision = stored_task(&fx, &task_scope())
        .await
        .expect("the root exists")
        .wake_controller
        .expect("the controller exists")
        .lifecycle()
        .lifecycle_revision();
    fx.apply_task_command(AgentTaskEntityCommand::RetireContinuousGoal {
        operation_id: operation(AgentOperationKind::LifecycleTerminate, "retire-1"),
        expected_lifecycle_revision: revision,
        provenance: Box::new(provenance(10)),
    })
    .await
    .expect("the retire applies");

    fx.schedule_wake(5, ScheduleRevision::INITIAL).await;
    fx.clock.store(1_005, Ordering::SeqCst);
    let scan = fx
        .wake_scanner()
        .scan_due()
        .await
        .expect("the scan pass runs");

    assert_eq!(scan.outcomes.len(), 1, "one occurrence was due");
    let AgentWakeScanOutcome::Dispositioned {
        disposition,
        marked,
        ..
    } = &scan.outcomes[0]
    else {
        panic!("the delivery is recorded, got {:?}", scan.outcomes[0]);
    };
    assert!(
        matches!(disposition, AgentWakeDisposition::Barred { .. }),
        "got {disposition:?}"
    );
    assert!(
        marked.is_terminal(),
        "the scanner does not deliver it again"
    );
}

/// A delivery that would admit an epoch is refused, and the scanner keeps
/// it pending and delivers it again on its next pass, as it does for a goal
/// with no epoch spec. A host stops scheduling such a goal and ends it.
#[tokio::test]
async fn an_admitting_wake_to_such_a_goal_is_rejected_and_stays_pending() {
    let fx = fixture();
    fx.instantiate_agent().await;
    fx.create_continuous_control_task(continuous_goal_mode(wake_policy()))
        .await;
    make_epoch_definition_human_owned(&fx).await;
    let binding = fx.schedule_wake(5, ScheduleRevision::INITIAL).await;
    fx.clock.store(1_005, Ordering::SeqCst);

    for pass in 0..2 {
        let scan = fx
            .wake_scanner()
            .scan_due()
            .await
            .expect("the scan pass runs");
        assert_eq!(
            scan.outcomes.len(),
            1,
            "pass {pass}: the entry is still due"
        );
        let AgentWakeScanOutcome::Rejected { code, .. } = &scan.outcomes[0] else {
            panic!("pass {pass}: got {:?}", scan.outcomes[0]);
        };
        assert_eq!(code, NOT_AGENT_OWNED);
    }
    assert!(no_epoch_for(&fx, &binding).await);
}
