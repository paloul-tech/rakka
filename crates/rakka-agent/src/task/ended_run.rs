//! What a task does about a run that ended without a result (issue #254).
//!
//! A run can end on its own: a call failed, its budget ran out, somebody
//! cancelled it. The task hears only that its budget came back, so it asks
//! the run how it ended and then ends for that reason. The ask is the cancel
//! message the task already sends its runs, so it must never reach a live
//! one: [`ended_run`] is the only thing that permits it.
//!
//! Two kinds of task do not end. Each lets the ended run go and stays open for
//! another:
//!
//! - the root of a goal set to wait for a person when its budget runs out. It
//!   waits with its goal, and a top-up starts the new run
//!   ([`waits_for_budget`]);
//! - a task whose definition allows retries, when the run's work can safely be
//!   done again. The next settle pass starts the new run, with nobody asked
//!   ([`may_retry`]).

use rakka_agent_workflow::{AgentCorrelationId, AgentTimestampMillis};

use super::{
    bounded_detail, owed_child_reports, request_task_cancellation, run_outcome_operation_id,
    task_budget_refusal, terminate, AgentAssignmentGeneration, AgentAssignmentStatus,
    AgentRunCancelReceipt, AgentRunCancelRequest, AgentRunEndReport, AgentTask,
    AgentTaskAssignment, AgentTaskHistoryEntry, AgentTaskHistoryKind, AgentTaskResult,
    AgentTaskState, AgentTaskStatus, AgentTaskTerminalReason, AGENT_RUN_CANCEL_PAYLOAD_TYPE,
    AGENT_RUN_CANCEL_RECEIPT_PAYLOAD_TYPE,
};
use crate::choreography::{
    AgentEntityAddress, AgentExchangeEnvelope, AgentExchangeKind, AgentExchangePayload,
};
use crate::goal::{AgentGoalExhaustionAction, AgentGoalWaitReason};
use crate::identity::{AgentOperationId, AgentRunScope};
use crate::run::AgentRunStatus;

/// The reason a task records when it is cancelled because its run was
/// cancelled without it (issue #254).
pub const AGENT_RUN_CANCELLED_REASON: &str = "run-cancelled";

/// The code a task records when its run ended and the answer did not say how
/// (issue #254): a run replica that predates the report gave it, the receipt
/// could not be decoded, or the run refused the ask without a code.
pub const AGENT_RUN_END_UNREPORTED_CODE: &str = "unreported";

/// The reason the ask carries. An ended run only answers, so no run records
/// it.
const RUN_ENDED_REASON: &str = "run-ended";

/// The code a run that spent its budget reports:
/// [`AgentRunTerminalReason::BudgetExhausted`]'s.
///
/// [`AgentRunTerminalReason::BudgetExhausted`]: crate::run::AgentRunTerminalReason::BudgetExhausted
const RUN_BUDGET_EXHAUSTED_CODE: &str = "budget-exhausted";

/// The task's assignment, when the run serving it is over (issue #254).
///
/// This is the only proof that permits the ask, and the ask cancels a live
/// run, so none of the four conditions may be dropped:
///
/// - the task is neither terminal nor being cancelled. A cancellation sends
///   its own message and records its own reason;
/// - the run durably accepted the assignment, so there is a run to ask;
/// - the escrow ledger holds no open child. A run holds its budget from the
///   transition that assigns it and returns it only once it is terminal, so a
///   closed ledger proves the run ended. The whole ledger is asked, not only
///   this run's child: a handed-off task can still hold its source run's;
/// - the task is not a continuous goal's root. Its work is its epochs, and
///   ending it because its own run failed would stop them. Once its goal is
///   decided and nothing is out on its ledger, its decided goal ends it
///   instead (issue #273).
pub(super) fn ended_run(task: &AgentTask) -> Option<&AgentTaskAssignment> {
    if task.status.is_terminal() || task.cancellation.is_some() {
        return None;
    }
    if task.goal_mode.continuous().is_some() {
        return None;
    }
    if task.escrow.outstanding().next().is_some() {
        return None;
    }
    task.assignment
        .as_ref()
        .filter(|assignment| assignment.status == AgentAssignmentStatus::Accepted)
}

/// The ask the task owes its ended run, when it owes one now.
///
/// Owed once per generation: the journal's record of the exchange is the
/// guard. A task that asked so long ago that the journal forgot asks again
/// under the same id, and an ended run gives the same answer.
pub(super) fn owed_run_outcome_ask(
    state: &AgentTaskState,
    now: AgentTimestampMillis,
) -> AgentTaskResult<Option<AgentExchangeEnvelope>> {
    let Some(task) = state.task.as_ref() else {
        return Ok(None);
    };
    let Some(assignment) = ended_run(task) else {
        return Ok(None);
    };
    let operation_id = run_outcome_operation_id(&state.scope, assignment.generation)?;
    if state.journal.has_initiated(&operation_id) {
        return Ok(None);
    }
    let run_scope = AgentRunScope::new(
        state.scope.tenant().clone(),
        assignment.agent.clone(),
        assignment.run.clone(),
    )?;
    let request = AgentRunCancelRequest {
        task: state.scope.clone(),
        generation: assignment.generation,
        reason: RUN_ENDED_REASON.to_string(),
    };
    let payload = AgentExchangePayload::encode(AGENT_RUN_CANCEL_PAYLOAD_TYPE, &request)?;
    Ok(Some(
        AgentExchangeEnvelope::new(
            operation_id.clone(),
            AgentExchangeKind::RunCancel,
            AgentEntityAddress::Task(state.scope.clone()),
            AgentEntityAddress::Run(run_scope),
            payload,
            AgentCorrelationId::new(operation_id.as_str()),
            now,
        )?
        .with_telemetry(task.telemetry.clone()),
    ))
}

/// What an ended run answered (issue #254).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum EndedRunAnswer {
    /// The run's receipt.
    Ended {
        /// The status the run ended in.
        status: AgentRunStatus,
        /// How it ended. `None` when the run replica that answered predates
        /// the report, or the receipt could not be read.
        end: Option<AgentRunEndReport>,
    },
    /// The run's address refused the ask: its record is gone, or serves
    /// something else.
    Refused {
        /// The refusal's stable code.
        code: String,
    },
}

/// The answer the task's ended run gave, when the journal holds one the task
/// has not acted on.
///
/// Read from the journal rather than handed over by the reply, so an answer
/// that was settled and never acted on (a crash in between, or a replica that
/// predates this) is found by the next pass.
pub(super) fn ended_run_answer(state: &AgentTaskState) -> Option<EndedRunAnswer> {
    let assignment = ended_run(state.task.as_ref()?)?;
    let operation_id = run_outcome_operation_id(&state.scope, assignment.generation).ok()?;
    let result = state
        .journal
        .settled_result(&operation_id, AgentExchangeKind::RunCancel)
        .ok()
        .flatten()?;
    if !result.is_accepted() {
        return Some(EndedRunAnswer::Refused {
            code: result
                .status()
                .rejection_code()
                .unwrap_or(AGENT_RUN_END_UNREPORTED_CODE)
                .to_string(),
        });
    }
    let receipt = result
        .payload()
        .decode::<AgentRunCancelReceipt>(AGENT_RUN_CANCEL_RECEIPT_PAYLOAD_TYPE);
    Some(match receipt {
        Ok(receipt) => EndedRunAnswer::Ended {
            status: receipt.status,
            end: receipt.end,
        },
        // The run accepted the ask, so it has ended, and the settled answer
        // never changes: waiting for a readable one would wait for good.
        Err(_) => EndedRunAnswer::Ended {
            status: AgentRunStatus::Failed,
            end: None,
        },
    })
}

/// Whether the task lets its ended run go and stays open, because its goal
/// waits for a person to grant it budget or was just granted some (issue
/// #254). `end` is the run's report. `None` is an answer without one, from a
/// run replica that predates it; a refused ask is never asked about here.
///
/// It does in two cases:
///
/// - the goal is parked for its budget now, and the run ended on its budget or
///   did not say how it ended. An older replica's silence must not end a
///   parked goal;
/// - the run spent a budget that can be granted, the goal's policy for it is
///   to wait, and a person has resumed the goal: they topped it up before the
///   task heard that its run had ended. Without the resume the goal never
///   parked, and a new run would be one nobody asked for.
///
/// It never does:
///
/// - for the run of `generation`, when a top-up stopped it at its per-run cap,
///   its agent's or the deployment's ([`AgentTask::agent_cap_stop`], issues
///   #257 and #305). The owner decided the cap is a per-run limit, like the
///   time limits: the goal's policy was never asked, and a person's top-up of
///   the goal could not lift the cap. Without this, the second case would
///   take a resume from before the run for a top-up meant for it, and start
///   run after run that nobody asked for;
/// - with no assignment left. A top-up could start nothing, so the task ends.
fn waits_for_budget(
    task: &AgentTask,
    generation: AgentAssignmentGeneration,
    end: Option<&AgentRunEndReport>,
) -> bool {
    let Some(goal) = task.goal_state.as_deref() else {
        return false;
    };
    if task.agent_cap_stop == Some(generation) {
        return false;
    }
    if task.assignments >= task.definition.limits.max_assignments {
        return false;
    }
    let spent = end.filter(|end| end.code == RUN_BUDGET_EXHAUSTED_CODE);
    if goal
        .wait()
        .and_then(AgentGoalWaitReason::exhaustion)
        .is_some()
    {
        return end.is_none() || spent.is_some();
    }
    spent
        .and_then(|end| end.exhausted)
        .is_some_and(|dimension| {
            dimension.is_conserved()
                && matches!(
                    goal.spec().spec().exhaustion.action_for(dimension),
                    AgentGoalExhaustionAction::Park | AgentGoalExhaustionAction::Escalate
                )
                && goal.resumed_by_a_person()
        })
}

/// Whether the task replaces its ended run with a new one by itself (issue
/// #254). `end` is the run's report. Nobody looks before the work is done
/// again, so every condition must hold, and a missing report means no:
///
/// - the run says its work can be repeated. Only the run knows what it called,
///   so the task never works this out itself;
/// - a retry is left. A definition that does not opt in allows none;
/// - an assignment is left for the new run;
/// - the ledger can pay for it. The ledger is closed, so headroom that is
///   missing now never comes back;
/// - the goal the task holds, if it holds one, still permits work. A decided
///   goal would leave the retry unassigned.
///
/// The last three would otherwise let the run go and then start nothing.
fn may_retry(task: &AgentTask, end: Option<&AgentRunEndReport>) -> bool {
    let limits = &task.definition.limits;
    end.is_some_and(|end| end.repeatable)
        && task.run_retries < limits.max_run_retries
        && task.assignments < limits.max_assignments
        // The task's own run request, not the bound one an assignment
        // decision derives: this reads no agent and asks no gate. So it may
        // decline a retry the bound decision would have assigned, where a
        // cap narrows the request to what the ledger has left but the
        // request itself asks more: the agent's cap at zero in a dimension
        // the ledger has run out of (issue #257), or a deployment's cap
        // (issue #305), in any dimension. Declining is conservative: it
        // never spends past the ledger or a cap.
        && task_budget_refusal(task, &task.definition.run_allocation_request()).is_none()
        && task
            .goal_state
            .as_deref()
            .is_none_or(|goal| goal.status().permits_work())
}

/// What an ended run's answer does to its task.
enum EndedRunOutcome {
    /// The run was cancelled: the task requests its own cancellation.
    Cancel,
    /// The goal waits for budget: the task lets the run go and stays open.
    Release {
        /// The code the run ended with.
        code: String,
    },
    /// The run is replaced: the task lets it go and counts one retry.
    Retry {
        /// The code the run ended with.
        code: String,
    },
    /// The task ends for this reason.
    End(AgentTaskTerminalReason),
}

/// The generation whose run ended and what its answer does to the task, when
/// the task can act on one now. The one place that decides it, so the facade's
/// check before the write and the transition itself can't disagree.
fn ended_run_outcome(
    state: &AgentTaskState,
) -> Option<(AgentAssignmentGeneration, EndedRunOutcome)> {
    let task = state.task.as_ref()?;
    let assignment = ended_run(task)?;
    let failed = |code: String, cause: Option<String>, reason| {
        EndedRunOutcome::End(AgentTaskTerminalReason::RunFailed {
            agent: assignment.agent.clone(),
            run: assignment.run.clone(),
            code: bounded_detail(code),
            cause: cause.map(bounded_detail),
            reason,
        })
    };
    let released_code = |end: Option<AgentRunEndReport>| {
        bounded_detail(
            end.map_or_else(|| AGENT_RUN_END_UNREPORTED_CODE.to_string(), |end| end.code),
        )
    };
    let outcome = match ended_run_answer(state)? {
        // A cancelled run is not a failed one. A run that answers that it is
        // still winding down says the same: what it ends in is a cancel.
        EndedRunAnswer::Ended {
            status:
                AgentRunStatus::Cancelled
                | AgentRunStatus::Cancelling
                | AgentRunStatus::WaitingForReconciliation,
            ..
        } => EndedRunOutcome::Cancel,
        EndedRunAnswer::Ended { end, .. }
            if waits_for_budget(task, assignment.generation, end.as_ref()) =>
        {
            EndedRunOutcome::Release {
                code: released_code(end),
            }
        }
        EndedRunAnswer::Ended { end, .. } if may_retry(task, end.as_ref()) => {
            EndedRunOutcome::Retry {
                code: released_code(end),
            }
        }
        EndedRunAnswer::Ended { end: Some(end), .. } => failed(end.code, end.cause, end.reason),
        EndedRunAnswer::Ended { end: None, .. } => {
            failed(AGENT_RUN_END_UNREPORTED_CODE.to_string(), None, None)
        }
        EndedRunAnswer::Refused { code } => failed(code, None, None),
    };
    Some((assignment.generation, outcome))
}

/// Whether [`settle_ended_run`] would change the record. Asked before the
/// write, so a pass with nothing to do writes nothing.
pub(super) fn owes_run_end(state: &AgentTaskState) -> bool {
    ended_run_outcome(state).is_some()
}

/// Does what its ended run's answer asks of the task: ends it, or lets the run
/// go and leaves the task open, to wait with its goal for budget or to retry.
/// Returns what that owes: the reports upward, and for a cancelled run the
/// cancel every cancelled task sends, which an ended run only answers. A task
/// that stays open owes nothing.
///
/// A retry is counted in the commit that lets the run go, and nowhere else.
/// The next settle pass assigns the new run, as after any released assignment.
///
/// The ledger is closed, so a cancellation finalizes in the same commit.
/// Changes nothing when the run is not over or has not answered.
pub(super) fn settle_ended_run(
    state: &mut AgentTaskState,
    now: AgentTimestampMillis,
) -> AgentTaskResult<Vec<AgentExchangeEnvelope>> {
    let Some((generation, outcome)) = ended_run_outcome(state) else {
        return Ok(Vec::new());
    };
    let operation_id = run_outcome_operation_id(&state.scope, generation)?;
    match outcome {
        EndedRunOutcome::Cancel => request_task_cancellation(
            state,
            &operation_id,
            AgentTaskTerminalReason::CancellationRequested {
                reason: AGENT_RUN_CANCELLED_REASON.to_string(),
            },
            now,
        ),
        EndedRunOutcome::Release { code } => {
            release_ended_run(state, &operation_id, &code, now)?;
            Ok(Vec::new())
        }
        EndedRunOutcome::Retry { code } => {
            release_ended_run(state, &operation_id, &code, now)?;
            state.task_mut()?.run_retries += 1;
            Ok(Vec::new())
        }
        EndedRunOutcome::End(reason) => {
            terminate(state, &operation_id, reason, now)?;
            owed_child_reports(state, now, 0)
        }
    }
}

/// Lets the task's ended run go and leaves the task open, as a refused
/// assignment does (issue #254): it is assignable again, or blocked if a
/// dependency declared since is still open. `code` is what the run ended with.
///
/// The assignee is kept, so a new run goes to the same agent, and the next
/// generation gives it a new id. The run refused nothing, so no refusal is
/// recorded. The run's children are the run's to cancel, and its end did
/// (issue #337): the task does nothing about them, and waits for none.
/// This counts no retry: the caller does, when the release is one.
fn release_ended_run(
    state: &mut AgentTaskState,
    operation_id: &AgentOperationId,
    code: &str,
    now: AgentTimestampMillis,
) -> AgentTaskResult<()> {
    let task = state.task_mut()?;
    let Some(assignment) = task.assignment.take() else {
        return Ok(());
    };
    task.status = if task.dependencies_satisfied() {
        AgentTaskStatus::Created
    } else {
        AgentTaskStatus::Blocked
    };
    let status = task.status;
    state.updated_at = now;
    state.record_history(|sequence| {
        AgentTaskHistoryEntry::new(
            sequence,
            AgentTaskHistoryKind::AssignmentReleased,
            operation_id.clone(),
            status,
            now,
        )
        .with_assignment(&assignment)
        .with_detail(code)
    });
    Ok(())
}

#[cfg(test)]
mod tests {
    //! The four conditions of [`ended_run`], each on its own. Dropping one
    //! could cancel a live run, and most flows break several at once, so each
    //! is taken away here from a record that meets the other three.

    use super::super::lifecycle_agent_tests::{assigned_to_support, continuous_mode};
    use super::super::{assignment_operation_id, run_id_for_assignment, AgentTaskCancellation};
    use super::*;
    use crate::budget::{AgentBudgetAllocation, AgentEscrowChildId};
    use crate::definition::AgentRevisionNumber;

    fn at(millis: u64) -> AgentTimestampMillis {
        AgentTimestampMillis::new(millis)
    }

    /// A task in progress whose run accepted its assignment and has returned
    /// its budget.
    fn task_whose_run_is_over() -> AgentTaskState {
        let (scope, mut task) = assigned_to_support();
        let generation = AgentAssignmentGeneration::new(1);
        task.status = AgentTaskStatus::InProgress;
        task.assignment = Some(AgentTaskAssignment {
            generation,
            agent: task.assignee.clone().expect("the task has an assignee"),
            run: run_id_for_assignment(scope.task(), generation).expect("the run id derives"),
            status: AgentAssignmentStatus::Accepted,
            agent_definition_revision: AgentRevisionNumber::INITIAL,
            agent_settings_revision: AgentRevisionNumber::INITIAL,
            operation_id: assignment_operation_id(&scope, generation)
                .expect("the operation id derives"),
            assigned_at: at(2),
        });
        let mut state = AgentTaskState::uncreated(scope, at(1));
        state.task = Some(task);
        state
    }

    /// Whether the task may ask its run, by the predicate and by the ask.
    fn may_ask(state: &AgentTaskState) -> bool {
        let over = ended_run(state.task.as_ref().expect("the task exists")).is_some();
        let owed = owed_run_outcome_ask(state, at(10))
            .expect("the ask derives")
            .is_some();
        assert_eq!(over, owed, "the ask follows the predicate");
        over
    }

    /// The record of [`task_whose_run_is_over`] after `change`.
    fn changed(change: impl FnOnce(&mut AgentTask)) -> AgentTaskState {
        let mut state = task_whose_run_is_over();
        assert!(may_ask(&state), "the record meets all four conditions");
        change(state.task.as_mut().expect("the task exists"));
        state
    }

    #[test]
    fn an_open_ledger_forbids_the_ask() {
        let state = changed(|task| {
            let run = &task.assignment.as_ref().expect("the run is assigned").run;
            let child = AgentEscrowChildId::for_run(run).expect("the child id derives");
            task.escrow
                .open_child(child, &AgentBudgetAllocation::unbounded())
                .expect("the child opens");
        });
        assert!(!may_ask(&state));
    }

    #[test]
    fn an_assignment_no_run_accepted_forbids_the_ask() {
        let state = changed(|task| {
            task.assignment
                .as_mut()
                .expect("the run is assigned")
                .status = AgentAssignmentStatus::Offered;
        });
        assert!(!may_ask(&state));
        let state = changed(|task| task.assignment = None);
        assert!(!may_ask(&state));
    }

    #[test]
    fn a_requested_cancellation_forbids_the_ask() {
        let state = changed(|task| {
            task.cancellation = Some(Box::new(AgentTaskCancellation {
                reason: AgentTaskTerminalReason::CancellationRequested {
                    reason: "operator".to_string(),
                },
                requested_at: at(3),
            }));
        });
        assert!(!may_ask(&state));
    }

    #[test]
    fn an_ended_task_forbids_the_ask() {
        for status in [
            AgentTaskStatus::Completed,
            AgentTaskStatus::Failed,
            AgentTaskStatus::Cancelled,
        ] {
            let state = changed(|task| task.status = status);
            assert!(!may_ask(&state), "{status}");
        }
    }

    #[test]
    fn a_continuous_root_forbids_the_ask() {
        let state = changed(|task| task.goal_mode = continuous_mode(Some("epoch-agent")));
        assert!(!may_ask(&state));
    }
}
