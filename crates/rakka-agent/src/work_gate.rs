//! The deployment's work gate: the question the task entity asks before a
//! decision that would assign a run.
//!
//! A deployment supplies an [`AgentWorkGate`]. The task entity asks it before
//! an assignment decision whose outcome the answer could change, as often as
//! that decision is attempted; the answer is either to start the run with a
//! set of budget ceilings, or to hold the work under a short code. The trait's
//! documentation states the contract a gate must keep.
//!
//! A gate must bound its own latency, because the task waits on it. It sees no
//! task content: the request names the task scope, the agent, and why the work
//! arose, and nothing else.

use std::fmt;
use std::future::Future;
use std::pin::Pin;

use crate::definition::AgentBudgetCeilings;
use crate::identity::{AgentId, AgentTaskScope};
use crate::task::AGENT_TASK_DETAIL_MAX_LENGTH;

/// The most bytes a hold code may carry.
pub const AGENT_WORK_HOLD_CODE_MAX_BYTES: usize = 64;

/// The stable code of every refusal a hold causes: the task's refusal reason,
/// the code a held handoff or board claim resolves under, a
/// [`AgentTaskEntityCommand::CreateUnlessHeld`](crate::AgentTaskEntityCommand::CreateUnlessHeld)
/// creation's error, and the sharded entity's `Rejected` code. It is always
/// this code; the gate's own hold code is the detail beside it.
pub const AGENT_WORK_HELD_CODE: &str = "work-held";

/// Boxed future returned by a work gate.
pub type AgentWorkGateFuture<'a> =
    Pin<Box<dyn Future<Output = Result<AgentWorkAdmission, AgentWorkGateError>> + Send + 'a>>;

/// A deployment's gate on new work, asked before a run is assigned.
///
/// The contract a gate keeps:
///
/// - **It may be asked any number of times about the same work.** A held task
///   is asked again on every settle pass; a creation that holds is asked by
///   its command and again by the settle pass that follows it; a refused
///   [`CreateUnlessHeld`](crate::AgentTaskEntityCommand::CreateUnlessHeld) is
///   asked twice, because the refusal is re-answered once against durable
///   state; and a decision that loses a write race is asked again when it is
///   retried.
/// - **An answer decides one attempt and promises nothing.** A
///   [`AgentWorkAdmission::Start`] can still be refused by the task's own
///   budget check, and a decision retried after a lost write race asks again
///   and acts on the new answer.
/// - **Answer from what the deployment has recorded.** Never count, reserve or
///   debit anything on an answer: a gate that counts each `Start` counts the
///   same work several times. Make the answer a lookup, not a computation, and
///   bound its latency, because the task waits on it inside its command and
///   settle paths.
/// - **A hold code and an error message are stored and shown.** The hold code
///   is recorded on the task (`last_refusal`) and in its history, and an
///   error's message is returned to a `CreateUnlessHeld` caller, so neither
///   may carry credentials or personal data.
pub trait AgentWorkGate: Send + Sync {
    /// Answers whether the work may start, and under which ceilings.
    fn admit<'a>(&'a self, request: &'a AgentWorkRequest) -> AgentWorkGateFuture<'a>;
}

/// What the gate is asked about. It carries no task content.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgentWorkRequest {
    /// The task the work belongs to.
    pub task: AgentTaskScope,
    /// The agent that would run it.
    pub agent: AgentId,
    /// Why the work arose.
    pub origin: AgentWorkOrigin,
}

impl AgentWorkRequest {
    /// A request for the given task, agent and origin.
    #[must_use]
    pub fn new(task: AgentTaskScope, agent: AgentId, origin: AgentWorkOrigin) -> Self {
        Self {
            task,
            agent,
            origin,
        }
    }
}

/// Why a piece of work arose.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum AgentWorkOrigin {
    /// A root task's first assignment.
    Root,
    /// A delegated child task.
    DelegatedChild,
    /// A continuous goal's next epoch.
    Epoch,
    /// The target of a handoff.
    HandoffTarget,
    /// A team member's claim of a board task.
    TeamClaim,
}

impl AgentWorkOrigin {
    /// The stable kebab-case label for this origin.
    #[must_use]
    pub const fn as_label(self) -> &'static str {
        match self {
            Self::Root => "root",
            Self::DelegatedChild => "delegated-child",
            Self::Epoch => "epoch",
            Self::HandoffTarget => "handoff-target",
            Self::TeamClaim => "team-claim",
        }
    }
}

/// The gate's answer.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AgentWorkAdmission {
    /// Start the run, under these deployment ceilings.
    Start {
        /// Ceilings the run is narrowed to.
        ceilings: AgentBudgetCeilings,
    },
    /// Hold the work.
    Hold {
        /// Why, as a code accepted by [`validate_work_hold_code`].
        code: String,
    },
}

/// The gate could not answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgentWorkGateError {
    message: String,
}

impl AgentWorkGateError {
    /// An error with `message`, bounded to
    /// [`AGENT_TASK_DETAIL_MAX_LENGTH`] bytes on a char boundary.
    #[must_use]
    pub fn new(message: impl Into<String>) -> Self {
        let mut message = message.into();
        if message.len() > AGENT_TASK_DETAIL_MAX_LENGTH {
            message.truncate(
                (0..=AGENT_TASK_DETAIL_MAX_LENGTH)
                    .rev()
                    .find(|index| message.is_char_boundary(*index))
                    .unwrap_or(0),
            );
        }
        Self { message }
    }

    /// The bounded message.
    #[must_use]
    pub fn message(&self) -> &str {
        &self.message
    }
}

impl fmt::Display for AgentWorkGateError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "work gate failed: {}", self.message)
    }
}

impl std::error::Error for AgentWorkGateError {}

/// Checks a hold code: 1 to [`AGENT_WORK_HOLD_CODE_MAX_BYTES`] bytes of
/// lowercase ASCII letters, digits and hyphens.
pub fn validate_work_hold_code(code: &str) -> Result<(), AgentWorkGateError> {
    if code.is_empty() || code.len() > AGENT_WORK_HOLD_CODE_MAX_BYTES {
        return Err(AgentWorkGateError::new(format!(
            "a hold code must be 1 to {AGENT_WORK_HOLD_CODE_MAX_BYTES} bytes"
        )));
    }
    if !code
        .bytes()
        .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
    {
        return Err(AgentWorkGateError::new(
            "a hold code is lowercase letters, digits and hyphens",
        ));
    }
    Ok(())
}

/// What the task recorded of asking the gate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum AgentWorkAnswer {
    /// No gate was asked.
    NotAsked,
    /// The gate said start, under these ceilings.
    Start(AgentBudgetCeilings),
    /// The gate said hold, under this code.
    Hold(String),
    /// The gate could not answer; the message is bounded.
    Fault(String),
}

impl AgentWorkAnswer {
    /// The deployment ceilings, when the gate said start.
    pub(crate) fn deployment_ceilings(&self) -> Option<&AgentBudgetCeilings> {
        match self {
            Self::Start(ceilings) => Some(ceilings),
            _ => None,
        }
    }

    /// Whether the gate failed to answer.
    pub(crate) fn is_fault(&self) -> bool {
        matches!(self, Self::Fault(_))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_hold_code_must_be_short_lowercase_kebab() {
        assert!(validate_work_hold_code("monthly-allowance").is_ok());
        assert!(validate_work_hold_code("plan-2").is_ok());
        assert!(validate_work_hold_code("").is_err());
        assert!(validate_work_hold_code("Monthly").is_err());
        assert!(validate_work_hold_code("has space").is_err());
        assert!(validate_work_hold_code(&"a".repeat(64)).is_ok());
        assert!(validate_work_hold_code(&"a".repeat(65)).is_err());
    }

    #[test]
    fn a_gate_error_message_is_bounded() {
        let error = AgentWorkGateError::new("x".repeat(AGENT_TASK_DETAIL_MAX_LENGTH * 2));
        assert!(error.message().len() <= AGENT_TASK_DETAIL_MAX_LENGTH);
    }
}
