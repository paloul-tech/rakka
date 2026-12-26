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

use std::collections::BTreeMap;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError, Weak};

use crate::definition::AgentBudgetCeilings;
use crate::identity::{AgentId, AgentTaskScope};
use crate::task::AGENT_TASK_DETAIL_MAX_LENGTH;
use rakka_agent_workflow::AgentTimestampMillis;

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

/// The most tasks one gate's fault log names at once (issue #315). Past it, a
/// task's first fault logs at debug, until a named task's warning expires or
/// the gate answers about it.
pub(crate) const WORK_GATE_FAULT_WARNED_TASKS_MAX: usize = 1024;

/// How long a task's fault warning stands while the task keeps faulting with
/// no usable answer about it: 15 minutes (issue #315). Its next fault after
/// that warns again, and a task that ended mid-outage stops holding a place.
pub(crate) const WORK_GATE_FAULT_WARNING_WINDOW_MILLIS: u64 = 15 * 60 * 1000;

/// Which tasks one wired gate has warned about, and when (issue #315).
///
/// A task's first fault is a warning; its later faults are debug, until the
/// gate gives a usable answer, start or hold, about that task, or until
/// [`WORK_GATE_FAULT_WARNING_WINDOW_MILLIS`] after the warning, when its next
/// fault warns again. An answer about one task ends no other task's outage,
/// so a gate that fails for some tasks and answers for others still warns
/// once per failing task. The fault counter counts every fault whatever this
/// says.
///
/// It is shared by every task entity wired with the same gate
/// ([`Self::for_gate`]), because a deployment may build a task facade per
/// command and drop it: a log held by one entity would forget its outage
/// with the entity.
#[derive(Debug, Default)]
pub(crate) struct AgentWorkGateFaultLog {
    /// How many tasks `warned` names, so a usable answer takes the lock only
    /// while some task is named. Written only under that lock.
    named: AtomicUsize,
    /// Each warned task's persistence id, with the time it was warned about.
    warned: Mutex<BTreeMap<String, u64>>,
}

impl AgentWorkGateFaultLog {
    /// The log every entity wired with `gate` shares: one per gate value,
    /// found by its address in a process-wide registry of weak references.
    /// An entry whose gate has dropped is pruned on the next lookup; while
    /// one is held its gate's allocation cannot be reused, so two gates never
    /// share a log.
    pub(crate) fn for_gate(gate: &Arc<dyn AgentWorkGate>) -> Arc<Self> {
        type Entry = (Weak<dyn AgentWorkGate>, Arc<AgentWorkGateFaultLog>);
        static REGISTRY: OnceLock<Mutex<Vec<Entry>>> = OnceLock::new();
        let mut entries = REGISTRY
            .get_or_init(Mutex::default)
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        entries.retain(|(held, _)| held.strong_count() > 0);
        if let Some((_, log)) = entries
            .iter()
            .find(|(held, _)| std::ptr::addr_eq(held.as_ptr(), Arc::as_ptr(gate)))
        {
            return Arc::clone(log);
        }
        let log = Arc::new(Self::default());
        entries.push((Arc::downgrade(gate), Arc::clone(&log)));
        log
    }

    /// Records a fault on `task` at `now` and answers whether to warn about
    /// it: when the task is not named, or its warning is older than the
    /// window, and the log has room for it. Expired names are dropped to make
    /// room.
    pub(crate) fn first_fault(&self, task: &AgentTaskScope, now: AgentTimestampMillis) -> bool {
        let now = now.as_millis();
        let standing =
            |warned_at: u64| now.saturating_sub(warned_at) < WORK_GATE_FAULT_WARNING_WINDOW_MILLIS;
        let key = task.persistence_id().to_string();
        let mut warned = self.warned.lock().unwrap_or_else(PoisonError::into_inner);
        if warned
            .get(&key)
            .is_some_and(|warned_at| standing(*warned_at))
        {
            return false;
        }
        if !warned.contains_key(&key) && warned.len() >= WORK_GATE_FAULT_WARNED_TASKS_MAX {
            warned.retain(|_, warned_at| standing(*warned_at));
            if warned.len() >= WORK_GATE_FAULT_WARNED_TASKS_MAX {
                return false;
            }
        }
        warned.insert(key, now);
        self.named.store(warned.len(), Ordering::Relaxed);
        true
    }

    /// Records a usable answer about `task`: its outage, if it had one, is
    /// over, and its next fault warns.
    pub(crate) fn answered(&self, task: &AgentTaskScope) {
        if self.named.load(Ordering::Relaxed) == 0 {
            return;
        }
        let mut warned = self.warned.lock().unwrap_or_else(PoisonError::into_inner);
        warned.remove(task.persistence_id().as_str());
        self.named.store(warned.len(), Ordering::Relaxed);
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

    struct Silent;

    impl AgentWorkGate for Silent {
        fn admit<'a>(&'a self, _request: &'a AgentWorkRequest) -> AgentWorkGateFuture<'a> {
            Box::pin(async { Err(AgentWorkGateError::new("silent")) })
        }
    }

    fn task(index: usize) -> AgentTaskScope {
        AgentTaskScope::new(
            crate::identity::TenantId::new("acme"),
            crate::identity::AgentTaskId::new(format!("task-{index}")).expect("the id is valid"),
        )
        .expect("the scope is valid")
    }

    fn at(millis: u64) -> AgentTimestampMillis {
        AgentTimestampMillis::new(millis)
    }

    const WINDOW: u64 = WORK_GATE_FAULT_WARNING_WINDOW_MILLIS;

    #[test]
    fn a_task_warns_once_until_an_answer_about_it() {
        let gate: Arc<dyn AgentWorkGate> = Arc::new(Silent);
        let log = AgentWorkGateFaultLog::for_gate(&gate);
        assert!(
            log.first_fault(&task(0), at(1)),
            "a task's first fault warns"
        );
        assert!(!log.first_fault(&task(0), at(2)), "its second does not");
        assert!(
            log.first_fault(&task(1), at(3)),
            "another task's first does"
        );
        log.answered(&task(1));
        assert!(
            !log.first_fault(&task(0), at(4)),
            "an answer about another task ends no outage of this one"
        );
        log.answered(&task(0));
        assert!(
            log.first_fault(&task(0), at(5)),
            "an answer about the task ends its outage"
        );
    }

    #[test]
    fn a_warning_stands_for_its_window() {
        let gate: Arc<dyn AgentWorkGate> = Arc::new(Silent);
        let log = AgentWorkGateFaultLog::for_gate(&gate);
        assert!(log.first_fault(&task(0), at(1_000)));
        assert!(!log.first_fault(&task(0), at(1_000 + WINDOW - 1)));
        assert!(
            log.first_fault(&task(0), at(1_000 + WINDOW)),
            "past its window, the next fault warns again"
        );
        assert!(
            !log.first_fault(&task(0), at(1_000 + WINDOW + 1)),
            "and starts a new window"
        );
    }

    #[test]
    fn the_log_names_a_bounded_number_of_tasks_and_drops_expired_names() {
        let gate: Arc<dyn AgentWorkGate> = Arc::new(Silent);
        let log = AgentWorkGateFaultLog::for_gate(&gate);
        assert!(log.first_fault(&task(0), at(0)));
        for index in 1..WORK_GATE_FAULT_WARNED_TASKS_MAX {
            assert!(log.first_fault(&task(index), at(WINDOW / 2)));
        }
        let extra = task(WORK_GATE_FAULT_WARNED_TASKS_MAX);
        assert!(
            !log.first_fault(&extra, at(WINDOW / 2)),
            "past the bound, a first fault does not warn"
        );
        assert!(
            log.first_fault(&extra, at(WINDOW)),
            "an expired name makes room"
        );
        assert!(
            !log.first_fault(&task(WORK_GATE_FAULT_WARNED_TASKS_MAX + 1), at(WINDOW)),
            "the names still standing keep the bound"
        );
    }

    #[test]
    fn entities_wired_with_one_gate_share_its_log() {
        let gate: Arc<dyn AgentWorkGate> = Arc::new(Silent);
        let other: Arc<dyn AgentWorkGate> = Arc::new(Silent);
        let log = AgentWorkGateFaultLog::for_gate(&gate);
        assert!(Arc::ptr_eq(&log, &AgentWorkGateFaultLog::for_gate(&gate)));
        assert!(!Arc::ptr_eq(&log, &AgentWorkGateFaultLog::for_gate(&other)));
        drop(log);
        let weak = Arc::downgrade(&AgentWorkGateFaultLog::for_gate(&gate));
        drop(gate);
        let _ = AgentWorkGateFaultLog::for_gate(&other);
        assert!(weak.upgrade().is_none(), "a dropped gate's log is pruned");
    }
}
