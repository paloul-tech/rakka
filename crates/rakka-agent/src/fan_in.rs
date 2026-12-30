//! Durable fan-out groups and deterministic fan-in
//! ([specification 8.7](../../../docs/plans/rakka-agent/spec.md)).
//!
//! A run's committed delegation cells *are* its fan-out membership; this
//! module adds the one durable group beside them: the [`AgentFanInCell`],
//! opened in the same compare-and-set as the first delegation with a policy
//! taken from trusted state — the goal's envelope or the wiring's default,
//! never model output — which is what "the fan-in rule MUST be fixed in
//! durable state before results are accepted" means by construction: no
//! child can exist, let alone report, before a policy is durable.
//!
//! The model chooses *when* to wait, through the declared await verb the
//! loop intercepts; the group then closes, the run parks without a resident
//! task, and each child result is an inter-entity exchange that re-activates
//! the owner. [`evaluate_fan_in`] is a pure function of the durable cells,
//! the policy, and the parent-side timeout marks, so arrival order can never
//! change what a given durable state resolves to — recovery on any node
//! recomputes the same answer or finds it already persisted.
//!
//! Resolution decides when the wait ends, never whether the goal is
//! satisfied: the bounded result table becomes the awaiting call's tool
//! result, evidence the parent model consumes, and the task's decision door
//! and the goal's evaluator still judge
//! ([specification 8.3 and 14.4](../../../docs/plans/rakka-agent/spec.md)).

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::{self, Display, Formatter};

use rakka_agent_workflow::AgentTimestampMillis;
use serde::de::Error as DeserializeError;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::Value;

use crate::delegation::{
    AgentDelegationCell, AgentDelegationError, AgentDelegationResult, AgentDelegationStatus,
    AGENT_RUN_MAX_DELEGATIONS,
};
use crate::identity::{AgentDelegationId, AgentWorkflowInvocationId};
use crate::model::AgentToolCallId;
use crate::task::{AgentTaskContent, AgentTaskStatus};
use crate::workflow_tool::{
    AgentWorkflowInvocationCell, AgentWorkflowInvocationStatus, AgentWorkflowTerminalStatus,
    AGENT_WORKFLOW_INVOCATION_ID_PREFIX,
};

/// Maximum members one fan-in group holds: the delegation cell bound, since
/// members are cell keys. Slice 4.5 widens membership across the delegation
/// and workflow-invocation cell maps, and this bound spans their *combined*
/// count — sixteen rows of digest-length identities is what the bounded
/// result table's growth reserve was measured against.
pub const AGENT_RUN_MAX_FAN_IN_MEMBERS: usize = AGENT_RUN_MAX_DELEGATIONS;

/// One fan-in group member: the key of a delegation cell or of a
/// workflow-invocation cell ([specification 8.6 and 8.7]).
///
/// On the wire a member is the raw derived id string — the disjoint
/// derivation prefixes are what distinguish the kinds — so a delegation-only
/// group persisted by slice 4.4 round-trips byte-identically, and a pre-4.5
/// node reading a mixed group sees a valid-but-unknown delegation id whose
/// absent cell reads `Unresolved`: deny-when-unknown parks the group rather
/// than resolving it early. An id under any *other* prefix decodes as a
/// delegation member for the same reason — an unknown member can park a
/// group, never resolve one.
///
/// [specification 8.6 and 8.7]: ../../../docs/plans/rakka-agent/spec.md
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum AgentFanInMemberId {
    /// A delegated specialist child, keyed by its delegation cell.
    Delegation(AgentDelegationId),
    /// A child workflow run, keyed by its invocation cell.
    WorkflowInvocation(AgentWorkflowInvocationId),
}

impl AgentFanInMemberId {
    /// The member's raw derived id.
    #[must_use]
    pub fn as_str(&self) -> &str {
        match self {
            Self::Delegation(delegation) => delegation.as_str(),
            Self::WorkflowInvocation(invocation) => invocation.as_str(),
        }
    }

    /// The delegation id, when the member is a delegation.
    #[must_use]
    pub const fn delegation(&self) -> Option<&AgentDelegationId> {
        match self {
            Self::Delegation(delegation) => Some(delegation),
            Self::WorkflowInvocation(_) => None,
        }
    }

    /// The invocation id, when the member is a workflow invocation.
    #[must_use]
    pub const fn workflow_invocation(&self) -> Option<&AgentWorkflowInvocationId> {
        match self {
            Self::Delegation(_) => None,
            Self::WorkflowInvocation(invocation) => Some(invocation),
        }
    }
}

impl From<AgentDelegationId> for AgentFanInMemberId {
    fn from(delegation: AgentDelegationId) -> Self {
        Self::Delegation(delegation)
    }
}

impl From<AgentWorkflowInvocationId> for AgentFanInMemberId {
    fn from(invocation: AgentWorkflowInvocationId) -> Self {
        Self::WorkflowInvocation(invocation)
    }
}

impl Display for AgentFanInMemberId {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl PartialOrd for AgentFanInMemberId {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for AgentFanInMemberId {
    /// Raw-string order, so a widened member set iterates exactly as the
    /// 4.4 delegation-id set did; the variant only tie-breaks a string
    /// collision honest derivation cannot produce.
    fn cmp(&self, other: &Self) -> Ordering {
        self.as_str()
            .cmp(other.as_str())
            .then_with(|| match (self, other) {
                (Self::Delegation(_), Self::WorkflowInvocation(_)) => Ordering::Less,
                (Self::WorkflowInvocation(_), Self::Delegation(_)) => Ordering::Greater,
                _ => Ordering::Equal,
            })
    }
}

impl Serialize for AgentFanInMemberId {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for AgentFanInMemberId {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = String::deserialize(deserializer)?;
        if value.starts_with(AGENT_WORKFLOW_INVOCATION_ID_PREFIX) {
            AgentWorkflowInvocationId::new(value)
                .map(Self::WorkflowInvocation)
                .map_err(DeserializeError::custom)
        } else {
            AgentDelegationId::new(value)
                .map(Self::Delegation)
                .map_err(DeserializeError::custom)
        }
    }
}

/// When a fan-in group's wait ends
/// ([specification 8.7](../../../docs/plans/rakka-agent/spec.md): all, an
/// early satisfying result, or a quorum).
///
/// Fixed from trusted state at group open and immutable thereafter. The
/// policy-evaluator variant of the specification's menu is a deferred slot
/// behind the non-exhaustive enum.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
#[non_exhaustive]
pub enum AgentFanInPolicy {
    /// Wait for every member to settle; satisfied only when all succeeded.
    All,
    /// Resolve on the first succeeded member, or unsatisfied when no member
    /// can succeed anymore.
    Any,
    /// Resolve when `n` members succeeded, or early-unsatisfied when the
    /// unresolved remainder can no longer reach `n`.
    Quorum {
        /// The quorum size; validated `1 ..= AGENT_RUN_MAX_FAN_IN_MEMBERS`.
        n: u32,
    },
}

impl AgentFanInPolicy {
    /// Rejects a quorum that can never be satisfied or never resolve early.
    pub fn validate(&self) -> AgentDelegationResult<()> {
        if let Self::Quorum { n } = self {
            let maximum = AGENT_RUN_MAX_FAN_IN_MEMBERS as u32;
            if *n < 1 || *n > maximum {
                return Err(AgentDelegationError::QuorumInvalid { n: *n, maximum });
            }
        }
        Ok(())
    }

    /// Stable kebab-case label.
    #[must_use]
    pub const fn as_label(&self) -> &'static str {
        match self {
            Self::All => "all",
            Self::Any => "any",
            Self::Quorum { .. } => "quorum",
        }
    }
}

impl Default for AgentFanInPolicy {
    /// `All` is the safe default: it gathers every child's evidence and
    /// invents no early exit the goal did not ask for.
    fn default() -> Self {
        Self::All
    }
}

/// The closed vocabulary of the declared await verb.
///
/// Deliberately without a policy argument: the policy is trusted state fixed
/// at group open, and model output may choose when to wait, never what the
/// rule is.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentFanInToolCall {
    /// An optional wait deadline, in epoch milliseconds; the envelope's
    /// deadline still bounds it.
    #[serde(default)]
    pub deadline: Option<AgentTimestampMillis>,
}

impl AgentFanInToolCall {
    /// Parses the await verb's arguments, failing closed on anything beyond
    /// the declared vocabulary.
    pub fn parse(arguments: &Value) -> AgentDelegationResult<Self> {
        if arguments.is_null() {
            return Ok(Self::default());
        }
        serde_json::from_value(arguments.clone()).map_err(|error| {
            AgentDelegationError::InvalidArguments {
                message: error.to_string(),
            }
        })
    }
}

/// How one fan-in resolution ended, as a stable bounded code.
pub mod resolution_code {
    /// Every member settled under the `All` policy.
    pub const ALL_SETTLED: &str = "all-settled";
    /// A member succeeded under the `Any` policy.
    pub const ANY_SATISFIED: &str = "any-satisfied";
    /// The quorum was reached.
    pub const QUORUM_SATISFIED: &str = "quorum-satisfied";
    /// No unresolved member could satisfy the policy anymore.
    pub const UNSATISFIABLE: &str = "unsatisfiable";
    /// The parent-side deadline marked the stragglers timed out.
    pub const TIMED_OUT: &str = "timed-out";
}

/// One fan-in group's deterministic resolution — absorbing once persisted.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentFanInResolution {
    /// Whether the policy's predicate held.
    pub satisfied: bool,
    /// The members whose success satisfied it, in deterministic set order;
    /// empty when unsatisfied. Evidence, not decision: under `Any` and
    /// `Quorum` it holds the successes recorded when resolution first ran,
    /// so its contents can vary with arrival timing even though `satisfied`
    /// and `code` — the decision — cannot.
    pub satisfied_by: Vec<AgentFanInMemberId>,
    /// Stable resolution code ([`resolution_code`]).
    pub code: String,
    /// When the resolution was computed and persisted.
    pub resolved_at: AgentTimestampMillis,
}

/// The one durable fan-out group of a run.
///
/// Opened implicitly in the compare-and-set that commits the first
/// delegation; every later delegation joins at its own commit; the await
/// verb closes it. A resolved group is absorbing — the next delegation the
/// model commits replaces it with a fresh open group, so sequential rounds
/// of fan-out are one cell, not a history.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AgentFanInCell {
    /// The policy fixed at group open, from trusted state.
    pub policy: AgentFanInPolicy,
    /// The members; keys of the run's delegation and workflow-invocation
    /// cells.
    pub members: BTreeSet<AgentFanInMemberId>,
    /// The turn that opened the group.
    pub opened_turn: u64,
    /// When the group opened.
    pub opened_at: AgentTimestampMillis,
    /// Whether the await verb has closed membership.
    #[serde(default)]
    pub closed: bool,
    /// The await call the resolution answers, once closed.
    #[serde(default)]
    pub await_call: Option<AgentToolCallId>,
    /// The turn that closed the group, once closed.
    #[serde(default)]
    pub await_turn: Option<u64>,
    /// The parent-side wait deadline, when one is in force.
    #[serde(default)]
    pub deadline: Option<AgentTimestampMillis>,
    /// Members the parent marked timed out — a parent-side disposition,
    /// never a forged child result.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub timed_out: BTreeSet<AgentFanInMemberId>,
    /// The deterministic resolution, once computed — absorbing.
    #[serde(default)]
    pub resolution: Option<AgentFanInResolution>,
}

impl AgentFanInCell {
    /// The durable span identity of the `wait` segment that parked `run` on
    /// this group, derived from the run's trace context, the run, and the
    /// group's own identity: the turn and the time it was opened at.
    ///
    /// The run is in the material because a trace context is not one run's:
    /// a host that creates several tasks inside one request hands every run
    /// the same context, and two of them can open a group in the same turn
    /// and millisecond.
    ///
    /// Stored nowhere. The park and the transition that resolves the group
    /// both derive it, and agree because neither input moves in between: a
    /// group stays on the record until a later committed delegation replaces
    /// it, and none can be committed while the run waits on it; the run's
    /// context is the one its assignment recorded. `None` for a run with no
    /// trace context, which has no identity to derive.
    #[must_use]
    pub fn parked_span_identity(
        &self,
        run: &crate::identity::AgentRunScope,
        run_context: &rakka_agent_workflow::AgentTelemetryContext,
    ) -> Option<rakka_agent_workflow::AgentTraceContext> {
        crate::observability::agent_durable_span_identity(
            run_context,
            &[
                "wait",
                crate::observability::AGENT_WAIT_KIND_CHILDREN,
                &run.key(),
                &self.opened_turn.to_string(),
                &self.opened_at.as_millis().to_string(),
            ],
        )
    }

    /// Opens a group with its first member.
    #[must_use]
    pub fn open(
        policy: AgentFanInPolicy,
        member: AgentFanInMemberId,
        turn: u64,
        now: AgentTimestampMillis,
    ) -> Self {
        Self {
            policy,
            members: BTreeSet::from([member]),
            opened_turn: turn,
            opened_at: now,
            closed: false,
            await_call: None,
            await_turn: None,
            deadline: None,
            timed_out: BTreeSet::new(),
            resolution: None,
        }
    }

    /// Whether the group awaits children: closed and unresolved.
    #[must_use]
    pub const fn awaiting(&self) -> bool {
        self.closed && self.resolution.is_none()
    }
}

/// One member's disposition, read from its durable cell.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MemberDisposition {
    /// Nothing decidable yet: the send or start is pending, or the child
    /// exists and has not reported. An indeterminate child rests here until
    /// it reconciles child-side or the parent's deadline marks it timed out —
    /// the honest branch for an unknowable outcome.
    Unresolved,
    /// The child completed its task or workflow run.
    Succeeded,
    /// The child failed, or the send or start settled without reaching one.
    Failed,
    /// The child was cancelled.
    Cancelled,
    /// The parent's deadline marked the member timed out.
    TimedOut,
}

impl MemberDisposition {
    /// Stable kebab-case label for the bounded result table.
    const fn as_label(self) -> &'static str {
        match self {
            Self::Unresolved => "unresolved",
            Self::Succeeded => "succeeded",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
            Self::TimedOut => "timed-out",
        }
    }
}

fn member_disposition(
    cell: &AgentFanInCell,
    member: &AgentFanInMemberId,
    delegations: &BTreeMap<AgentDelegationId, Box<AgentDelegationCell>>,
    workflow_invocations: &BTreeMap<AgentWorkflowInvocationId, Box<AgentWorkflowInvocationCell>>,
) -> MemberDisposition {
    if cell.timed_out.contains(member) {
        return MemberDisposition::TimedOut;
    }
    match member {
        // A member without a cell is unreachable by construction — members
        // are cell keys — but an absent cell must never resolve a policy, so
        // it reads unresolved: deny-when-unknown.
        AgentFanInMemberId::Delegation(delegation) => {
            let Some(delegation) = delegations.get(delegation) else {
                return MemberDisposition::Unresolved;
            };
            match &delegation.status {
                AgentDelegationStatus::Pending => MemberDisposition::Unresolved,
                AgentDelegationStatus::Conflicted { .. } | AgentDelegationStatus::Failed { .. } => {
                    MemberDisposition::Failed
                }
                AgentDelegationStatus::ChildCreated { .. } => match &delegation.result {
                    None => MemberDisposition::Unresolved,
                    Some(result) => match result.status {
                        AgentTaskStatus::Completed => MemberDisposition::Succeeded,
                        AgentTaskStatus::Cancelled => MemberDisposition::Cancelled,
                        _ => MemberDisposition::Failed,
                    },
                },
            }
        }
        AgentFanInMemberId::WorkflowInvocation(invocation) => {
            let Some(invocation) = workflow_invocations.get(invocation) else {
                return MemberDisposition::Unresolved;
            };
            match &invocation.status {
                AgentWorkflowInvocationStatus::Pending => MemberDisposition::Unresolved,
                AgentWorkflowInvocationStatus::Conflicted { .. }
                | AgentWorkflowInvocationStatus::Failed { .. } => MemberDisposition::Failed,
                AgentWorkflowInvocationStatus::Started { .. } => match &invocation.result {
                    None => MemberDisposition::Unresolved,
                    Some(result) => match result.status {
                        AgentWorkflowTerminalStatus::Completed => MemberDisposition::Succeeded,
                        AgentWorkflowTerminalStatus::Cancelled => MemberDisposition::Cancelled,
                        AgentWorkflowTerminalStatus::Failed => MemberDisposition::Failed,
                    },
                },
            }
        }
    }
}

/// Evaluates a closed group against the durable cells: `Some` exactly when
/// the policy resolves on this state.
///
/// Pure and order-free — every input is durable state, so the same state
/// evaluates identically on any node, after any restart, in any arrival
/// order. Failed, cancelled, and timed-out members are explicit dispositions
/// the policy branches on; an indeterminate child stays unresolved until
/// reconciled or timed out ([specification 8.7]).
///
/// [specification 8.7]: ../../../docs/plans/rakka-agent/spec.md
#[must_use]
pub fn evaluate_fan_in(
    cell: &AgentFanInCell,
    delegations: &BTreeMap<AgentDelegationId, Box<AgentDelegationCell>>,
    workflow_invocations: &BTreeMap<AgentWorkflowInvocationId, Box<AgentWorkflowInvocationCell>>,
    now: AgentTimestampMillis,
) -> Option<AgentFanInResolution> {
    if !cell.awaiting() {
        return None;
    }
    let mut succeeded = Vec::new();
    let mut unresolved = 0_usize;
    let mut timed_out = 0_usize;
    for member in &cell.members {
        match member_disposition(cell, member, delegations, workflow_invocations) {
            MemberDisposition::Succeeded => succeeded.push(member.clone()),
            MemberDisposition::Unresolved => unresolved += 1,
            MemberDisposition::TimedOut => timed_out += 1,
            MemberDisposition::Failed | MemberDisposition::Cancelled => {}
        }
    }

    let resolve = |satisfied: bool, satisfied_by: Vec<AgentFanInMemberId>, code: &str| {
        Some(AgentFanInResolution {
            satisfied,
            satisfied_by,
            code: code.to_string(),
            resolved_at: now,
        })
    };
    let unsatisfied_code = if timed_out > 0 {
        resolution_code::TIMED_OUT
    } else {
        resolution_code::UNSATISFIABLE
    };

    match cell.policy {
        AgentFanInPolicy::All => {
            if unresolved > 0 {
                return None;
            }
            let satisfied = succeeded.len() == cell.members.len();
            let code = if satisfied {
                resolution_code::ALL_SETTLED
            } else if timed_out > 0 {
                resolution_code::TIMED_OUT
            } else {
                resolution_code::ALL_SETTLED
            };
            // The documented invariant: `satisfied_by` is evidence of what
            // satisfied the policy, so an unsatisfied resolution carries
            // none — per-member outcomes stay readable from the cells.
            let satisfied_by = if satisfied { succeeded } else { Vec::new() };
            resolve(satisfied, satisfied_by, code)
        }
        AgentFanInPolicy::Any => {
            if !succeeded.is_empty() {
                return resolve(true, succeeded, resolution_code::ANY_SATISFIED);
            }
            if unresolved > 0 {
                return None;
            }
            resolve(false, Vec::new(), unsatisfied_code)
        }
        AgentFanInPolicy::Quorum { n } => {
            let n = n as usize;
            if succeeded.len() >= n {
                return resolve(true, succeeded, resolution_code::QUORUM_SATISFIED);
            }
            if succeeded.len() + unresolved >= n {
                return None;
            }
            resolve(false, Vec::new(), unsatisfied_code)
        }
    }
}

/// The members whose disposition is still unresolved: what a parent-side
/// deadline marks timed out ([specification 8.7]: timed-out children are an
/// explicit policy branch, decided by the parent, never a forged result).
///
/// [specification 8.7]: ../../../docs/plans/rakka-agent/spec.md
#[must_use]
pub fn unresolved_members(
    cell: &AgentFanInCell,
    delegations: &BTreeMap<AgentDelegationId, Box<AgentDelegationCell>>,
    workflow_invocations: &BTreeMap<AgentWorkflowInvocationId, Box<AgentWorkflowInvocationCell>>,
) -> Vec<AgentFanInMemberId> {
    cell.members
        .iter()
        .filter(|member| {
            member_disposition(cell, member, delegations, workflow_invocations)
                == MemberDisposition::Unresolved
        })
        .cloned()
        .collect()
}

/// The members a resolved group stopped waiting for although their child never
/// reported a terminal outcome: still unresolved, or already marked timed out
/// by the parent's deadline.
///
/// This is the *chase* set of [specification 8.7]: the group has moved on, but
/// the child it left behind may still be running and spending, so the parent
/// owes it a cancellation request. It deliberately differs from
/// [`unresolved_members`], which answers the different question a *firing*
/// deadline asks — which members to mark timed out. A member the deadline
/// already marked is no longer unresolved, yet it is exactly the member the
/// chase must still reach, so reusing that set here would chase nobody after a
/// deadline fires.
///
/// [specification 8.7]: ../../../docs/plans/rakka-agent/spec.md
#[must_use]
pub fn unreported_members(
    cell: &AgentFanInCell,
    delegations: &BTreeMap<AgentDelegationId, Box<AgentDelegationCell>>,
    workflow_invocations: &BTreeMap<AgentWorkflowInvocationId, Box<AgentWorkflowInvocationCell>>,
) -> Vec<AgentFanInMemberId> {
    cell.members
        .iter()
        .filter(|member| {
            matches!(
                member_disposition(cell, member, delegations, workflow_invocations),
                MemberDisposition::Unresolved | MemberDisposition::TimedOut
            )
        })
        .cloned()
        .collect()
}

/// Maximum escaped bytes of the terminal-reason code one result-table row
/// repeats.
///
/// The full bounded reason lives on the cell; the table repeats only enough
/// to steer the model. The size is the reason's JSON-escaped size, so a
/// reason made of quotes or control characters cannot widen its row.
const FAN_IN_TABLE_REASON_MAX_BYTES: usize = 64;

/// Maximum escaped bytes of the workflow tool name one result-table row
/// repeats. The full name lives on the invocation cell.
const FAN_IN_TABLE_TOOL_MAX_BYTES: usize = 128;

/// The `resolution` value of a result table.
fn resolution_value(cell: &AgentFanInCell) -> Option<Value> {
    cell.resolution.as_ref().map(|resolution| {
        serde_json::json!({
            "satisfied": resolution.satisfied,
            "code": resolution.code,
        })
    })
}

/// The outcome-only table: the group's policy and resolution, built exactly
/// as the full table builds them, marked truncated, with no rows.
///
/// It is built from fixed vocabulary only (a policy label and a resolution
/// code), so it is far under the inline bound for every policy and code.
fn fan_in_outcome_table(cell: &AgentFanInCell) -> Value {
    serde_json::json!({
        "policy": cell.policy.as_label(),
        "resolution": resolution_value(cell),
        "truncated": true,
    })
}

/// The content a resolved group records as its awaiting call's result: the
/// full `table` when it fits the inline bound, otherwise the outcome-only
/// table, so the call always gets a result.
///
/// The await call always gets a result, by type: the outcome table is built
/// from fixed vocabulary, at most 95 bytes, so it is always inside the inline
/// bound and is wrapped directly.
pub(crate) fn fan_in_result_content(cell: &AgentFanInCell, table: Value) -> AgentTaskContent {
    AgentTaskContent::inline(table)
        .unwrap_or_else(|_| AgentTaskContent::Inline(fan_in_outcome_table(cell)))
}

/// Cuts a value to its escaped bound, noting in `cut` when it changed.
fn cut_to(value: &str, max: usize, cut: &mut bool) -> String {
    let bounded = crate::run::bounded_escaped(value, max);
    if bounded.len() != value.len() {
        *cut = true;
    }
    bounded
}

/// The digest a row repeats: only one in its algorithm's own form, so a
/// malformed value of any length never reaches the table.
fn row_digest(
    result_digest: Option<&crate::task::AgentContentDigest>,
    cut: &mut bool,
) -> Option<String> {
    match result_digest {
        Some(digest) if digest.is_well_formed() => Some(digest.value.clone()),
        Some(_) => {
            *cut = true;
            None
        }
        None => None,
    }
}

/// The bounded result table a resolved group records as the awaiting call's
/// tool result: one row of delegation identity, disposition, terminal status,
/// and reference digest per member — evidence the parent model consumes,
/// never child content, and never a goal decision
/// ([specification 8.3 and 14.4](../../../docs/plans/rakka-agent/spec.md)).
///
/// Bounded by construction: at most [`AGENT_RUN_MAX_FAN_IN_MEMBERS`] rows.
/// Identities are digest-length, labels are stable codes, the workflow tool
/// name and the terminal reason are cut to `FAN_IN_TABLE_TOOL_MAX_BYTES` and
/// `FAN_IN_TABLE_REASON_MAX_BYTES` escaped bytes, and a digest is repeated
/// only when it is well formed. A row where any of these changed carries
/// `"truncated": true`. The widest table is 7,947 bytes, inside the
/// 8,192-byte inline bound. The child task ids are *not* repeated here — each
/// send's receipt already recorded them as that call's tool result, and the
/// delegation id keys back to the cell that holds them.
#[must_use]
pub fn fan_in_result_table(
    cell: &AgentFanInCell,
    delegations: &BTreeMap<AgentDelegationId, Box<AgentDelegationCell>>,
    workflow_invocations: &BTreeMap<AgentWorkflowInvocationId, Box<AgentWorkflowInvocationCell>>,
) -> Value {
    let children: Vec<Value> = cell
        .members
        .iter()
        .map(|member| {
            let disposition = member_disposition(cell, member, delegations, workflow_invocations);
            let mut cut = false;
            let mut row = match member {
                AgentFanInMemberId::Delegation(delegation) => {
                    let result = delegations
                        .get(delegation)
                        .and_then(|cell| cell.result.as_ref());
                    serde_json::json!({
                        "delegation": member.as_str(),
                        "disposition": disposition.as_label(),
                        "status": result.map(|result| result.status.as_label()),
                        "terminal-reason": result
                            .and_then(|result| result.terminal_reason.as_deref())
                            .map(|reason| cut_to(reason, FAN_IN_TABLE_REASON_MAX_BYTES, &mut cut)),
                        "result-digest": row_digest(
                            result.and_then(|result| result.result_digest.as_ref()),
                            &mut cut,
                        ),
                    })
                }
                AgentFanInMemberId::WorkflowInvocation(invocation) => {
                    let invocation_cell = workflow_invocations.get(invocation);
                    let result = invocation_cell.and_then(|cell| cell.result.as_ref());
                    let tool = invocation_cell.map(|cell| {
                        cut_to(
                            cell.record.workflow_tool.as_str(),
                            FAN_IN_TABLE_TOOL_MAX_BYTES,
                            &mut cut,
                        )
                    });
                    serde_json::json!({
                        "workflow-invocation": member.as_str(),
                        "workflow-tool": tool,
                        "disposition": disposition.as_label(),
                        "status": result.map(|result| result.status.as_label()),
                        "terminal-reason": result
                            .and_then(|result| result.terminal_reason.as_deref())
                            .map(|reason| cut_to(reason, FAN_IN_TABLE_REASON_MAX_BYTES, &mut cut)),
                        "result-digest": row_digest(
                            result.and_then(|result| result.result_digest.as_ref()),
                            &mut cut,
                        ),
                    })
                }
            };
            if cut {
                row["truncated"] = Value::Bool(true);
            }
            row
        })
        .collect();
    serde_json::json!({
        "policy": cell.policy.as_label(),
        "resolution": resolution_value(cell),
        "children": children,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::definition::AgentWorkflowToolId;
    use crate::definition::{AgentCapabilityId, AgentTaskDefinitionId};
    use crate::delegation::{
        delegation_id_for, AgentDelegationChildResult, AgentDelegationRecord, AgentDelegationTarget,
    };
    use crate::identity::{AgentId, AgentRunId, AgentRunScope, AgentTaskId, TenantId};
    use crate::task::{AgentContentDigest, AgentDigestAlgorithm, AgentTaskContent};
    use crate::workflow_tool::AgentWorkflowChildResult;
    use rakka_agent_workflow::{AgentEffectId, AgentTelemetryContext};

    fn traced() -> AgentTelemetryContext {
        AgentTelemetryContext {
            trace_parent: Some(
                "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01".to_string(),
            ),
            ..AgentTelemetryContext::default()
        }
    }

    #[test]
    fn a_groups_park_identity_is_derived_from_the_run_context_and_the_group() {
        let member = AgentFanInMemberId::Delegation(
            delegation_id_for(&scope(), 1, 0).expect("delegation id"),
        );
        let cell = AgentFanInCell::open(
            AgentFanInPolicy::All,
            member,
            3,
            AgentTimestampMillis::new(40),
        );
        let identity = cell
            .parked_span_identity(&scope(), &traced())
            .expect("a traced run derives an identity");
        assert_eq!(
            cell.parked_span_identity(&scope(), &traced()),
            Some(identity.clone()),
            "the park and the resolution derive the same identity"
        );
        let mut later_turn = cell.clone();
        later_turn.opened_turn = 4;
        let mut later_time = cell.clone();
        later_time.opened_at = AgentTimestampMillis::new(41);
        for other in [later_turn, later_time] {
            assert_ne!(
                other
                    .parked_span_identity(&scope(), &traced())
                    .expect("identity")
                    .span_id,
                identity.span_id,
                "another group is another park"
            );
        }
        // Two runs a host created inside one request share its trace
        // context, and fan out in the same turn and millisecond under a
        // coarse clock: they are two parks, not one span id twice.
        let other_run = AgentRunScope::new(
            TenantId::new("acme"),
            AgentId::new("coordinator").expect("agent id"),
            AgentRunId::new("run-2").expect("run id"),
        )
        .expect("run scope");
        assert_ne!(
            cell.parked_span_identity(&other_run, &traced())
                .expect("identity")
                .span_id,
            identity.span_id,
            "another run is another park"
        );
        assert_eq!(
            cell.parked_span_identity(&scope(), &AgentTelemetryContext::default()),
            None,
            "a run with no trace context derives none"
        );
    }

    fn scope() -> AgentRunScope {
        AgentRunScope::new(
            TenantId::new("acme"),
            AgentId::new("coordinator").expect("agent id"),
            AgentRunId::new("run-1").expect("run id"),
        )
        .expect("run scope")
    }

    fn cell_for(slot: usize) -> (AgentDelegationId, Box<AgentDelegationCell>) {
        let delegation = delegation_id_for(&scope(), 1, slot).expect("delegation id");
        let record = AgentDelegationRecord {
            environments: Default::default(),
            knowledge_spaces: Default::default(),
            read_capabilities: Default::default(),
            delegation: delegation.clone(),
            goal: None,
            parent_task: AgentTaskId::new("ticket-1").expect("task id"),
            parent_run: scope(),
            lineage: Vec::new(),
            ancestors: Vec::new(),
            depth: 1,
            requested_skill: AgentCapabilityId::new("translation").expect("capability"),
            resolved: AgentDelegationTarget::new(
                AgentId::new("translator").expect("agent id"),
                AgentTaskDefinitionId::new("translate-document").expect("definition id"),
            ),
            a2a_message_id: delegation.as_str().to_string(),
            deduplication_key: delegation.as_str().to_string(),
            turn: 1,
            slot,
            effect: AgentEffectId::new(format!("effect-{slot}")),
            call_id: crate::model::AgentToolCallId::new(format!("call-{slot}")).expect("call id"),
            input: crate::task::AgentTaskContent::inline(serde_json::json!({"text": "hello"}))
                .expect("bounded input"),
            result_schema: None,
            budget: None,
            granted_descendants: None,
            deadline: None,
            definition_revision: crate::definition::AgentRevisionNumber::new(1),
            settings_revision: crate::definition::AgentRevisionNumber::new(1),
            telemetry: AgentTelemetryContext::default(),
            created_at: AgentTimestampMillis::new(1),
        };
        (
            delegation,
            Box::new(AgentDelegationCell::pending(Box::new(record))),
        )
    }

    fn child_created(cell: &mut AgentDelegationCell, slot: usize) {
        cell.settle_child_created(
            AgentTaskId::new(format!("child-{slot}")).expect("task id"),
            None,
            AgentTimestampMillis::new(2),
        );
    }

    fn with_result(cell: &mut AgentDelegationCell, status: AgentTaskStatus) {
        cell.record_child_result(AgentDelegationChildResult {
            status,
            terminal_reason: None,
            result_digest: Some(AgentContentDigest::sha256_of_bytes(b"result")),
            child_run: None,
            descendants_created: 0,
            recorded_at: AgentTimestampMillis::new(3),
        });
    }

    struct Group {
        cell: AgentFanInCell,
        delegations: BTreeMap<AgentDelegationId, Box<AgentDelegationCell>>,
        workflow_invocations: BTreeMap<AgentWorkflowInvocationId, Box<AgentWorkflowInvocationCell>>,
    }

    fn make_group(policy: AgentFanInPolicy, size: usize) -> Group {
        let mut delegations = BTreeMap::new();
        let mut cell: Option<AgentFanInCell> = None;
        for slot in 0..size {
            let (id, delegation) = cell_for(slot);
            match cell.as_mut() {
                None => {
                    cell = Some(AgentFanInCell::open(
                        policy,
                        AgentFanInMemberId::from(id.clone()),
                        1,
                        AgentTimestampMillis::new(1),
                    ));
                }
                Some(cell) => {
                    cell.members.insert(AgentFanInMemberId::from(id.clone()));
                }
            }
            delegations.insert(id, delegation);
        }
        let mut cell = cell.expect("at least one member");
        cell.closed = true;
        cell.await_call = Some(crate::model::AgentToolCallId::new("await-1").expect("call id"));
        Group {
            cell,
            delegations,
            workflow_invocations: BTreeMap::new(),
        }
    }

    fn member_ids(group: &Group) -> Vec<AgentDelegationId> {
        group
            .cell
            .members
            .iter()
            .filter_map(|member| member.delegation().cloned())
            .collect()
    }

    fn evaluate(group: &Group) -> Option<AgentFanInResolution> {
        evaluate_fan_in(
            &group.cell,
            &group.delegations,
            &group.workflow_invocations,
            AgentTimestampMillis::new(9),
        )
    }

    #[test]
    fn an_open_group_never_resolves() {
        let mut group = make_group(AgentFanInPolicy::All, 1);
        group.cell.closed = false;
        assert_eq!(evaluate(&group), None);
    }

    #[test]
    fn all_waits_for_every_member_and_satisfies_only_on_all_success() {
        let mut group = make_group(AgentFanInPolicy::All, 2);
        let members = member_ids(&group);
        for (slot, member) in members.iter().enumerate() {
            let cell = group.delegations.get_mut(member).expect("cell");
            child_created(cell, slot);
        }
        with_result(
            group.delegations.get_mut(&members[0]).expect("cell"),
            AgentTaskStatus::Completed,
        );
        assert_eq!(evaluate(&group), None, "one member still unresolved");

        with_result(
            group.delegations.get_mut(&members[1]).expect("cell"),
            AgentTaskStatus::Completed,
        );
        let resolution = evaluate(&group).expect("all settled");
        assert!(resolution.satisfied);
        assert_eq!(resolution.code, resolution_code::ALL_SETTLED);
        assert_eq!(resolution.satisfied_by.len(), 2);
    }

    #[test]
    fn a_failed_member_leaves_all_unsatisfied_but_gathers_everyone() {
        let mut group = make_group(AgentFanInPolicy::All, 2);
        let members = member_ids(&group);
        for (slot, member) in members.iter().enumerate() {
            let cell = group.delegations.get_mut(member).expect("cell");
            child_created(cell, slot);
        }
        with_result(
            group.delegations.get_mut(&members[0]).expect("cell"),
            AgentTaskStatus::Failed,
        );
        assert_eq!(
            evaluate(&group),
            None,
            "a failed member does not end the gathering under All"
        );
        with_result(
            group.delegations.get_mut(&members[1]).expect("cell"),
            AgentTaskStatus::Completed,
        );
        let resolution = evaluate(&group).expect("all settled");
        assert!(!resolution.satisfied);
        assert_eq!(resolution.code, resolution_code::ALL_SETTLED);
        assert!(
            resolution.satisfied_by.is_empty(),
            "an unsatisfied resolution names no satisfying members"
        );
    }

    #[test]
    fn any_resolves_on_the_first_success_and_early_unsatisfiable() {
        let mut group = make_group(AgentFanInPolicy::Any, 2);
        let members = member_ids(&group);
        child_created(group.delegations.get_mut(&members[0]).expect("cell"), 0);
        with_result(
            group.delegations.get_mut(&members[0]).expect("cell"),
            AgentTaskStatus::Completed,
        );
        let resolution = evaluate(&group).expect("any satisfied");
        assert!(resolution.satisfied);
        assert_eq!(resolution.code, resolution_code::ANY_SATISFIED);

        // The sibling case: every member settles without a success.
        let mut group = make_group(AgentFanInPolicy::Any, 2);
        let members = member_ids(&group);
        for member in &members {
            group
                .delegations
                .get_mut(member)
                .expect("cell")
                .settle_failed("delegation-child-conflict", AgentTimestampMillis::new(2));
        }
        let resolution = evaluate(&group).expect("unsatisfiable");
        assert!(!resolution.satisfied);
        assert_eq!(resolution.code, resolution_code::UNSATISFIABLE);
    }

    #[test]
    fn quorum_resolves_at_n_and_early_exits_when_unreachable() {
        let mut group = make_group(AgentFanInPolicy::Quorum { n: 2 }, 3);
        let members = member_ids(&group);
        for (slot, member) in members.iter().enumerate() {
            child_created(group.delegations.get_mut(member).expect("cell"), slot);
        }
        with_result(
            group.delegations.get_mut(&members[0]).expect("cell"),
            AgentTaskStatus::Completed,
        );
        assert_eq!(evaluate(&group), None, "one success of two required");
        with_result(
            group.delegations.get_mut(&members[1]).expect("cell"),
            AgentTaskStatus::Completed,
        );
        let resolution = evaluate(&group).expect("quorum satisfied");
        assert!(resolution.satisfied);
        assert_eq!(resolution.code, resolution_code::QUORUM_SATISFIED);
        assert_eq!(resolution.satisfied_by.len(), 2);

        // Two failures leave one possible success against a quorum of two.
        let mut group = make_group(AgentFanInPolicy::Quorum { n: 2 }, 3);
        let members = member_ids(&group);
        for member in members.iter().take(2) {
            group
                .delegations
                .get_mut(member)
                .expect("cell")
                .settle_failed("delegation-child-conflict", AgentTimestampMillis::new(2));
        }
        let resolution = evaluate(&group).expect("early unsatisfiable");
        assert!(!resolution.satisfied);
        assert_eq!(resolution.code, resolution_code::UNSATISFIABLE);
    }

    #[test]
    fn timed_out_members_are_a_policy_branch_not_a_wait() {
        let mut group = make_group(AgentFanInPolicy::All, 2);
        let members = member_ids(&group);
        child_created(group.delegations.get_mut(&members[0]).expect("cell"), 0);
        with_result(
            group.delegations.get_mut(&members[0]).expect("cell"),
            AgentTaskStatus::Completed,
        );
        child_created(group.delegations.get_mut(&members[1]).expect("cell"), 1);
        assert_eq!(evaluate(&group), None, "the straggler still counts");

        group
            .cell
            .timed_out
            .insert(AgentFanInMemberId::from(members[1].clone()));
        let resolution = evaluate(&group).expect("timeout resolves");
        assert!(!resolution.satisfied);
        assert_eq!(resolution.code, resolution_code::TIMED_OUT);
    }

    #[test]
    fn a_cancelled_child_is_an_explicit_disposition() {
        let mut group = make_group(AgentFanInPolicy::Any, 1);
        let members = member_ids(&group);
        child_created(group.delegations.get_mut(&members[0]).expect("cell"), 0);
        with_result(
            group.delegations.get_mut(&members[0]).expect("cell"),
            AgentTaskStatus::Cancelled,
        );
        let resolution = evaluate(&group).expect("nothing can succeed");
        assert!(!resolution.satisfied);
        assert_eq!(resolution.code, resolution_code::UNSATISFIABLE);
    }

    #[test]
    fn evaluation_is_arrival_order_free() {
        // Two orders of recording the same outcomes evaluate identically:
        // the inputs are durable state, not events.
        let outcomes = [AgentTaskStatus::Completed, AgentTaskStatus::Failed];
        let mut resolutions = Vec::new();
        for order in [[0_usize, 1], [1, 0]] {
            let mut group = make_group(AgentFanInPolicy::Quorum { n: 1 }, 2);
            let members = member_ids(&group);
            for index in order {
                let member = &members[index];
                child_created(group.delegations.get_mut(member).expect("cell"), index);
                with_result(
                    group.delegations.get_mut(member).expect("cell"),
                    outcomes[index],
                );
            }
            resolutions.push(evaluate(&group).expect("resolves"));
        }
        assert_eq!(resolutions[0].satisfied, resolutions[1].satisfied);
        assert_eq!(resolutions[0].code, resolutions[1].code);
        assert_eq!(resolutions[0].satisfied_by, resolutions[1].satisfied_by);
    }

    #[test]
    fn the_quorum_bounds_are_validated() {
        assert_eq!(
            AgentFanInPolicy::Quorum { n: 0 }
                .validate()
                .expect_err("zero quorum")
                .code(),
            "fan-in-quorum-invalid"
        );
        assert_eq!(
            AgentFanInPolicy::Quorum { n: 17 }
                .validate()
                .expect_err("oversized quorum")
                .code(),
            "fan-in-quorum-invalid"
        );
        AgentFanInPolicy::Quorum { n: 16 }
            .validate()
            .expect("the bound itself is valid");
    }

    #[test]
    fn the_await_vocabulary_fails_closed_on_unknown_fields() {
        let error = AgentFanInToolCall::parse(&serde_json::json!({"policy": "any"}))
            .expect_err("the policy is not model-selectable");
        assert_eq!(error.code(), "delegation-invalid-arguments");
        assert_eq!(
            AgentFanInToolCall::parse(&Value::Null).expect("null parses"),
            AgentFanInToolCall::default()
        );
    }

    fn workflow_cell(slot: usize) -> (AgentWorkflowInvocationId, Box<AgentWorkflowInvocationCell>) {
        let invocation =
            crate::workflow_tool::workflow_invocation_id_for(&scope(), 1, slot).expect("id");
        let record = crate::workflow_tool::AgentWorkflowInvocationRecord {
            invocation: invocation.clone(),
            goal: None,
            parent_task: AgentTaskId::new("ticket-1").expect("task id"),
            parent_run: scope(),
            workflow_tool: crate::definition::AgentWorkflowToolId::new("refund-flow")
                .expect("tool id"),
            descriptor_version: crate::definition::AgentRevisionNumber::new(1),
            descriptor_digest: AgentContentDigest::sha256_of_bytes(b"descriptor"),
            workflow_type: "refund".to_string(),
            definition_version: rakka_agent_workflow::WorkflowDefinitionVersion::new("v1"),
            required_capabilities: std::collections::BTreeSet::new(),
            child_run: crate::workflow_tool::child_workflow_run_id(&invocation),
            deduplication_key: invocation.as_str().to_string(),
            turn: 1,
            slot,
            effect: AgentEffectId::new(format!("effect-wf-{slot}")),
            call_id: crate::model::AgentToolCallId::new(format!("call-wf-{slot}"))
                .expect("call id"),
            input: crate::task::AgentTaskContent::inline(serde_json::json!({"order": "o-1"}))
                .expect("bounded input"),
            deadline: None,
            definition_revision: crate::definition::AgentRevisionNumber::new(1),
            settings_revision: crate::definition::AgentRevisionNumber::new(1),
            telemetry: AgentTelemetryContext::default(),
            created_at: AgentTimestampMillis::new(1),
        };
        (
            invocation,
            Box::new(AgentWorkflowInvocationCell::pending(Box::new(record))),
        )
    }

    #[test]
    fn a_mixed_group_evaluates_workflow_members_by_the_same_dispositions() {
        let mut group = make_group(AgentFanInPolicy::All, 1);
        let members = member_ids(&group);
        let (invocation, mut cell) = workflow_cell(1);
        cell.settle_started(false, AgentTimestampMillis::new(2));
        group
            .cell
            .members
            .insert(AgentFanInMemberId::from(invocation.clone()));
        group.workflow_invocations.insert(invocation.clone(), cell);

        child_created(group.delegations.get_mut(&members[0]).expect("cell"), 0);
        with_result(
            group.delegations.get_mut(&members[0]).expect("cell"),
            AgentTaskStatus::Completed,
        );
        assert_eq!(
            evaluate(&group),
            None,
            "the started workflow member is still unresolved"
        );

        group
            .workflow_invocations
            .get_mut(&invocation)
            .expect("cell")
            .record_child_result(crate::workflow_tool::AgentWorkflowChildResult {
                status: AgentWorkflowTerminalStatus::Completed,
                terminal_reason: None,
                result_ref: None,
                result_digest: Some(AgentContentDigest::sha256_of_bytes(b"result")),
                descendants_created: 0,
                recorded_at: AgentTimestampMillis::new(3),
                usage: None,
                usage_charged: false,
            });
        let resolution = evaluate(&group).expect("all settled");
        assert!(resolution.satisfied);
        assert_eq!(resolution.satisfied_by.len(), 2);

        let table =
            fan_in_result_table(&group.cell, &group.delegations, &group.workflow_invocations);
        let rows = table["children"].as_array().expect("rows");
        assert_eq!(rows.len(), 2);
        assert!(
            rows.iter()
                .any(|row| row.get("workflow-invocation").is_some()
                    && row["workflow-tool"] == "refund-flow"
                    && row["disposition"] == "succeeded"),
            "the workflow member has its own row shape: {table}"
        );
        assert!(
            rows.iter().any(|row| row.get("delegation").is_some()),
            "the delegation row shape is unchanged: {table}"
        );
    }

    #[test]
    fn a_delegation_only_member_set_round_trips_byte_identically() {
        // The 4.4 wire shape: a set of raw delegation-id strings. The widened
        // member type must decode it and re-encode the identical bytes.
        let group = make_group(AgentFanInPolicy::All, 2);
        let encoded = serde_json::to_string(&group.cell.members).expect("encode");
        let raw: Vec<String> = group
            .cell
            .members
            .iter()
            .map(|member| member.as_str().to_string())
            .collect();
        assert_eq!(
            encoded,
            serde_json::to_string(&raw).expect("raw encode"),
            "members serialize as the raw id strings"
        );
        let decoded: BTreeSet<AgentFanInMemberId> = serde_json::from_str(&encoded).expect("decode");
        assert_eq!(decoded, group.cell.members);
        assert!(decoded
            .iter()
            .all(|member| matches!(member, AgentFanInMemberId::Delegation(_))));
    }

    #[test]
    fn a_workflow_member_decodes_by_its_prefix() {
        let (invocation, _) = workflow_cell(0);
        let encoded = serde_json::to_string(invocation.as_str()).expect("encode");
        let decoded: AgentFanInMemberId = serde_json::from_str(&encoded).expect("decode");
        assert_eq!(
            decoded,
            AgentFanInMemberId::WorkflowInvocation(invocation),
            "the workflow prefix selects the workflow member kind"
        );
    }

    /// Sixteen workflow members, each holding a result. A member that is not
    /// `started` is a result that arrived before its start receipt (first
    /// writer wins), so its row reads `unresolved` beside a status.
    fn workflow_group(
        policy: AgentFanInPolicy,
        started: bool,
        status: AgentWorkflowTerminalStatus,
        tool: &str,
        reason: &str,
        digest: &AgentContentDigest,
    ) -> Group {
        let mut group = Group {
            cell: AgentFanInCell::open(
                policy,
                AgentFanInMemberId::from(workflow_cell(0).0),
                1,
                AgentTimestampMillis::new(1),
            ),
            delegations: BTreeMap::new(),
            workflow_invocations: BTreeMap::new(),
        };
        for slot in 0..AGENT_RUN_MAX_FAN_IN_MEMBERS {
            let (invocation, mut cell) = workflow_cell(slot);
            cell.record.workflow_tool =
                AgentWorkflowToolId::new(tool).expect("the tool id is valid");
            if started {
                cell.settle_started(false, AgentTimestampMillis::new(2));
            }
            cell.record_child_result(AgentWorkflowChildResult {
                status,
                terminal_reason: Some(reason.to_string()),
                result_ref: None,
                result_digest: Some(digest.clone()),
                descendants_created: 0,
                recorded_at: AgentTimestampMillis::new(3),
                usage: None,
                usage_charged: false,
            });
            group
                .cell
                .members
                .insert(AgentFanInMemberId::from(invocation.clone()));
            group.workflow_invocations.insert(invocation, cell);
        }
        group.cell.closed = true;
        group.cell.await_call =
            Some(crate::model::AgentToolCallId::new("await-1").expect("call id"));
        group.cell.resolution = evaluate(&group);
        group
    }

    fn encoded_len(table: &Value) -> usize {
        serde_json::to_vec(table).expect("the table encodes").len()
    }

    fn table_of(group: &Group) -> Value {
        fan_in_result_table(&group.cell, &group.delegations, &group.workflow_invocations)
    }

    #[test]
    fn the_widest_table_fits_its_result() {
        let sha = AgentContentDigest::sha256_of_bytes(b"result");
        let mut widest = workflow_group(
            AgentFanInPolicy::Quorum { n: 16 },
            false,
            AgentWorkflowTerminalStatus::Cancelled,
            &"\"".repeat(256),
            &"\"".repeat(512),
            &sha,
        );
        widest.cell.resolution = Some(AgentFanInResolution {
            satisfied: false,
            satisfied_by: Vec::new(),
            code: resolution_code::QUORUM_SATISFIED.to_string(),
            resolved_at: AgentTimestampMillis::new(9),
        });
        let table = table_of(&widest);
        assert_eq!(
            encoded_len(&table),
            7_947,
            "every label and value at its longest"
        );
        AgentTaskContent::inline(table).expect("the widest table fits");
        for (tool, reason) in [
            ("\\".repeat(256), "\u{1}".repeat(512)),
            ("é".repeat(128), "€".repeat(170)),
        ] {
            let group = workflow_group(
                AgentFanInPolicy::All,
                true,
                AgentWorkflowTerminalStatus::Failed,
                &tool,
                &reason,
                &sha,
            );
            AgentTaskContent::inline(table_of(&group)).expect("the table fits");
        }
    }

    #[test]
    fn a_reported_digest_of_any_length_is_left_out_of_its_row() {
        let digest = AgentContentDigest {
            value: "f".repeat(64 * 1024),
            ..AgentContentDigest::sha256_of_bytes(b"result")
        };
        let group = workflow_group(
            AgentFanInPolicy::All,
            true,
            AgentWorkflowTerminalStatus::Completed,
            "refund-flow",
            "done",
            &digest,
        );
        let table = table_of(&group);
        for row in table["children"].as_array().expect("rows") {
            assert_eq!(row["result-digest"], Value::Null);
            assert_eq!(row["truncated"], true);
        }
        AgentTaskContent::inline(table).expect("the table fits");
    }

    #[test]
    fn a_cut_value_marks_its_row() {
        let sha = AgentContentDigest::sha256_of_bytes(b"result");
        for (tool, reason, want_tool, want_reason, cut) in [
            (
                "a".repeat(128),
                "r".repeat(64),
                "a".repeat(128),
                "r".repeat(64),
                false,
            ),
            (
                "a".repeat(129),
                "r".repeat(64),
                "a".repeat(128),
                "r".repeat(64),
                true,
            ),
            (
                "a".repeat(128),
                "r".repeat(65),
                "a".repeat(128),
                "r".repeat(64),
                true,
            ),
            (
                "é".repeat(100),
                "€".repeat(30),
                "é".repeat(64),
                "€".repeat(21),
                true,
            ),
        ] {
            let group = workflow_group(
                AgentFanInPolicy::All,
                true,
                AgentWorkflowTerminalStatus::Completed,
                &tool,
                &reason,
                &sha,
            );
            let table = table_of(&group);
            let row = &table["children"][0];
            assert_eq!(row["workflow-tool"], want_tool.as_str());
            assert_eq!(row["terminal-reason"], want_reason.as_str());
            if cut {
                assert_eq!(row["truncated"], true);
            } else {
                assert!(row.get("truncated").is_none());
            }
        }

        let mut group = make_group(AgentFanInPolicy::All, 2);
        let members = member_ids(&group);
        for (slot, member) in members.iter().enumerate() {
            let cell = group.delegations.get_mut(member).expect("cell");
            child_created(cell, slot);
            with_result(cell, AgentTaskStatus::Completed);
        }
        group
            .delegations
            .get_mut(&members[0])
            .expect("cell")
            .result
            .as_mut()
            .expect("result")
            .terminal_reason = Some("\"".repeat(40));
        group
            .delegations
            .get_mut(&members[1])
            .expect("cell")
            .result
            .as_mut()
            .expect("result")
            .result_digest = Some(AgentContentDigest {
            algorithm: AgentDigestAlgorithm::Sha256,
            value: "F".repeat(64),
        });
        let table = table_of(&group);
        let rows = table["children"].as_array().expect("rows");
        let first = rows
            .iter()
            .find(|row| row["delegation"] == members[0].as_str())
            .expect("first row");
        assert_eq!(first["terminal-reason"], "\"".repeat(32).as_str());
        assert_eq!(first["truncated"], true);
        let second = rows
            .iter()
            .find(|row| row["delegation"] == members[1].as_str())
            .expect("second row");
        assert_eq!(second["result-digest"], Value::Null);
        assert_eq!(second["truncated"], true);
    }

    #[test]
    fn an_ordinary_table_is_unchanged() {
        let mut group = make_group(AgentFanInPolicy::All, 1);
        let members = member_ids(&group);
        let cell = group.delegations.get_mut(&members[0]).expect("cell");
        child_created(cell, 0);
        with_result(cell, AgentTaskStatus::Completed);
        let (invocation, mut workflow) = workflow_cell(1);
        workflow.settle_started(false, AgentTimestampMillis::new(2));
        workflow.record_child_result(AgentWorkflowChildResult {
            status: AgentWorkflowTerminalStatus::Completed,
            terminal_reason: Some("done".to_string()),
            result_ref: None,
            result_digest: Some(AgentContentDigest::sha256_of_bytes(b"result")),
            descendants_created: 0,
            recorded_at: AgentTimestampMillis::new(3),
            usage: None,
            usage_charged: false,
        });
        group
            .cell
            .members
            .insert(AgentFanInMemberId::from(invocation.clone()));
        group
            .workflow_invocations
            .insert(invocation.clone(), workflow);
        group.cell.resolution = evaluate(&group);
        let digest = AgentContentDigest::sha256_of_bytes(b"result").value;
        assert_eq!(
            table_of(&group),
            serde_json::json!({
                "policy": "all",
                "resolution": {"satisfied": true, "code": "all-settled"},
                "children": [
                    {
                        "delegation": members[0].as_str(),
                        "disposition": "succeeded",
                        "status": "completed",
                        "terminal-reason": null,
                        "result-digest": digest,
                    },
                    {
                        "workflow-invocation": invocation.as_str(),
                        "workflow-tool": "refund-flow",
                        "disposition": "succeeded",
                        "status": "completed",
                        "terminal-reason": "done",
                        "result-digest": digest,
                    },
                ],
            })
        );
    }

    #[test]
    fn the_outcome_table_fits_for_every_policy_and_code() {
        let codes = [
            resolution_code::ALL_SETTLED,
            resolution_code::ANY_SATISFIED,
            resolution_code::QUORUM_SATISFIED,
            resolution_code::UNSATISFIABLE,
            resolution_code::TIMED_OUT,
        ];
        for policy in [
            AgentFanInPolicy::All,
            AgentFanInPolicy::Any,
            AgentFanInPolicy::Quorum { n: 16 },
        ] {
            let mut group = make_group(policy, 1);
            for code in codes.iter().map(|code| Some(*code)).chain([None]) {
                group.cell.resolution = code.map(|code| AgentFanInResolution {
                    satisfied: true,
                    satisfied_by: Vec::new(),
                    code: code.to_string(),
                    resolved_at: AgentTimestampMillis::new(9),
                });
                let table = fan_in_outcome_table(&group.cell);
                AgentTaskContent::inline(table.clone()).expect("the outcome table fits");
                assert_eq!(table["truncated"], true);
                assert!(table.get("children").is_none());
                assert!(encoded_len(&table) < 128, "{table}");
            }
        }
    }

    #[test]
    fn a_table_too_large_falls_back_to_its_outcome() {
        let mut group = make_group(AgentFanInPolicy::All, 1);
        let members = member_ids(&group);
        let cell = group.delegations.get_mut(&members[0]).expect("cell");
        child_created(cell, 0);
        with_result(cell, AgentTaskStatus::Completed);
        group.cell.resolution = evaluate(&group);
        let full = table_of(&group);
        let kept = fan_in_result_content(&group.cell, full.clone());
        assert_eq!(kept.inline_value(), Some(&full));
        let fallback = fan_in_result_content(
            &group.cell,
            serde_json::json!({"children": "x".repeat(9_000)}),
        );
        let fallback = fallback.inline_value().expect("inline");
        assert_eq!(fallback["policy"], full["policy"]);
        assert_eq!(fallback["resolution"], full["resolution"]);
        assert_ne!(fallback["resolution"], Value::Null);
        assert_eq!(fallback["truncated"], true);
        assert!(fallback.get("children").is_none());
    }
}
