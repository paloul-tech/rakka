//! The hierarchical escrow budget ledger.
//!
//! Owns the escrow model: a parent debits an allocation inside the transition
//! that creates a child and carries it on the creation command, so a child can
//! never oversubscribe its parent. Dispatch-time reservation touches only the
//! run's own ledger and is a single-entity transition. Settlement and return
//! travel back up as deduplicated exchanges, and exhaustion parks the scope
//! with a structured top-up request rather than failing it silently.
//!
//! Both `Started` and `Indeterminate` attempts consume budget: work whose
//! outcome is unknown has still been paid for.
//!
//! Specification: section 9.7, with the continuous budget windows of 8.2. The
//! goal-scope windows are filled by slice 3.3.
//!
//! # The hierarchy, and what is escrowed
//!
//! ```text
//! task escrow ceiling         the task definition's ceilings, or for an epoch
//!   │                         its wake policy's epoch budget
//!   └─ task allocation        AgentEscrowLedger on the task entity; a goal's
//!        │                    root holds the goal's allocation, narrowed to it
//!        └─ run allocation    debited in the assignment transition,
//!           │                 carried on the assignment command, and
//!           │                 narrowed to the assigned agent's envelope
//!           │                 (the second ceiling, issue #257), which also
//!           │                 caps the run's top-ups (AgentChildEscrow::cap)
//!           └─ turn/effect reservation   AgentRunBudget, single-entity
//! ```
//!
//! The hierarchy begins at two ceilings, not one
//! ([specification 9.7](../../../docs/plans/rakka-agent/spec.md)): the task's
//! escrow ceiling bounds the task's escrow, and the envelope of the agent a run
//! is assigned to bounds that run's grant and its top-ups. A run's grant never
//! exceeds either. An agent's envelope must state its ceilings before it is
//! admitted to unattended work ([`crate::admission`]).
//!
//! The dimensions split in two, and the split is the whole design:
//!
//! - **Conserved** dimensions ([`AgentBudgetDimension::CONSERVED`]) are
//!   quantities that are spent: iterations, model calls, tool calls, effects,
//!   effect attempts, tokens, cost, and delegated descendants. Only these can
//!   be escrowed, because only these can be debited from a parent, held by a
//!   child, and returned unused. They live in [`AgentBudgetAllocation`].
//! - **Non-conserved** limits — a wall-clock deadline, an active-time limit
//!   and a concurrent-effect ceiling — are not quantities at all. Two
//!   children running under one deadline, or one active-time limit, do not
//!   each consume half of it: each counts its own time against it. A
//!   concurrency ceiling is a level rather than a total. Escrowing them would
//!   be a category error, so they are inherited and narrowed rather than
//!   debited, and live in [`AgentBudgetLimits`].
//!
//! [`AgentBudgetDimension::Descendants`] is conserved but not *work*: a run
//! spends it only by delegating, never by taking a turn, so it is absent from
//! [`AgentBudgetDimension::WORK`] and an empty descendants grant refuses
//! nothing but delegation. Its exhaustion is refused at the delegation door as
//! a failed tool result the model corrects course from — it never parks the
//! run (a coordinator that cannot delegate further can still finish with the
//! children it has) and never terminates it. What makes the dimension a ledger
//! dimension rather than a door-local count is cross-generation conservation:
//! delegated children are durable tasks, and their records outlive the run
//! that created them, so a failed generation's spent descendants must settle
//! up to the task exactly like any other conserved spend, leaving its
//! replacement generation escrowed only the remainder. That is about the
//! count alone. Whether the children go on working is decided by how the run
//! ended: one out of budget cancels them (issue #337), and one whose result
//! was accepted does not.
//!
//! [`AgentBudgetGrant`] is the pair: exactly what a creation command carries.
//!
//! # Why settlement and return are two commands, and ordered
//!
//! [Specification 9.7](../../../docs/plans/rakka-agent/spec.md) names a
//! settlement command and a return command, and the order between them is a
//! correctness property rather than a style choice. A parent's headroom is
//!
//! ```text
//! available = allocation - own consumption - Σ outstanding child allocations
//! ```
//!
//! Settlement adds the child's consumption to the parent's own; return drops
//! the child's allocation from the outstanding sum. Applying settlement first
//! transiently *under*-reports headroom — the consumed amount is counted both
//! inside the child's still-outstanding escrow and in the parent's
//! consumption — which is conservative and therefore safe. Applying return
//! first would release the child's whole allocation, including the part it
//! actually spent, and a settlement lost after that point would leave the
//! parent believing it has headroom that was already burned. So
//! [`AgentEscrowLedger::return_child`] refuses a return for a child that has
//! not settled, and the initiating child must send its return only once its
//! settlement is acknowledged. Each command is separately deduplicated on the
//! escrow record rather than on the exchange journal's bounded ring, so
//! replaying either credits the parent exactly once even after the ring has
//! aged out ([specification 18](../../../docs/plans/rakka-agent/spec.md)
//! scenario 61).
//!
//! # The run emits from its own terminal transition, never from a delivery
//!
//! A terminal run commits the settlement it owes into its own exchange journal
//! in the same compare-and-set that made it terminal
//! ([`crate::run`]'s `owed_ledger_exchange`), and the courier drains it — a
//! command's settle pass, a recovery sweep, a sweep — exactly as a durable
//! outbox drains. It is *not* driven from inside an `accept` of an incoming
//! exchange: the task that escrowed the run may be mid-delivery of that run's
//! own assignment, and driving a settlement back into it there would re-enter a
//! transition whose reply has not settled, recursing without bound. The run's
//! [`AgentRunSettlementStatus`](crate::AgentRunSettlementStatus) sequences the
//! settlement and the return across passivation, so the two ordered commands
//! survive a loss between them.
//!
//! # Exhaustion parks and asks; it does not fail on the spot
//!
//! A run that exhausts a ceiling does not fail immediately: it parks with the
//! structured exhaustion recorded in its loop state
//! ([`AgentPendingTopUp`](crate::AgentPendingTopUp)) and asks its parent for
//! more through a deduplicated `BudgetAllocation` exchange, committed to the
//! run's journal by the transition that hit the ceiling and drained by the same
//! courier that drains a settlement. The parent's grant is an ordinary
//! parent-local allocation decision under its own ceilings, deduplicated on the
//! child's escrow record by the request sequence. A grant that adds room in the
//! exhausted dimension resumes the run where it parked — the failing charge was
//! all-or-nothing ([`AgentRunBudget::reserve_model_turn`],
//! [`AgentRunBudget::reserve_tool_turn`]), so re-attempting it double-counts
//! nothing. A grant of nothing is the parent's honest answer when it has
//! nothing left, and the run stops with the *original* exhaustion rather than
//! parking forever. Because each grant strictly reduces the parent's headroom,
//! the asking always terminates.
//!
//! The limit on calls at once takes no part in either reservation. It is a
//! level, and the run keeps it when a call is sent: a turn's calls are all
//! committed, and those with no free slot wait, unsent, until earlier calls
//! come back ([`crate::AgentLoopState::calls_at_once`]). A turn is never
//! refused for the level it finds. A limit of zero is the one exception: no
//! slot would ever free, so both reservations refuse it, and the run ends.
//!
//! # Over-consumption is recorded, not rejected
//!
//! Tokens and cost are only knowable from the turn a provider actually billed,
//! so a final turn can bill past the allocation that admitted it. That
//! overspend is a fact, and the ledger records it: a child may settle more than
//! it held, [`AgentEscrowLedger::available`] saturates at zero, and the parent
//! simply has nothing left to grant. The enforcement lives where it can work —
//! the *next* charge refuses ([`AgentRunBudget::charge_model_call`]) — because
//! a ledger that rejected the settlement would be denying a bill that has
//! already been paid.

use std::collections::BTreeMap;
use std::error::Error;
use std::fmt::{self, Display, Formatter};

use rakka_agent_workflow::{AgentTimestampMillis, StateSchemaVersion};
use serde::{Deserialize, Serialize};

use crate::definition::AgentBudgetCeilings;
use crate::identity::{validated_id, AgentIdentityError, AgentRunId};
use crate::model::AgentModelUsage;
use crate::schema::{
    AgentRecordKind, AgentSchemaError, VersionedAgentRecord,
    AGENT_ESCROW_LEDGER_ACTIVE_LIMIT_SCHEMA_VERSION, CURRENT_AGENT_ESCROW_LEDGER_SCHEMA_VERSION,
    INITIAL_AGENT_ESCROW_LEDGER_SCHEMA_VERSION,
};

/// How many children one escrow ledger may hold outstanding at once.
///
/// An outstanding child is durable state, so the set has to be bounded like
/// every other component of an entity record. Opening one past the bound fails
/// the creating transition closed rather than dropping an escrow the parent
/// would then never reclaim. Entries are dropped as children return, so the
/// bound limits *live* children, not children over a scope's lifetime.
pub const AGENT_ESCROW_CHILD_CAPACITY: usize = 64;

/// Result type for escrow ledger operations.
pub type AgentEscrowResult<T> = Result<T, AgentEscrowError>;

/// Stable refusal code of [`AgentEscrowError::UnknownChild`]: no escrow exists
/// for the named child.
///
/// It is the one refusal that proves the ledger already answered. A child the
/// parent no longer holds is a child whose escrow was settled and returned, so
/// a settlement or return refused with this code is a completed step the
/// initiator may advance on. Every *other* refusal of a ledger exchange — an
/// `unsupported-exchange` from an owner that predates the ledger, a payload it
/// could not decode — is not the ledger answering, and the initiator must
/// leave the exchange outstanding rather than read it as done
/// ([`crate::run`]'s `check_settle`).
pub const AGENT_ESCROW_REFUSAL_CHILD_UNKNOWN: &str = "escrow-child-unknown";

/// One dimension of the budget ledger
/// ([specification 9.7](../../../docs/plans/rakka-agent/spec.md)).
///
/// The label is a bounded, low-cardinality value, so it is safe as a metric
/// label and as a stable reason code — which is exactly what a structured
/// exhaustion reason has to be.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
#[non_exhaustive]
pub enum AgentBudgetDimension {
    /// Autonomous loop iterations.
    LoopIterations,
    /// Model calls.
    ModelCalls,
    /// Tool calls.
    ToolCalls,
    /// Durable external effects committed.
    Effects,
    /// External dispatch attempts. An attempt that reached durable `Started`
    /// counts even if its outcome became `Indeterminate`
    /// ([specification 9.7](../../../docs/plans/rakka-agent/spec.md)).
    EffectAttempts,
    /// Model tokens.
    Tokens,
    /// Provider cost, in micro-units of currency.
    Cost,
    /// Time elapsed since the run accepted its assignment, against the run's
    /// deadline.
    WallClock,
    /// Active time against the run's active limit: the run's time less the
    /// time it rests on a wait for a person. A limit, not a quantity, so it is
    /// neither conserved nor work.
    ActiveTime,
    /// Calls a run has out at once. A run ends on it only under a limit of
    /// zero: under any other limit a call waits for a slot.
    ConcurrentEffects,
    /// Delegated descendant tasks across the whole subtree below a scope
    /// ([specification 8.4 and 9.7](../../../docs/plans/rakka-agent/spec.md)).
    ///
    /// Each committed delegation spends one for the child itself plus the
    /// sub-quota escrowed to the child's own subtree. See the module
    /// documentation: conserved but not work, and its exhaustion refuses the
    /// delegation rather than parking the run.
    Descendants,
}

impl AgentBudgetDimension {
    /// The dimensions that are conserved quantities, and therefore escrowable.
    ///
    /// See the module documentation: a dimension is in this set exactly when
    /// debiting it from a parent, holding it in a child, and returning the
    /// unused remainder is meaningful arithmetic.
    pub const CONSERVED: [Self; 8] = [
        Self::LoopIterations,
        Self::ModelCalls,
        Self::ToolCalls,
        Self::Effects,
        Self::EffectAttempts,
        Self::Tokens,
        Self::Cost,
        Self::Descendants,
    ];

    /// The conserved dimensions a run cannot take a single turn without.
    ///
    /// [`Self::Descendants`] is deliberately absent: a run spends it only by
    /// delegating, so holding none of it refuses delegation, not work. This is
    /// the set an assignment-viability check
    /// ([`AgentBudgetAllocation::first_empty_for`]) must consult — refusing an
    /// assignment because a goal disabled delegation would turn a narrowing
    /// into an outage.
    pub const WORK: [Self; 7] = [
        Self::LoopIterations,
        Self::ModelCalls,
        Self::ToolCalls,
        Self::Effects,
        Self::EffectAttempts,
        Self::Tokens,
        Self::Cost,
    ];

    /// Whether this dimension is a conserved, escrowable quantity.
    #[must_use]
    pub const fn is_conserved(self) -> bool {
        !matches!(
            self,
            Self::WallClock | Self::ActiveTime | Self::ConcurrentEffects
        )
    }

    /// Stable kebab-case label.
    #[must_use]
    pub const fn as_label(self) -> &'static str {
        match self {
            Self::LoopIterations => "loop-iterations",
            Self::ModelCalls => "model-calls",
            Self::ToolCalls => "tool-calls",
            Self::Effects => "effects",
            Self::EffectAttempts => "effect-attempts",
            Self::Tokens => "tokens",
            Self::Cost => "cost",
            Self::WallClock => "wall-clock",
            Self::ActiveTime => "active-time",
            Self::ConcurrentEffects => "concurrent-effects",
            Self::Descendants => "descendants",
        }
    }
}

impl Display for AgentBudgetDimension {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_label())
    }
}

/// A hard ceiling reached, with everything the policy acting on it needs
/// ([specification 9.7](../../../docs/plans/rakka-agent/spec.md)).
///
/// It carries the dimension, the limit, and the consumed value — never a bare
/// message — so a run can park with a reason an operator or a top-up request can
/// act on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentBudgetExhaustion {
    /// The dimension that ran out.
    pub dimension: AgentBudgetDimension,
    /// The limit that was in force.
    pub limit: u64,
    /// What had been consumed when the charge was refused.
    pub consumed: u64,
}

impl AgentBudgetExhaustion {
    /// Creates an exhaustion record.
    #[must_use]
    pub const fn new(dimension: AgentBudgetDimension, limit: u64, consumed: u64) -> Self {
        Self {
            dimension,
            limit,
            consumed,
        }
    }

    /// Stable machine-readable reason code.
    #[must_use]
    pub const fn code(&self) -> &'static str {
        self.dimension.as_label()
    }
}

impl Display for AgentBudgetExhaustion {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "the {} budget is exhausted: {} consumed of {}",
            self.dimension, self.consumed, self.limit
        )
    }
}

/// A conserved grant: what a parent debited and a child holds
/// ([specification 9.7](../../../docs/plans/rakka-agent/spec.md)).
///
/// `None` means unbounded. An unbounded parent may grant an unbounded child;
/// a bounded parent may not, which is what
/// [`AgentBudgetAllocation::narrowed_to`] enforces.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentBudgetAllocation {
    /// Autonomous loop iterations granted.
    pub loop_iterations: Option<u64>,
    /// Model calls granted.
    pub model_calls: Option<u64>,
    /// Tool calls granted.
    pub tool_calls: Option<u64>,
    /// Durable effects granted.
    pub effects: Option<u64>,
    /// External dispatch attempts granted.
    pub effect_attempts: Option<u64>,
    /// Model tokens granted.
    pub tokens: Option<u64>,
    /// Provider cost granted, in micro-units of currency.
    pub cost_micros: Option<u64>,
    /// Delegated descendant tasks granted across the whole subtree.
    ///
    /// Defaulted on decode so a record persisted before the dimension existed
    /// reads as unbounded — the pre-slice semantics, under which nothing read
    /// the field to refuse.
    #[serde(default)]
    pub descendants: Option<u64>,
}

impl AgentBudgetAllocation {
    /// A grant of everything.
    #[must_use]
    pub const fn unbounded() -> Self {
        Self {
            loop_iterations: None,
            model_calls: None,
            tool_calls: None,
            effects: None,
            effect_attempts: None,
            tokens: None,
            cost_micros: None,
            descendants: None,
        }
    }

    /// A grant of nothing.
    #[must_use]
    pub const fn nothing() -> Self {
        Self {
            loop_iterations: Some(0),
            model_calls: Some(0),
            tool_calls: Some(0),
            effects: Some(0),
            effect_attempts: Some(0),
            tokens: Some(0),
            cost_micros: Some(0),
            descendants: Some(0),
        }
    }

    /// The conserved half of a definition's ceilings.
    ///
    /// A ceiling and an allocation are different things — a ceiling bounds, an
    /// allocation is held — but a scope with no parent to debit is allocated
    /// exactly its ceiling, which is what makes the definition ceiling the top
    /// of the hierarchy.
    #[must_use]
    pub fn from_ceilings(ceilings: &AgentBudgetCeilings) -> Self {
        Self {
            loop_iterations: ceilings.max_loop_iterations.map(u64::from),
            model_calls: ceilings.max_model_calls.map(u64::from),
            tool_calls: ceilings.max_tool_calls.map(u64::from),
            effects: ceilings.max_effects.map(u64::from),
            effect_attempts: ceilings.max_effect_attempts.map(u64::from),
            tokens: ceilings.max_tokens,
            cost_micros: ceilings.max_cost_micros,
            descendants: None,
        }
    }

    /// What this grant holds in one dimension, or `None` when it is unbounded.
    ///
    /// A dimension that is not conserved is never part of an allocation, and
    /// reads as unbounded here; [`AgentBudgetLimits`] is where it lives.
    #[must_use]
    pub const fn get(&self, dimension: AgentBudgetDimension) -> Option<u64> {
        match dimension {
            AgentBudgetDimension::LoopIterations => self.loop_iterations,
            AgentBudgetDimension::ModelCalls => self.model_calls,
            AgentBudgetDimension::ToolCalls => self.tool_calls,
            AgentBudgetDimension::Effects => self.effects,
            AgentBudgetDimension::EffectAttempts => self.effect_attempts,
            AgentBudgetDimension::Tokens => self.tokens,
            AgentBudgetDimension::Cost => self.cost_micros,
            AgentBudgetDimension::Descendants => self.descendants,
            AgentBudgetDimension::WallClock
            | AgentBudgetDimension::ActiveTime
            | AgentBudgetDimension::ConcurrentEffects => None,
        }
    }

    /// Sets what this grant holds in one conserved dimension.
    ///
    /// A dimension that is not conserved is ignored: it cannot be granted.
    pub const fn set(&mut self, dimension: AgentBudgetDimension, amount: Option<u64>) {
        match dimension {
            AgentBudgetDimension::LoopIterations => self.loop_iterations = amount,
            AgentBudgetDimension::ModelCalls => self.model_calls = amount,
            AgentBudgetDimension::ToolCalls => self.tool_calls = amount,
            AgentBudgetDimension::Effects => self.effects = amount,
            AgentBudgetDimension::EffectAttempts => self.effect_attempts = amount,
            AgentBudgetDimension::Tokens => self.tokens = amount,
            AgentBudgetDimension::Cost => self.cost_micros = amount,
            AgentBudgetDimension::Descendants => self.descendants = amount,
            AgentBudgetDimension::WallClock
            | AgentBudgetDimension::ActiveTime
            | AgentBudgetDimension::ConcurrentEffects => {}
        }
    }

    /// This grant narrowed to `ceiling`: the smaller of the two per dimension.
    ///
    /// Unbounded is the identity, so an unbounded ceiling narrows nothing and a
    /// bounded ceiling always binds — a child can never widen its parent.
    #[must_use]
    pub fn narrowed_to(&self, ceiling: &Self) -> Self {
        let mut narrowed = *self;
        for dimension in AgentBudgetDimension::CONSERVED {
            let amount = match (self.get(dimension), ceiling.get(dimension)) {
                (None, bound) => bound,
                (held, None) => held,
                (Some(held), Some(bound)) => Some(held.min(bound)),
            };
            narrowed.set(dimension, amount);
        }
        narrowed
    }

    /// What this grant, taken as a cap, leaves room for beyond `held`: per
    /// conserved dimension, the cap less what is held, saturating at zero, and
    /// unbounded where the cap is.
    #[must_use]
    fn remaining_after(&self, held: &Self) -> Self {
        let mut room = Self::unbounded();
        for dimension in AgentBudgetDimension::CONSERVED {
            room.set(
                dimension,
                self.get(dimension)
                    .map(|cap| cap.saturating_sub(held.get(dimension).unwrap_or(0))),
            );
        }
        room
    }

    /// Whether this grant bounds nothing at all.
    #[must_use]
    pub fn is_unbounded(&self) -> bool {
        AgentBudgetDimension::CONSERVED
            .iter()
            .all(|dimension| self.get(*dimension).is_none())
    }

    /// The first *work* dimension in which this grant holds nothing while
    /// `request` asked for something.
    ///
    /// This is what separates a partial grant, which a child can work with,
    /// from an empty one, which leaves it unable to take a single turn. It
    /// consults [`AgentBudgetDimension::WORK`], not the full conserved set: an
    /// empty descendants grant only disables delegation, and a run that cannot
    /// delegate can still take every turn it was created to take.
    #[must_use]
    pub fn first_empty_for(&self, request: &Self) -> Option<AgentBudgetDimension> {
        AgentBudgetDimension::WORK.into_iter().find(|dimension| {
            let wanted = request.get(*dimension).unwrap_or(u64::MAX);
            wanted > 0 && self.get(*dimension) == Some(0)
        })
    }

    /// This grant with `other` added, dimension by dimension.
    ///
    /// Unbounded absorbs: topping up an unbounded dimension leaves it
    /// unbounded.
    #[must_use]
    pub fn saturating_add(&self, other: &Self) -> Self {
        let mut sum = *self;
        for dimension in AgentBudgetDimension::CONSERVED {
            let amount = match (self.get(dimension), other.get(dimension)) {
                (Some(held), Some(added)) => Some(held.saturating_add(added)),
                _ => None,
            };
            sum.set(dimension, amount);
        }
        sum
    }
}

/// The limits a scope inherits rather than holds
/// ([specification 9.7](../../../docs/plans/rakka-agent/spec.md)).
///
/// See the module documentation: these are not conserved quantities, so they
/// are narrowed down the hierarchy rather than debited from it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentBudgetLimits {
    /// Maximum wall-clock duration, in milliseconds: elapsed since the run
    /// accepted its assignment.
    pub max_wall_clock_millis: Option<u64>,
    /// Maximum active time, in milliseconds: the run's time less the time it
    /// rests on a wait for a person (`WaitingForApproval`,
    /// `WaitingForAuthorization`, `WaitingForReconciliation`) or on a fan-in
    /// wait for the agents and workflows it handed work to (issue #336).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_active_millis: Option<u64>,
    /// The limit on calls at once: how many calls the run may have out.
    ///
    /// The send step keeps it ([`crate::AgentLoopState::calls_at_once`]). A
    /// call a turn commits with no free slot waits, unsent, until an earlier
    /// call comes back, and the run goes on. Only a limit of zero ends the
    /// run, at its first model call, since no slot would ever free.
    pub max_concurrent_effects: Option<u32>,
}

impl AgentBudgetLimits {
    /// Limits that bound nothing.
    #[must_use]
    pub const fn unbounded() -> Self {
        Self {
            max_wall_clock_millis: None,
            max_active_millis: None,
            max_concurrent_effects: None,
        }
    }

    /// The non-conserved half of a definition's ceilings.
    #[must_use]
    pub const fn from_ceilings(ceilings: &AgentBudgetCeilings) -> Self {
        Self {
            max_wall_clock_millis: ceilings.max_wall_clock_millis,
            max_active_millis: ceilings.max_active_millis,
            max_concurrent_effects: ceilings.max_concurrent_effects,
        }
    }

    /// These limits narrowed to `ceiling`: the smaller of the two per field.
    ///
    /// Unbounded is the identity, exactly as
    /// [`AgentBudgetAllocation::narrowed_to`] treats the conserved dimensions.
    #[must_use]
    pub fn narrowed_to(&self, ceiling: &Self) -> Self {
        fn tighter<T: Ord + Copy>(held: Option<T>, bound: Option<T>) -> Option<T> {
            match (held, bound) {
                (None, bound) => bound,
                (held, None) => held,
                (Some(held), Some(bound)) => Some(held.min(bound)),
            }
        }
        Self {
            max_wall_clock_millis: tighter(
                self.max_wall_clock_millis,
                ceiling.max_wall_clock_millis,
            ),
            max_active_millis: tighter(self.max_active_millis, ceiling.max_active_millis),
            max_concurrent_effects: tighter(
                self.max_concurrent_effects,
                ceiling.max_concurrent_effects,
            ),
        }
    }
}

/// What a creation command carries: a conserved grant plus the limits the child
/// inherits ([specification 9.7](../../../docs/plans/rakka-agent/spec.md)).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentBudgetGrant {
    /// The escrowed allocation the parent debited.
    pub allocation: AgentBudgetAllocation,
    /// The non-conserved limits the child runs under.
    pub limits: AgentBudgetLimits,
}

impl AgentBudgetGrant {
    /// Creates a grant.
    #[must_use]
    pub const fn new(allocation: AgentBudgetAllocation, limits: AgentBudgetLimits) -> Self {
        Self { allocation, limits }
    }

    /// A grant of everything, bounded by nothing.
    #[must_use]
    pub const fn unbounded() -> Self {
        Self::new(
            AgentBudgetAllocation::unbounded(),
            AgentBudgetLimits::unbounded(),
        )
    }

    /// The grant a scope with no parent to debit holds: exactly its ceilings.
    #[must_use]
    pub fn from_ceilings(ceilings: &AgentBudgetCeilings) -> Self {
        Self::new(
            AgentBudgetAllocation::from_ceilings(ceilings),
            AgentBudgetLimits::from_ceilings(ceilings),
        )
    }

    /// This grant narrowed to `ceiling`, allocation and limits alike: a child
    /// grant can never widen what its parent or definition permits.
    #[must_use]
    pub fn narrowed_to(&self, ceiling: &Self) -> Self {
        Self::new(
            self.allocation.narrowed_to(&ceiling.allocation),
            self.limits.narrowed_to(&ceiling.limits),
        )
    }
}

/// What a scope actually spent, per conserved dimension
/// ([specification 9.7](../../../docs/plans/rakka-agent/spec.md)).
///
/// This is what a settlement command carries upward: consumption is a fact, so
/// unlike an allocation it is never unbounded.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentBudgetConsumption {
    /// Autonomous loop iterations consumed.
    pub loop_iterations: u64,
    /// Model calls consumed.
    pub model_calls: u64,
    /// Tool calls consumed.
    pub tool_calls: u64,
    /// Durable effects committed.
    pub effects: u64,
    /// External dispatch attempts made.
    pub effect_attempts: u64,
    /// Model tokens consumed.
    pub tokens: u64,
    /// Provider cost consumed, in micro-units of currency.
    pub cost_micros: u64,
    /// Delegated descendant tasks spent: one per committed delegation plus the
    /// sub-quota escrowed to that child's subtree.
    ///
    /// Defaulted on decode: a record persisted before the dimension existed
    /// had spent none.
    #[serde(default)]
    pub descendants: u64,
}

impl AgentBudgetConsumption {
    /// Consumption of nothing.
    #[must_use]
    pub const fn zero() -> Self {
        Self {
            loop_iterations: 0,
            model_calls: 0,
            tool_calls: 0,
            effects: 0,
            effect_attempts: 0,
            tokens: 0,
            cost_micros: 0,
            descendants: 0,
        }
    }

    /// What was consumed in one dimension.
    ///
    /// A dimension that is not conserved is not consumption and reads as zero.
    #[must_use]
    pub const fn get(&self, dimension: AgentBudgetDimension) -> u64 {
        match dimension {
            AgentBudgetDimension::LoopIterations => self.loop_iterations,
            AgentBudgetDimension::ModelCalls => self.model_calls,
            AgentBudgetDimension::ToolCalls => self.tool_calls,
            AgentBudgetDimension::Effects => self.effects,
            AgentBudgetDimension::EffectAttempts => self.effect_attempts,
            AgentBudgetDimension::Tokens => self.tokens,
            AgentBudgetDimension::Cost => self.cost_micros,
            AgentBudgetDimension::Descendants => self.descendants,
            AgentBudgetDimension::WallClock
            | AgentBudgetDimension::ActiveTime
            | AgentBudgetDimension::ConcurrentEffects => 0,
        }
    }

    /// Adds `amount` to one conserved dimension.
    pub const fn add(&mut self, dimension: AgentBudgetDimension, amount: u64) {
        match dimension {
            AgentBudgetDimension::LoopIterations => {
                self.loop_iterations = self.loop_iterations.saturating_add(amount);
            }
            AgentBudgetDimension::ModelCalls => {
                self.model_calls = self.model_calls.saturating_add(amount);
            }
            AgentBudgetDimension::ToolCalls => {
                self.tool_calls = self.tool_calls.saturating_add(amount);
            }
            AgentBudgetDimension::Effects => self.effects = self.effects.saturating_add(amount),
            AgentBudgetDimension::EffectAttempts => {
                self.effect_attempts = self.effect_attempts.saturating_add(amount);
            }
            AgentBudgetDimension::Tokens => self.tokens = self.tokens.saturating_add(amount),
            AgentBudgetDimension::Cost => {
                self.cost_micros = self.cost_micros.saturating_add(amount)
            }
            AgentBudgetDimension::Descendants => {
                self.descendants = self.descendants.saturating_add(amount);
            }
            AgentBudgetDimension::WallClock
            | AgentBudgetDimension::ActiveTime
            | AgentBudgetDimension::ConcurrentEffects => {}
        }
    }

    /// This consumption plus `other`, dimension by dimension.
    #[must_use]
    pub fn saturating_add(&self, other: &Self) -> Self {
        let mut sum = *self;
        for dimension in AgentBudgetDimension::CONSERVED {
            sum.add(dimension, other.get(dimension));
        }
        sum
    }

    /// Whether nothing at all was consumed.
    #[must_use]
    pub fn is_zero(&self) -> bool {
        *self == Self::zero()
    }
}

validated_id! {
    /// A child scope one escrow ledger holds an outstanding allocation for.
    ///
    /// The key is the child's own durable identity, so the ledger's
    /// idempotence is the child's identity rather than a separate token: an
    /// allocation replayed for a child that already holds one returns the
    /// original grant instead of debiting the parent a second time
    /// ([specification 9.7](../../../docs/plans/rakka-agent/spec.md)).
    pub AgentEscrowChildId, "escrow child id"
}

impl AgentEscrowChildId {
    /// The escrow key of the run serving one assignment generation.
    ///
    /// A run id already carries its generation
    /// ([`crate::task::run_id_for_assignment`]), so two generations of one task
    /// are two children and can never share an escrow.
    pub fn for_run(run: &AgentRunId) -> Result<Self, AgentIdentityError> {
        Self::new(run.as_str())
    }
}

/// Whose figure a run's escrow cap is in one dimension (issue #305).
///
/// A run is capped by the smaller of its agent's figure and the figure the
/// deployment's work gate started it under ([`crate::AgentWorkAdmission`]).
/// This names which of the two that was, so a person reading a run stopped at
/// its cap knows what to widen: the agent's figure lifts the cap only under
/// [`Self::Agent`], or under [`Self::Both`] with the deployment's widened too.
///
/// It is stored without a record version stamp (on an escrow child and on the
/// task), so a variant added later is content an earlier build cannot decode:
/// it would need a version stamp on the record that carries it.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum AgentRunCapBinder {
    /// The agent's figure: the deployment set none in the dimension, or a
    /// larger one.
    Agent,
    /// The deployment's figure: the agent set none in the dimension, or a
    /// larger one.
    Deployment,
    /// Both: the two figures are equal.
    Both,
}

impl AgentRunCapBinder {
    /// Stable kebab-case label.
    #[must_use]
    pub const fn as_label(self) -> &'static str {
        match self {
            Self::Agent => "agent",
            Self::Deployment => "deployment",
            Self::Both => "both",
        }
    }
}

/// A parent's record of one outstanding child allocation.
///
/// It is what makes the ordering rule of the module documentation enforceable
/// after the exchange journal's deduplication window has aged out: settlement
/// and return are fenced by what this record already holds, not by a bounded
/// ring of operation ids.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentChildEscrow {
    allocated: AgentBudgetAllocation,
    granted_through: u64,
    last_top_up: Option<AgentBudgetAllocation>,
    settled: Option<AgentBudgetConsumption>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    cap: Option<AgentBudgetAllocation>,
    /// Whose figure the cap is, in each dimension where it is not the agent's
    /// alone (issue #305). Escrows recorded before this field load without
    /// any.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    cap_bound_by: BTreeMap<AgentBudgetDimension, AgentRunCapBinder>,
}

impl AgentChildEscrow {
    /// The total this child currently holds, top-ups included.
    #[must_use]
    pub const fn allocated(&self) -> &AgentBudgetAllocation {
        &self.allocated
    }

    /// The highest top-up sequence this escrow has granted.
    #[must_use]
    pub const fn granted_through(&self) -> u64 {
        self.granted_through
    }

    /// The most this child may hold in total, top-ups included, or `None` when
    /// nothing but its parent's headroom bounds it.
    ///
    /// A ledger holding any cap is stamped
    /// [`CURRENT_AGENT_ESCROW_LEDGER_SCHEMA_VERSION`] (3): a build that did
    /// not know the field would drop it on the next rewrite and top the child
    /// up past its cap.
    #[must_use]
    pub const fn cap(&self) -> Option<&AgentBudgetAllocation> {
        self.cap.as_ref()
    }

    /// Whose figure [`Self::cap`] is in `dimension` (issue #305): the
    /// agent's, the deployment's, or both.
    ///
    /// It is [`AgentRunCapBinder::Agent`] wherever nothing else was recorded:
    /// a cap opened with no deployment figure, every cap opened before issue
    /// #305 among them, and a dimension the cap does not bound. The record
    /// does not stamp the ledger. A build that predates it ignores it and
    /// drops it on its next rewrite, which leaves the cap enforced and only
    /// its attribution read as the agent's.
    #[must_use]
    pub fn cap_bound_by(&self, dimension: AgentBudgetDimension) -> AgentRunCapBinder {
        self.cap_bound_by
            .get(&dimension)
            .copied()
            .unwrap_or(AgentRunCapBinder::Agent)
    }

    /// What the child settled, once it has.
    #[must_use]
    pub const fn settled(&self) -> Option<&AgentBudgetConsumption> {
        self.settled.as_ref()
    }
}

/// The escrow ledger one scope owns
/// ([specification 9.7](../../../docs/plans/rakka-agent/spec.md)).
///
/// It is a component of the owning entity's own durable state, so every
/// allocation, settlement, and return commits in the same compare-and-set as
/// the domain transition that decided it. That placement is what makes
/// oversubscription structurally impossible: the ledger has exactly one writer,
/// and a grant is decided against the same record it is written to. There is no
/// distributed transaction anywhere in the hierarchy — which is precisely what
/// [specification 9.7](../../../docs/plans/rakka-agent/spec.md) requires escrow
/// to replace.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentEscrowLedger {
    schema_version: StateSchemaVersion,
    allocation: AgentBudgetAllocation,
    limits: AgentBudgetLimits,
    consumed: AgentBudgetConsumption,
    outstanding: BTreeMap<AgentEscrowChildId, AgentChildEscrow>,
}

impl AgentEscrowLedger {
    /// Opens a ledger holding `grant`.
    ///
    /// The ledger is stamped by what it carries, and the stamp is never
    /// lowered. A new ledger is version 1
    /// ([`INITIAL_AGENT_ESCROW_LEDGER_SCHEMA_VERSION`]); version 2
    /// ([`AGENT_ESCROW_LEDGER_ACTIVE_LIMIT_SCHEMA_VERSION`]) when its limits
    /// carry an active-time limit ([`AgentBudgetLimits::max_active_millis`]),
    /// which a build that does not know the limit must refuse rather than
    /// rewrite without it; and version 3
    /// ([`CURRENT_AGENT_ESCROW_LEDGER_SCHEMA_VERSION`]) once any child is
    /// opened with a cap ([`AgentEscrowLedger::open_child_with_cap`]). Nothing
    /// changes a ledger's limits after this, so only a cap restamps it.
    #[must_use]
    pub fn new(grant: AgentBudgetGrant) -> Self {
        let schema_version = if grant.limits.max_active_millis.is_some() {
            AGENT_ESCROW_LEDGER_ACTIVE_LIMIT_SCHEMA_VERSION
        } else {
            INITIAL_AGENT_ESCROW_LEDGER_SCHEMA_VERSION
        };
        Self {
            schema_version,
            allocation: grant.allocation,
            limits: grant.limits,
            consumed: AgentBudgetConsumption::zero(),
            outstanding: BTreeMap::new(),
        }
    }

    /// The total this scope holds.
    #[must_use]
    pub const fn allocation(&self) -> &AgentBudgetAllocation {
        &self.allocation
    }

    /// The non-conserved limits this scope passes down.
    #[must_use]
    pub const fn limits(&self) -> &AgentBudgetLimits {
        &self.limits
    }

    /// What this scope and its settled children have consumed.
    #[must_use]
    pub const fn consumed(&self) -> &AgentBudgetConsumption {
        &self.consumed
    }

    /// The children whose allocations are still outstanding.
    pub fn outstanding(&self) -> impl Iterator<Item = (&AgentEscrowChildId, &AgentChildEscrow)> {
        self.outstanding.iter()
    }

    /// One child's escrow.
    #[must_use]
    pub fn child(&self, child: &AgentEscrowChildId) -> Option<&AgentChildEscrow> {
        self.outstanding.get(child)
    }

    /// The headroom this scope can still grant in one dimension, or `None` when
    /// it is unbounded.
    ///
    /// It saturates at zero: see the module documentation on over-consumption.
    #[must_use]
    pub fn available(&self, dimension: AgentBudgetDimension) -> Option<u64> {
        let allocation = self.allocation.get(dimension)?;
        let outstanding: u64 = self
            .outstanding
            .values()
            .map(|escrow| escrow.allocated.get(dimension).unwrap_or(0))
            .fold(0, u64::saturating_add);
        Some(
            allocation
                .saturating_sub(self.consumed.get(dimension))
                .saturating_sub(outstanding),
        )
    }

    /// Everything this scope can still grant.
    #[must_use]
    pub fn available_allocation(&self) -> AgentBudgetAllocation {
        let mut available = AgentBudgetAllocation::unbounded();
        for dimension in AgentBudgetDimension::CONSERVED {
            available.set(dimension, self.available(dimension));
        }
        available
    }

    /// Debits a child's first allocation and records the escrow.
    ///
    /// The grant is `request` narrowed to what this scope can still afford, so
    /// a child can never widen its parent. Replaying it for a child that
    /// already holds an escrow returns the original grant and debits nothing:
    /// the child's identity is the deduplication key, which is what makes an
    /// allocation command safe to re-drive
    /// ([specification 9.7](../../../docs/plans/rakka-agent/spec.md)).
    pub fn open_child(
        &mut self,
        child: AgentEscrowChildId,
        request: &AgentBudgetAllocation,
    ) -> AgentEscrowResult<AgentBudgetAllocation> {
        self.open_child_with_cap(child, request, None)
    }

    /// [`Self::open_child`], with a cap on what the child may hold in total.
    ///
    /// The first grant is `request` narrowed to what this scope can still
    /// afford, then to `cap` when one is given. The cap is recorded on the
    /// child's escrow, and [`Self::top_up_child`] holds the child to it: it
    /// bounds the child's total, top-ups included. A replay for a child that
    /// already holds an escrow returns the original grant and changes nothing,
    /// the cap passed to the replay included.
    ///
    /// A `Some` cap raises the ledger's stamp to
    /// [`CURRENT_AGENT_ESCROW_LEDGER_SCHEMA_VERSION`], and nothing lowers it
    /// again, not even the child's return: an older build must refuse a ledger
    /// that a cap has been in.
    pub fn open_child_with_cap(
        &mut self,
        child: AgentEscrowChildId,
        request: &AgentBudgetAllocation,
        cap: Option<AgentBudgetAllocation>,
    ) -> AgentEscrowResult<AgentBudgetAllocation> {
        self.open_child_with_attributed_cap(child, request, cap, BTreeMap::new())
    }

    /// [`Self::open_child_with_cap`], recording whose figure the cap is in
    /// each dimension (issue #305).
    ///
    /// `bound_by` names the binder of the dimensions `cap` bounds. Only a
    /// [`AgentRunCapBinder::Deployment`] or [`AgentRunCapBinder::Both`] entry
    /// for a dimension the cap bounds is kept: the agent's is what a child
    /// with no entry reads ([`AgentChildEscrow::cap_bound_by`]), so a cap
    /// that is the agent's alone is recorded exactly as before. The binders
    /// do not raise the ledger's stamp, and a replay changes nothing, the
    /// binders passed to it included.
    pub fn open_child_with_attributed_cap(
        &mut self,
        child: AgentEscrowChildId,
        request: &AgentBudgetAllocation,
        cap: Option<AgentBudgetAllocation>,
        bound_by: BTreeMap<AgentBudgetDimension, AgentRunCapBinder>,
    ) -> AgentEscrowResult<AgentBudgetAllocation> {
        if let Some(escrow) = self.outstanding.get(&child) {
            return Ok(escrow.allocated);
        }
        if self.outstanding.len() >= AGENT_ESCROW_CHILD_CAPACITY {
            return Err(AgentEscrowError::ChildCapacity {
                capacity: AGENT_ESCROW_CHILD_CAPACITY,
            });
        }
        let mut allocated = request.narrowed_to(&self.available_allocation());
        let mut cap_bound_by = BTreeMap::new();
        if let Some(cap) = &cap {
            allocated = allocated.narrowed_to(cap);
            self.schema_version = CURRENT_AGENT_ESCROW_LEDGER_SCHEMA_VERSION;
            cap_bound_by = bound_by
                .into_iter()
                .filter(|(dimension, binder)| {
                    *binder != AgentRunCapBinder::Agent && cap.get(*dimension).is_some()
                })
                .collect();
        }
        self.outstanding.insert(
            child,
            AgentChildEscrow {
                allocated,
                granted_through: 0,
                last_top_up: None,
                settled: None,
                cap,
                cap_bound_by,
            },
        );
        Ok(allocated)
    }

    /// Grants a child more of what this scope still holds
    /// ([specification 9.7](../../../docs/plans/rakka-agent/spec.md): the grant
    /// is an ordinary parent-local allocation decision under the same
    /// ceilings).
    ///
    /// A zero grant is a legitimate answer, and the honest one when the parent
    /// has nothing left: the child then stops with its exhaustion on record
    /// rather than being told to keep waiting.
    ///
    /// `sequence` fences the replay window the journal's bounded ring cannot: a
    /// re-driven request for the sequence this escrow last granted returns that
    /// same grant without debiting again, and one for an older sequence is
    /// refused rather than granted a second time.
    pub fn top_up_child(
        &mut self,
        child: &AgentEscrowChildId,
        sequence: u64,
        request: &AgentBudgetAllocation,
    ) -> AgentEscrowResult<AgentBudgetAllocation> {
        let available = self.available_allocation();
        let escrow =
            self.outstanding
                .get_mut(child)
                .ok_or_else(|| AgentEscrowError::UnknownChild {
                    child: child.clone(),
                })?;

        if sequence <= escrow.granted_through {
            return match (sequence == escrow.granted_through, escrow.last_top_up) {
                (true, Some(granted)) => Ok(granted),
                _ => Err(AgentEscrowError::StaleTopUp {
                    child: child.clone(),
                    sequence,
                    granted_through: escrow.granted_through,
                }),
            };
        }
        if escrow.settled.is_some() {
            return Err(AgentEscrowError::AlreadySettled {
                child: child.clone(),
            });
        }

        let mut granted = request.narrowed_to(&available);
        if let Some(cap) = &escrow.cap {
            granted = granted.narrowed_to(&cap.remaining_after(&escrow.allocated));
        }
        escrow.allocated = escrow.allocated.saturating_add(&granted);
        escrow.granted_through = sequence;
        escrow.last_top_up = Some(granted);
        Ok(granted)
    }

    /// Records a child's terminal consumption against this scope's own.
    ///
    /// Replaying it returns the original settlement and credits nothing
    /// ([specification 18](../../../docs/plans/rakka-agent/spec.md)
    /// scenario 61), fenced by the escrow record rather than by a bounded ring.
    pub fn settle_child(
        &mut self,
        child: &AgentEscrowChildId,
        consumed: &AgentBudgetConsumption,
    ) -> AgentEscrowResult<AgentBudgetConsumption> {
        let escrow =
            self.outstanding
                .get_mut(child)
                .ok_or_else(|| AgentEscrowError::UnknownChild {
                    child: child.clone(),
                })?;
        if let Some(settled) = escrow.settled {
            return Ok(settled);
        }
        escrow.settled = Some(*consumed);
        self.consumed = self.consumed.saturating_add(consumed);
        Ok(*consumed)
    }

    /// Releases a settled child's unused allocation and closes its escrow.
    ///
    /// It refuses a child that has not settled: releasing an allocation before
    /// knowing what of it was spent would hand back headroom that was already
    /// burned (see the module documentation). Replaying it returns the same
    /// released amount and credits nothing — the escrow is gone, so a replay
    /// that outlives both the journal's window and this record is refused as an
    /// unknown child, which fails closed rather than crediting twice.
    pub fn return_child(
        &mut self,
        child: &AgentEscrowChildId,
    ) -> AgentEscrowResult<AgentBudgetAllocation> {
        let escrow = self
            .outstanding
            .get(child)
            .ok_or_else(|| AgentEscrowError::UnknownChild {
                child: child.clone(),
            })?;
        let Some(settled) = escrow.settled else {
            return Err(AgentEscrowError::NotSettled {
                child: child.clone(),
            });
        };

        let mut released = AgentBudgetAllocation::unbounded();
        for dimension in AgentBudgetDimension::CONSERVED {
            let amount = escrow
                .allocated
                .get(dimension)
                .map(|held| held.saturating_sub(settled.get(dimension)));
            released.set(dimension, amount);
        }
        self.outstanding.remove(child);
        Ok(released)
    }

    /// Widens this scope's own allocation, narrowed to `ceiling`.
    ///
    /// This is the goal-scope top-up of
    /// [specification 9.7](../../../docs/plans/rakka-agent/spec.md): the
    /// owner's parent-scope decision to allocate more, which the definition
    /// ceiling still bounds — a child allocation may grow, but never past what
    /// the definition permits. Per conserved dimension the new allocation is
    /// the old plus `additional`, capped at `ceiling`, and never smaller than
    /// what the ledger already held: a widening cannot shrink headroom that
    /// outstanding children were granted against. A dimension the top-up
    /// leaves unbounded is left exactly as it was: `None` in a top-up means
    /// *nothing additional here*, never *lift this cap* — a partial top-up
    /// must not silently erase the bounds it did not name. Returns the
    /// allocation now in force; the caller reads [`Self::available`] to learn
    /// whether the widening relieved a specific exhaustion.
    pub fn widen(
        &mut self,
        additional: &AgentBudgetAllocation,
        ceiling: &AgentBudgetAllocation,
    ) -> AgentBudgetAllocation {
        let mut widened = self.allocation;
        for dimension in AgentBudgetDimension::CONSERVED {
            let (Some(added), Some(held)) =
                (additional.get(dimension), self.allocation.get(dimension))
            else {
                // Nothing added, or the dimension is already unbounded.
                continue;
            };
            let mut target = held.saturating_add(added);
            if let Some(bound) = ceiling.get(dimension) {
                target = target.min(bound);
            }
            widened.set(dimension, Some(held.max(target)));
        }
        self.allocation = widened;
        self.allocation
    }
}

impl VersionedAgentRecord for AgentEscrowLedger {
    const RECORD_KIND: AgentRecordKind = AgentRecordKind::EscrowLedger;

    fn schema_version(&self) -> StateSchemaVersion {
        self.schema_version
    }
}

/// Why an escrow ledger refused an operation.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum AgentEscrowError {
    /// The ledger already holds as many outstanding children as it may.
    ChildCapacity {
        /// The bound in force.
        capacity: usize,
    },
    /// No escrow exists for the named child.
    UnknownChild {
        /// The child the operation named.
        child: AgentEscrowChildId,
    },
    /// The child has not settled, so its allocation cannot be released.
    NotSettled {
        /// The child the operation named.
        child: AgentEscrowChildId,
    },
    /// The child has already settled and cannot be granted more.
    AlreadySettled {
        /// The child the operation named.
        child: AgentEscrowChildId,
    },
    /// A top-up request older than the one this escrow last granted.
    StaleTopUp {
        /// The child the request named.
        child: AgentEscrowChildId,
        /// The sequence the request carried.
        sequence: u64,
        /// The sequence the escrow has already granted through.
        granted_through: u64,
    },
    /// The ledger record is not interpretable under the current schema policy.
    Schema(AgentSchemaError),
}

impl AgentEscrowError {
    /// Stable machine-readable reason code.
    #[must_use]
    pub fn code(&self) -> &'static str {
        match self {
            Self::ChildCapacity { .. } => "escrow-child-capacity",
            Self::UnknownChild { .. } => AGENT_ESCROW_REFUSAL_CHILD_UNKNOWN,
            Self::NotSettled { .. } => "escrow-child-not-settled",
            Self::AlreadySettled { .. } => "escrow-child-already-settled",
            Self::StaleTopUp { .. } => "escrow-top-up-stale",
            Self::Schema(error) => error.code(),
        }
    }
}

impl Display for AgentEscrowError {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::ChildCapacity { capacity } => {
                write!(f, "the escrow ledger already holds {capacity} children")
            }
            Self::UnknownChild { child } => write!(f, "no escrow exists for the child {child}"),
            Self::NotSettled { child } => write!(
                f,
                "the child {child} has not settled its consumption, so its allocation cannot be released"
            ),
            Self::AlreadySettled { child } => {
                write!(f, "the child {child} has already settled and cannot be granted more")
            }
            Self::StaleTopUp {
                child,
                sequence,
                granted_through,
            } => write!(
                f,
                "the child {child} requested top-up {sequence} but its escrow has granted through {granted_through}"
            ),
            Self::Schema(error) => Display::fmt(error, f),
        }
    }
}

impl Error for AgentEscrowError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Schema(error) => Some(error),
            _ => None,
        }
    }
}

impl From<AgentSchemaError> for AgentEscrowError {
    fn from(error: AgentSchemaError) -> Self {
        Self::Schema(error)
    }
}

/// The run's own durable budget ledger: the bottom of the escrow hierarchy.
///
/// It holds the allocation its parent debited and carried on the assignment,
/// and every charge against it is a single-entity transition on the run — never
/// a synchronous read of a parent scope
/// ([specification 9.7](../../../docs/plans/rakka-agent/spec.md)). That is what
/// makes dispatch-time reservation a local decision: the parent's headroom was
/// settled when the run was created, so no dispatch has to ask about it.
///
/// Every charge is a *reservation before the work*, not an accounting of it
/// afterwards. An effect is charged when it is persisted, not when its result
/// comes back, because an effect that reaches durable dispatch has been paid
/// for whether or not its outcome is ever known. Tokens and cost are the
/// exception, and necessarily so: they are only knowable from the turn the
/// provider actually billed, so they are charged on the way in from the result,
/// and the *next* charge is what refuses to proceed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentRunBudget {
    allocation: AgentBudgetAllocation,
    limits: AgentBudgetLimits,
    /// Everything the run has spent, as every build stores it: its effect
    /// attempts include those its uncounted calls made.
    consumed: AgentBudgetConsumption,
    reserved_attempts: u64,
    /// How many of the attempts in `consumed` the run's uncounted calls made
    /// (issue #257): its compensations, workflow cancels, memory promotions
    /// and claim appends. Left out of the record while it is zero, so a run
    /// that never settles one with an attempt made encodes as before; an
    /// older build that rewrites the record drops it, and those attempts
    /// then count against the agent again.
    #[serde(default, skip_serializing_if = "is_zero")]
    uncounted_attempts: u64,
    top_ups: u64,
    deadline: Option<AgentTimestampMillis>,
    /// The run's active clock (issue #257), present exactly when its limits
    /// carry [`AgentBudgetLimits::max_active_millis`]. Left out of the record
    /// otherwise, so a run without the limit encodes as before.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    active: Option<AgentActiveClock>,
}

/// A run's active clock (issue #257): the active time counted so far, when
/// it was last counted, and whether it has stood still since.
///
/// Active time is the time elapsed less the time the run's status was a
/// wait for a person (`WaitingForApproval`, `WaitingForAuthorization` or
/// `WaitingForReconciliation`) and less the time it rested on a fan-in wait
/// (issue #336). It stands still for good once the run winds down or ends.
/// The clock is counted at each write of the run's record, for where the
/// write leaves the run ([`AgentRunBudget::count_active`]), and read in
/// between without a write ([`AgentRunBudget::active_millis`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
struct AgentActiveClock {
    /// The active time counted up to `counted_at`, in milliseconds.
    used_millis: u64,
    /// When the clock was last counted while it ran, or started again: the
    /// latest instant such a count read, so it never moves back. A count
    /// that finds the clock standing still and leaves it so does not move
    /// it ([`AgentRunBudget::count_active`]).
    counted_at: AgentTimestampMillis,
    /// Whether the clock has stood still since `counted_at`.
    stopped: bool,
}

impl AgentActiveClock {
    /// The active time at `now`: the time counted, plus the stretch since
    /// unless the clock stands still. A `now` before the last count adds
    /// nothing.
    const fn millis_at(self, now: AgentTimestampMillis) -> u64 {
        if self.stopped {
            return self.used_millis;
        }
        self.used_millis
            .saturating_add(now.as_millis().saturating_sub(self.counted_at.as_millis()))
    }
}

/// Keeps a zero count off the record, so a run that never counted anything
/// in it encodes exactly as it would have before the count existed.
#[allow(clippy::trivially_copy_pass_by_ref)]
const fn is_zero(value: &u64) -> bool {
    *value == 0
}

impl AgentRunBudget {
    /// Credits a run's ledger with the grant its assignment carried.
    ///
    /// `started_at` anchors the wall-clock dimension, so a run's deadline is
    /// fixed at the moment it durably accepted its assignment — not at the
    /// moment a pod happened to activate it, which would let a restart extend a
    /// deadline ([specification 15](../../../docs/plans/rakka-agent/spec.md)).
    /// A grant with an active-time limit starts the run's active clock there
    /// too: nothing counted, running (issue #257).
    #[must_use]
    pub fn allocate(grant: AgentBudgetGrant, started_at: AgentTimestampMillis) -> Self {
        let deadline = grant
            .limits
            .max_wall_clock_millis
            .map(|millis| AgentTimestampMillis::new(started_at.as_millis().saturating_add(millis)));
        let active = grant.limits.max_active_millis.map(|_| AgentActiveClock {
            used_millis: 0,
            counted_at: started_at,
            stopped: false,
        });
        Self {
            allocation: grant.allocation,
            limits: grant.limits,
            consumed: AgentBudgetConsumption::zero(),
            reserved_attempts: 0,
            uncounted_attempts: 0,
            top_ups: 0,
            deadline,
            active,
        }
    }

    /// The escrowed allocation this run holds.
    #[must_use]
    pub const fn allocation(&self) -> &AgentBudgetAllocation {
        &self.allocation
    }

    /// The non-conserved limits this run runs under.
    #[must_use]
    pub const fn limits(&self) -> &AgentBudgetLimits {
        &self.limits
    }

    /// What this run has consumed of its own: everything it spent, less the
    /// effect attempts its uncounted calls made ([`Self::uncounted_attempts`],
    /// issue #257).
    ///
    /// This is the run's own spend. Its settlement carries it upward when it
    /// reaches a terminal outcome, so its task is charged only the agent's
    /// own attempts; the struggle signals and the goal view read it too.
    #[must_use]
    pub const fn consumption(&self) -> AgentBudgetConsumption {
        let mut own = self.consumed;
        own.effect_attempts = own.effect_attempts.saturating_sub(self.uncounted_attempts);
        own
    }

    /// Attempts reserved by effects this run has committed and not resolved:
    /// all of them, those its uncounted calls hold included.
    #[must_use]
    pub const fn reserved_attempts(&self) -> u64 {
        self.reserved_attempts
    }

    /// How many effect attempts the run's uncounted calls have made (issue
    /// #257): its compensations, workflow cancels, memory promotions and
    /// claim appends, none of which is the agent's own work. They are left
    /// out of [`Self::consumption`] and of every check against the run's
    /// limit on attempts.
    ///
    /// The record stores the attempts made with these in them, and this count
    /// beside them, left out while it is zero. An older build that rewrites
    /// the record drops the count, and the attempts it counted are then the
    /// agent's again: the safe direction.
    #[must_use]
    pub const fn uncounted_attempts(&self) -> u64 {
        self.uncounted_attempts
    }

    /// How many top-ups this run has been granted.
    ///
    /// It is the sequence a top-up request carries, so the parent can fence a
    /// replay that has aged out of the exchange journal's window.
    #[must_use]
    pub const fn top_ups(&self) -> u64 {
        self.top_ups
    }

    /// Loop iterations consumed.
    #[must_use]
    pub const fn loop_iterations(&self) -> u64 {
        self.consumed.loop_iterations
    }

    /// Model calls consumed.
    #[must_use]
    pub const fn model_calls(&self) -> u64 {
        self.consumed.model_calls
    }

    /// Tool calls consumed.
    #[must_use]
    pub const fn tool_calls(&self) -> u64 {
        self.consumed.tool_calls
    }

    /// Tokens consumed.
    #[must_use]
    pub const fn tokens(&self) -> u64 {
        self.consumed.tokens
    }

    /// Provider cost consumed, in micro-units of currency.
    #[must_use]
    pub const fn cost_micros(&self) -> u64 {
        self.consumed.cost_micros
    }

    /// The absolute deadline, when the run has one: the instant its elapsed
    /// limit ([`AgentBudgetLimits::max_wall_clock_millis`]) is reached.
    #[must_use]
    pub const fn deadline(&self) -> Option<AgentTimestampMillis> {
        self.deadline
    }

    /// The run's active time at `now`, in milliseconds, or `None` when it has
    /// no active-time limit ([`AgentBudgetLimits::max_active_millis`], issue
    /// #257).
    ///
    /// It is the time counted at the run's last write, plus the stretch
    /// since unless the clock stands still ([`Self::active_clock_stopped`]).
    /// Reading it changes nothing. A `now` earlier than the last count, as a
    /// pod whose clock reads earlier gives, adds nothing.
    #[must_use]
    pub fn active_millis(&self, now: AgentTimestampMillis) -> Option<u64> {
        self.active.map(|clock| clock.millis_at(now))
    }

    /// Whether the run's active clock stands still: its last write left it
    /// waiting for a person, resting on a fan-in wait (issue #336), winding
    /// down, or ended (issue #257). `false` for a run with no active-time
    /// limit.
    ///
    /// It reads the record's own mark. A build before issue #336 marked the
    /// clock running over a fan-in wait, and the mark stays so until the
    /// run's next write; the run's time limits do not go by it
    /// ([`crate::AgentOperationalSnapshot::time_limit_at`]).
    #[must_use]
    pub fn active_clock_stopped(&self) -> bool {
        self.active.is_some_and(|clock| clock.stopped)
    }

    /// Counts the run's active clock at a write made at `now`, and stops the
    /// clock or runs it as `stop` says, for where the write leaves the run
    /// (issue #257):
    ///
    /// - A clock that ran adds the stretch since its last count, and the last
    ///   count moves on to `now`.
    /// - A clock that stood still and starts again adds nothing, and the last
    ///   count moves on to `now`, where it starts.
    /// - A clock that stood still and stays so changes nothing. The last
    ///   count stays where the clock stopped, so a run stopped past its limit
    ///   keeps reporting the instant it crossed it ([`Self::active_end`]).
    ///
    /// The run's seal calls it once per write that changes the record, so a
    /// stretch is always counted for where the run rested over it. A run
    /// with no active-time limit has no clock, and this does nothing.
    ///
    /// The last count never moves back. A `now` earlier than it, as a pod
    /// whose clock reads earlier gives, adds nothing and leaves it where it
    /// is: set back to that `now`, it would let the next write, on a pod
    /// whose clock reads later, count the difference between the two clocks
    /// a second time, and end the run early.
    pub(crate) fn count_active(&mut self, now: AgentTimestampMillis, stop: bool) {
        if let Some(clock) = self.active.as_mut() {
            if clock.stopped && stop {
                return;
            }
            clock.used_millis = clock.millis_at(now);
            clock.counted_at = clock.counted_at.max(now);
            clock.stopped = stop;
        }
    }

    /// Holds the run's active clock still from its last count on, so nothing
    /// since then is active time (issue #336). It changes nothing for a clock
    /// that already stands still, or for a run with no active-time limit.
    ///
    /// It is for a run that rests where the clock stands still on a record
    /// whose clock is marked running, as a build before issue #336 left a
    /// run resting on a fan-in wait.
    pub(crate) fn hold_active_clock(&mut self) {
        if let Some(clock) = self.active.as_mut() {
            clock.stopped = true;
        }
    }

    /// The instant the run's active time reaches its limit, when it can be
    /// told (issue #257).
    ///
    /// - A run at or past its limit reports `counted_at − (used − limit)`,
    ///   the instant it crossed it, whether its clock runs or stands still.
    ///   That instant is already due. A count while the clock stands still
    ///   moves nothing, so writes while a run rests past its limit leave the
    ///   figure at the crossing. Only a clock started again past its limit
    ///   reports a later instant: its start less the time over, due as well.
    ///   The next time check ends such a run: the send step, which sends
    ///   none of its calls, when the pass that started the clock takes one;
    ///   otherwise the next turn's charge, a later send step or the run's
    ///   timer command, whichever comes first.
    /// - A run under its limit with its clock running reaches it at
    ///   `counted_at + (limit − used)`, or never, when that falls past the
    ///   last instant a timestamp can hold: `None`, as the time check never
    ///   refuses it.
    /// - A run under its limit with its clock standing still has time left
    ///   and no end instant, and so has a run with no active-time limit:
    ///   `None`.
    ///
    /// The subtraction saturates.
    #[must_use]
    pub fn active_end(&self) -> Option<AgentTimestampMillis> {
        let clock = self.active?;
        let limit = self.limits.max_active_millis?;
        let counted_at = clock.counted_at.as_millis();
        if clock.used_millis >= limit {
            Some(AgentTimestampMillis::new(
                counted_at.saturating_sub(clock.used_millis - limit),
            ))
        } else if clock.stopped {
            None
        } else {
            counted_at
                .checked_add(limit - clock.used_millis)
                .map(AgentTimestampMillis::new)
        }
    }

    /// The earlier of the run's deadline ([`Self::deadline`]) and its active
    /// end ([`Self::active_end`]): the instant a time limit ends the run,
    /// when one can be told (issue #257).
    ///
    /// At or after the clock's last count, the run's time check, which a
    /// turn's charge and the recovery check ([`Self::exhaustion`]) take,
    /// refuses at `now` exactly when this is at or before `now`.
    #[must_use]
    pub fn time_limit_at(&self) -> Option<AgentTimestampMillis> {
        match (self.deadline, self.active_end()) {
            (Some(deadline), Some(end)) => Some(deadline.min(end)),
            (deadline, end) => deadline.or(end),
        }
    }

    /// Charges one loop iteration, or reports the ceiling it would cross.
    pub fn charge_iteration(
        &mut self,
        now: AgentTimestampMillis,
    ) -> Result<(), AgentBudgetExhaustion> {
        self.check_time(now)?;
        self.charge(AgentBudgetDimension::LoopIterations, 1)
    }

    /// Charges one model call, or reports the ceiling it would cross.
    pub fn charge_model_call(
        &mut self,
        now: AgentTimestampMillis,
    ) -> Result<(), AgentBudgetExhaustion> {
        self.check_time(now)?;
        self.check(AgentBudgetDimension::Tokens)?;
        self.check(AgentBudgetDimension::Cost)?;
        self.charge(AgentBudgetDimension::ModelCalls, 1)
    }

    /// Charges one tool call, or reports the ceiling it would cross.
    pub fn charge_tool_call(
        &mut self,
        now: AgentTimestampMillis,
    ) -> Result<(), AgentBudgetExhaustion> {
        self.check_time(now)?;
        self.charge(AgentBudgetDimension::ToolCalls, 1)
    }

    /// Charges everything one model turn commits — a loop iteration, a model
    /// call, and one model effect — and reserves that effect's attempt bound, as
    /// a single all-or-nothing operation
    /// ([specification 9.7](../../../docs/plans/rakka-agent/spec.md): before
    /// dispatch, atomically reserve the applicable budget or deny the
    /// operation).
    ///
    /// Every ceiling is checked before anything is charged, so a turn that
    /// cannot afford one dimension never leaves another charged. That atomicity
    /// is what makes exhaustion *parkable*: a run that parks to ask its parent
    /// for more budget re-attempts this exact charge on resume without
    /// double-counting a half that already went through. The dimensions are
    /// checked in a stable priority — time (the deadline, then active time),
    /// concurrency, iteration, tokens, cost, model call, effect, attempts — so
    /// the reported exhaustion is deterministic.
    ///
    /// The limit on calls at once is not a quantity reserved here. It bounds
    /// how many calls are out, and that level is kept when a call is sent: a
    /// call the limit has no slot for is committed and waits, unsent, until
    /// one frees up ([`crate::AgentLoopState::calls_at_once`]). The only
    /// concurrency this refuses is a limit of zero, under which no slot ever
    /// frees.
    ///
    /// `held_uncounted` is what the run's uncounted calls still out hold
    /// ([`crate::AgentLoopState::attempts_held_uncounted`]): the attempts are
    /// checked against the agent's own, as [`Self::reserve_attempts`] says.
    pub fn reserve_model_turn(
        &mut self,
        max_attempts: u32,
        held_uncounted: u64,
        now: AgentTimestampMillis,
    ) -> Result<(), AgentBudgetExhaustion> {
        let attempts = u64::from(max_attempts);
        self.check_time(now)?;
        self.check_concurrency()?;
        self.check_amount(AgentBudgetDimension::LoopIterations, 1)?;
        self.check(AgentBudgetDimension::Tokens)?;
        self.check(AgentBudgetDimension::Cost)?;
        self.check_amount(AgentBudgetDimension::ModelCalls, 1)?;
        self.check_amount(AgentBudgetDimension::Effects, 1)?;
        self.check_attempts(attempts, held_uncounted)?;
        // Every ceiling cleared, so no charge can now fail.
        self.consumed.add(AgentBudgetDimension::LoopIterations, 1);
        self.consumed.add(AgentBudgetDimension::ModelCalls, 1);
        self.consumed.add(AgentBudgetDimension::Effects, 1);
        self.reserved_attempts = self.reserved_attempts.saturating_add(attempts);
        Ok(())
    }

    /// Charges everything one tool fan-out commits — one tool call and one
    /// effect per tool — and reserves the fan-out's total attempt bound, as a
    /// single all-or-nothing operation.
    ///
    /// A turn's tool calls are committed together or not at all
    /// ([specification 11] fan-out atomicity), so the reservation is too: a run
    /// that cannot afford the whole fan-out parks with none of it charged and
    /// re-attempts this exact fan-out on resume. `total_attempts` is the sum of
    /// the fan-out's per-tool attempt bounds.
    ///
    /// The limit on calls at once is kept when a call is sent, not here: a
    /// fan-out over the limit is reserved whole, and its calls go out as
    /// slots free up, those that hold a grant first
    /// ([`crate::AgentLoopState::calls_at_once`]). The only concurrency this
    /// refuses is a limit of zero, under which no slot ever frees.
    ///
    /// `held_uncounted` is what the run's uncounted calls still out hold
    /// ([`crate::AgentLoopState::attempts_held_uncounted`]): the attempts are
    /// checked against the agent's own, as [`Self::reserve_attempts`] says.
    pub fn reserve_tool_turn(
        &mut self,
        count: u64,
        total_attempts: u64,
        held_uncounted: u64,
        now: AgentTimestampMillis,
    ) -> Result<(), AgentBudgetExhaustion> {
        self.check_time(now)?;
        self.check_concurrency()?;
        self.check_amount(AgentBudgetDimension::ToolCalls, count)?;
        self.check_amount(AgentBudgetDimension::Effects, count)?;
        self.check_attempts(total_attempts, held_uncounted)?;
        self.consumed.add(AgentBudgetDimension::ToolCalls, count);
        self.consumed.add(AgentBudgetDimension::Effects, count);
        self.reserved_attempts = self.reserved_attempts.saturating_add(total_attempts);
        Ok(())
    }

    /// Refuses a turn under a limit of zero calls at once.
    ///
    /// Concurrency is a *level*, not a total: it bounds how many calls are out
    /// at once ([specification 9.7](../../../docs/plans/rakka-agent/spec.md)),
    /// and the send step keeps it, holding a call that has no slot back until
    /// one frees ([`crate::AgentLoopState::calls_at_once`]). A turn is never
    /// refused for the level it finds. A limit of zero is: no slot would ever
    /// free, and a run that committed a call under it would wait for good.
    fn check_concurrency(&self) -> Result<(), AgentBudgetExhaustion> {
        if self.limits.max_concurrent_effects == Some(0) {
            return Err(AgentBudgetExhaustion::new(
                AgentBudgetDimension::ConcurrentEffects,
                0,
                0,
            ));
        }
        Ok(())
    }

    /// Reserves the attempt bound of one call that counts against the run's
    /// limit on attempts, or reports the ceiling it would cross.
    ///
    /// Two calls reserve here: a goal evaluation, and a new generation of a
    /// counted kind. A new generation is the redispatch half of the
    /// reservation discipline: a reconciliation that proves an ambiguous
    /// generation never executed authorizes a *new* generation with a fresh
    /// attempt budget
    /// ([specification 11.3](../../../docs/plans/rakka-agent/spec.md)), and
    /// that budget must be spoken for before the generation becomes
    /// dispatchable, exactly as the original turn's reservation was. Only the
    /// attempts are reserved — the durable effect was charged once at commit,
    /// and a new generation of it is not a new effect.
    ///
    /// A compensation, a workflow cancel, a memory promotion and a claim
    /// append, and a new generation of any of them, are never refused for the
    /// run's attempts (issue #257): they reserve through
    /// [`Self::hold_attempts`] instead.
    ///
    /// The check is against the agent's own attempts: those made, less the
    /// ones its uncounted calls made ([`Self::uncounted_attempts`]), and those
    /// reserved, less `held_uncounted`, what its uncounted calls still out
    /// hold ([`crate::AgentLoopState::attempts_held_uncounted`]). Each comes
    /// off only the total it accounts for, saturating, so neither can eat
    /// the other's attempts: a reservation no open call holds, one an earlier
    /// build leaked, stays counted. A refusal reports the agent's own figure
    /// as its `consumed`.
    pub fn reserve_attempts(
        &mut self,
        max_attempts: u32,
        held_uncounted: u64,
    ) -> Result<(), AgentBudgetExhaustion> {
        let attempts = u64::from(max_attempts);
        self.check_attempts(attempts, held_uncounted)?;
        self.reserved_attempts = self.reserved_attempts.saturating_add(attempts);
        Ok(())
    }

    /// Reserves the attempt bound of one call that is not the agent's own
    /// work, without checking it against the run's limit on attempts (issue
    /// #257).
    ///
    /// A compensation, a workflow cancel, a memory promotion and a claim
    /// append are never refused because the run's attempts are spent; each is
    /// bounded by its own `max_attempts` alone. It still reserves them here,
    /// and [`Self::settle_uncounted_effect`] still releases them when it
    /// resolves, exactly as for every call, so `reserved_attempts` and
    /// `consumed` stay the figures an older build reads and writes.
    /// Saturating, like every reservation.
    pub fn hold_attempts(&mut self, max_attempts: u32) {
        self.reserved_attempts = self
            .reserved_attempts
            .saturating_add(u64::from(max_attempts));
    }

    /// Settles one effect's reservation from its durable result
    /// ([specification 9.7](../../../docs/plans/rakka-agent/spec.md): settle
    /// usage from the durable accepted result).
    ///
    /// `attempts_made` counts every attempt that reached durable `Started`,
    /// including one whose outcome became `Indeterminate`: ambiguity does not
    /// make an attempt free. The rest of the reservation is released back into
    /// the run's own allocation, so an effect that succeeded first try does not
    /// permanently cost the run the retries it never made.
    ///
    /// A call that is not the agent's own work settles through
    /// [`Self::settle_uncounted_effect`] instead (issue #257).
    pub fn settle_effect(&mut self, reserved_attempts: u32, attempts_made: u32) {
        let reserved = u64::from(reserved_attempts);
        let made = u64::from(attempts_made).min(reserved);
        self.consumed
            .add(AgentBudgetDimension::EffectAttempts, made);
        self.reserved_attempts = self.reserved_attempts.saturating_sub(reserved);
    }

    /// Settles the reservation of one call that is not the agent's own work
    /// (issue #257): a compensation, a workflow cancel, a memory promotion or
    /// a claim append.
    ///
    /// It settles exactly as [`Self::settle_effect`] does, so the stored
    /// figures are what an older build would write, and counts the attempts
    /// it adds there in [`Self::uncounted_attempts`] too, which leaves them
    /// out of the run's own spend.
    pub fn settle_uncounted_effect(&mut self, reserved_attempts: u32, attempts_made: u32) {
        self.settle_effect(reserved_attempts, attempts_made);
        let made = attempts_made.min(reserved_attempts);
        self.uncounted_attempts = self.uncounted_attempts.saturating_add(u64::from(made));
    }

    /// Records what a completed model turn billed, what a model answer that
    /// was refused did (issue #358), or what the model calls of a workflow the
    /// run called did (issue #308).
    ///
    /// Tokens and cost are only knowable from the work itself, so recording them
    /// never refuses: it is already done and already billed. The next charge is
    /// what refuses, which is why [`Self::charge_model_call`] checks both before
    /// it admits another call.
    pub fn record_usage(&mut self, usage: AgentModelUsage) {
        self.consumed
            .add(AgentBudgetDimension::Tokens, usage.total_tokens());
        self.consumed
            .add(AgentBudgetDimension::Cost, usage.cost_micros);
    }

    /// Credits a top-up the parent scope granted
    /// ([specification 9.7](../../../docs/plans/rakka-agent/spec.md)).
    ///
    /// The run's allocation grows; nothing it already consumed is forgotten, so
    /// a top-up resumes the run exactly where its exhaustion parked it.
    pub fn credit(&mut self, granted: &AgentBudgetAllocation, sequence: u64) {
        self.allocation = self.allocation.saturating_add(granted);
        self.top_ups = self.top_ups.max(sequence);
    }

    /// Records the run's conserved descendants spend, folded exactly once at
    /// its terminal transition from the durable delegation cells.
    ///
    /// The delegation door prices against the cells directly — a `Failed` or
    /// `Conflicted` send releases its debit, which recorded consumption never
    /// could — so the spend materializes as consumption only here, where the
    /// owed settlement carries it up and a replacement generation is escrowed
    /// only the remainder.
    pub fn charge_descendants(&mut self, count: u64) {
        self.consumed.add(AgentBudgetDimension::Descendants, count);
    }

    /// The allocation this run holds and will not use.
    ///
    /// This is what its return carries upward once its settlement is
    /// acknowledged: everything it was granted, less everything it spent of
    /// its own ([`Self::consumption`]).
    #[must_use]
    pub fn unused(&self) -> AgentBudgetAllocation {
        let consumed = self.consumption();
        let mut unused = AgentBudgetAllocation::unbounded();
        for dimension in AgentBudgetDimension::CONSERVED {
            let amount = self
                .allocation
                .get(dimension)
                .map(|held| held.saturating_sub(consumed.get(dimension)));
            unused.set(dimension, amount);
        }
        unused
    }

    /// This budget with its count of uncounted attempts set to `attempts`,
    /// for a test that needs a figure no run reaches quickly.
    #[cfg(test)]
    #[must_use]
    pub(crate) const fn with_uncounted_attempts(mut self, attempts: u64) -> Self {
        self.uncounted_attempts = attempts;
        self
    }

    /// This budget under an active-time limit of `limit`, with its clock at
    /// `used_millis` counted at `counted_at` and running, for a test that
    /// needs figures no run reaches quickly.
    #[cfg(test)]
    #[must_use]
    pub(crate) const fn with_active_clock(
        mut self,
        limit: u64,
        used_millis: u64,
        counted_at: AgentTimestampMillis,
    ) -> Self {
        self.limits.max_active_millis = Some(limit);
        self.active = Some(AgentActiveClock {
            used_millis,
            counted_at,
            stopped: false,
        });
        self
    }

    /// The ceiling the ledger has already crossed, if it has crossed one.
    ///
    /// This is the recovery check: a run whose token or cost ceiling was crossed
    /// by the turn it just recorded is exhausted *now*, before it prepares
    /// another one.
    #[must_use]
    pub fn exhaustion(&self, now: AgentTimestampMillis) -> Option<AgentBudgetExhaustion> {
        self.check_time(now)
            .and_then(|()| self.check(AgentBudgetDimension::Tokens))
            .and_then(|()| self.check(AgentBudgetDimension::Cost))
            .err()
    }

    fn check(&self, dimension: AgentBudgetDimension) -> Result<(), AgentBudgetExhaustion> {
        self.check_amount(dimension, 1)
    }

    fn check_amount(
        &self,
        dimension: AgentBudgetDimension,
        amount: u64,
    ) -> Result<(), AgentBudgetExhaustion> {
        let held = match dimension {
            // The reservations check attempts through `check_attempts`, which
            // is told what the run's uncounted calls hold. Without that, every
            // attempt held counts: the safe direction.
            AgentBudgetDimension::EffectAttempts => self.own_attempts(0),
            _ => self.consumed.get(dimension),
        };
        self.check_held(dimension, held, amount)
    }

    /// Checks `amount` more attempts against the run's limit on attempts,
    /// with `held_uncounted` attempts reserved by its uncounted calls still
    /// out ([`Self::reserve_attempts`]).
    fn check_attempts(
        &self,
        amount: u64,
        held_uncounted: u64,
    ) -> Result<(), AgentBudgetExhaustion> {
        self.check_held(
            AgentBudgetDimension::EffectAttempts,
            self.own_attempts(held_uncounted),
            amount,
        )
    }

    /// The agent's own effect attempts, made and reserved, given what its
    /// uncounted calls still out hold.
    ///
    /// Attempts are reserved ahead of the work, so what is spoken for — not
    /// only what is spent — is what the next reservation is checked against.
    /// Otherwise two effects could each reserve the last attempt. Each
    /// uncounted figure comes off only the total it accounts for, saturating:
    /// what uncounted calls made off what was made, and what they hold off
    /// what is reserved. A figure too large then removes nothing else.
    const fn own_attempts(&self, held_uncounted: u64) -> u64 {
        self.consumption()
            .effect_attempts
            .saturating_add(self.reserved_attempts.saturating_sub(held_uncounted))
    }

    /// Refuses `amount` more of `dimension` when `held` already stands
    /// against its limit and the two together would cross it.
    fn check_held(
        &self,
        dimension: AgentBudgetDimension,
        held: u64,
        amount: u64,
    ) -> Result<(), AgentBudgetExhaustion> {
        let Some(limit) = self.allocation.get(dimension) else {
            return Ok(());
        };
        if held.saturating_add(amount) > limit {
            return Err(AgentBudgetExhaustion::new(dimension, limit, held));
        }
        Ok(())
    }

    fn charge(
        &mut self,
        dimension: AgentBudgetDimension,
        amount: u64,
    ) -> Result<(), AgentBudgetExhaustion> {
        self.check_amount(dimension, amount)?;
        self.consumed.add(dimension, amount);
        Ok(())
    }

    /// Reports the time limit the run has reached at `now`, if it has
    /// reached one (issue #257).
    ///
    /// The elapsed limit is checked first, exactly as before the active one
    /// existed: once `now` is at or past the run's deadline it reports
    /// [`AgentBudgetDimension::WallClock`] with the limit and the time
    /// elapsed. Then the active limit: once the run's active time at `now`
    /// ([`Self::active_millis`]) is at or past
    /// [`AgentBudgetLimits::max_active_millis`] it reports
    /// [`AgentBudgetDimension::ActiveTime`] with the limit and that active
    /// time. A run with neither limit never reaches one. It reads the clock
    /// and changes nothing.
    pub(crate) fn check_time(
        &self,
        now: AgentTimestampMillis,
    ) -> Result<(), AgentBudgetExhaustion> {
        self.check_elapsed(now)?;
        if let (Some(limit), Some(active)) =
            (self.limits.max_active_millis, self.active_millis(now))
        {
            if active >= limit {
                return Err(AgentBudgetExhaustion::new(
                    AgentBudgetDimension::ActiveTime,
                    limit,
                    active,
                ));
            }
        }
        Ok(())
    }

    /// Reports the wall-clock ceiling once `now` is at or past the run's
    /// deadline. A run with no deadline never reaches it.
    fn check_elapsed(&self, now: AgentTimestampMillis) -> Result<(), AgentBudgetExhaustion> {
        let Some(deadline) = self.deadline else {
            return Ok(());
        };
        if now.as_millis() >= deadline.as_millis() {
            // The record reports the ceiling in force and the elapsed time,
            // like every other dimension — never the absolute deadline, which
            // no consumer can compare against a configured ceiling. The
            // deadline is `started_at + limit`, so elapsed is recovered from
            // it without storing the start separately.
            let limit = self.limits.max_wall_clock_millis.unwrap_or(0);
            let elapsed = now
                .as_millis()
                .saturating_sub(deadline.as_millis())
                .saturating_add(limit);
            return Err(AgentBudgetExhaustion::new(
                AgentBudgetDimension::WallClock,
                limit,
                elapsed,
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn active_time_is_a_limit_not_a_quantity() {
        assert!(!AgentBudgetDimension::ActiveTime.is_conserved());
        assert_eq!(AgentBudgetDimension::ActiveTime.as_label(), "active-time");
        assert!(!AgentBudgetDimension::CONSERVED.contains(&AgentBudgetDimension::ActiveTime));
        assert!(!AgentBudgetDimension::WORK.contains(&AgentBudgetDimension::ActiveTime));
    }

    #[test]
    fn limits_without_an_active_limit_serialize_as_before() {
        // Written by hand from the field order and attributes at ee47f7b3.
        assert_eq!(
            serde_json::to_string(&AgentBudgetLimits::unbounded()).expect("serializes"),
            r#"{"max_wall_clock_millis":null,"max_concurrent_effects":null}"#
        );
        assert_eq!(
            serde_json::to_string(&AgentBudgetCeilings::unbounded()).expect("serializes"),
            concat!(
                r#"{"max_loop_iterations":null,"max_model_calls":null,"max_tool_calls":null,"#,
                r#""max_effects":null,"max_effect_attempts":null,"max_tokens":null,"#,
                r#""max_cost_micros":null,"max_wall_clock_millis":null,"max_concurrent_effects":null}"#
            )
        );
        let full = AgentBudgetCeilings {
            max_loop_iterations: Some(1),
            max_model_calls: Some(2),
            max_tool_calls: Some(3),
            max_effects: Some(4),
            max_effect_attempts: Some(5),
            max_tokens: Some(6),
            max_cost_micros: Some(7),
            max_wall_clock_millis: Some(8),
            max_active_millis: None,
            max_concurrent_effects: Some(9),
        };
        assert_eq!(
            serde_json::to_string(&full).expect("serializes"),
            concat!(
                r#"{"max_loop_iterations":1,"max_model_calls":2,"max_tool_calls":3,"#,
                r#""max_effects":4,"max_effect_attempts":5,"max_tokens":6,"#,
                r#""max_cost_micros":7,"max_wall_clock_millis":8,"max_concurrent_effects":9}"#
            )
        );
    }

    #[test]
    fn an_active_limit_round_trips() {
        let limits = AgentBudgetLimits {
            max_active_millis: Some(1_000),
            ..AgentBudgetLimits::unbounded()
        };
        let json = serde_json::to_string(&limits).expect("serializes");
        assert_eq!(
            serde_json::from_str::<AgentBudgetLimits>(&json).expect("decodes"),
            limits
        );
        let ceilings = AgentBudgetCeilings {
            max_active_millis: Some(1_000),
            ..AgentBudgetCeilings::unbounded()
        };
        let json = serde_json::to_string(&ceilings).expect("serializes");
        assert!(json.contains(r#""max_active_millis":1000"#));
        assert_eq!(
            serde_json::from_str::<AgentBudgetCeilings>(&json).expect("decodes"),
            ceilings
        );
    }

    #[test]
    fn narrowing_keeps_the_tighter_active_limit() {
        let with = |millis| AgentBudgetLimits {
            max_active_millis: millis,
            ..AgentBudgetLimits::unbounded()
        };
        let narrowed = |held, bound| with(held).narrowed_to(&with(bound)).max_active_millis;
        assert_eq!(narrowed(Some(1_000), None), Some(1_000));
        assert_eq!(narrowed(None, Some(500)), Some(500));
        assert_eq!(narrowed(Some(1_000), Some(500)), Some(500));
    }

    fn child(id: &str) -> AgentEscrowChildId {
        AgentEscrowChildId::new(id).expect("a valid escrow child id")
    }

    fn tokens(amount: u64) -> AgentBudgetAllocation {
        AgentBudgetAllocation {
            tokens: Some(amount),
            ..AgentBudgetAllocation::unbounded()
        }
    }

    fn consumed_tokens(amount: u64) -> AgentBudgetConsumption {
        AgentBudgetConsumption {
            tokens: amount,
            ..AgentBudgetConsumption::zero()
        }
    }

    fn ledger(amount: u64) -> AgentEscrowLedger {
        AgentEscrowLedger::new(AgentBudgetGrant::new(
            tokens(amount),
            AgentBudgetLimits::unbounded(),
        ))
    }

    #[test]
    fn widen_grows_under_the_ceiling_and_never_shrinks() {
        let mut ledger = ledger(10);
        // A widening under a roomy ceiling adds what was asked.
        let widened = ledger.widen(&tokens(5), &tokens(100));
        assert_eq!(widened.tokens, Some(15));
        assert_eq!(ledger.available(AgentBudgetDimension::Tokens), Some(15));

        // The ceiling caps the growth.
        let widened = ledger.widen(&tokens(1_000), &tokens(20));
        assert_eq!(widened.tokens, Some(20));

        // A ceiling below the current allocation shrinks nothing: children
        // were granted against the headroom already held.
        let widened = ledger.widen(&tokens(1), &tokens(5));
        assert_eq!(widened.tokens, Some(20));
    }

    #[test]
    fn widen_saturates_and_respects_unbounded() {
        // An unbounded parent stays unbounded whatever is added.
        let mut unbounded = AgentEscrowLedger::new(AgentBudgetGrant::unbounded());
        let widened = unbounded.widen(&tokens(5), &tokens(10));
        assert_eq!(widened.tokens, None);

        // A saturating add near the top of the range cannot overflow, and the
        // unbounded ceiling leaves the sum unclamped.
        let mut near_max = ledger(u64::MAX - 1);
        let widened = near_max.widen(&tokens(u64::MAX), &AgentBudgetAllocation::unbounded());
        assert_eq!(widened.tokens, Some(u64::MAX));

        // An unbounded addition adds nothing: `None` in a top-up means *no
        // additional allocation here*, never *lift this cap*. An allocation
        // that named no dimension cannot be told apart from one defaulted
        // into, so treating it as "everything" would let a partial top-up
        // silently erase every bound it did not name.
        let mut bounded = ledger(10);
        let widened = bounded.widen(
            &AgentBudgetAllocation::unbounded(),
            &AgentBudgetAllocation::unbounded(),
        );
        assert_eq!(widened.tokens, Some(10));

        // The same under a bounded ceiling: unnamed means unchanged.
        let mut bounded = ledger(10);
        let widened = bounded.widen(&AgentBudgetAllocation::unbounded(), &tokens(25));
        assert_eq!(widened.tokens, Some(10));
    }

    #[test]
    fn widen_leaves_dimensions_the_top_up_does_not_name_untouched() {
        // The goal-resume regression: a tokens-only top-up against a ledger
        // that also bounds cost must not lift the cost cap, whether the
        // definition ceiling bounds cost or not.
        let mut ledger = AgentEscrowLedger::new(AgentBudgetGrant::new(
            AgentBudgetAllocation {
                tokens: Some(50_000),
                cost_micros: Some(10_000_000),
                ..AgentBudgetAllocation::unbounded()
            },
            AgentBudgetLimits::unbounded(),
        ));
        let widened = ledger.widen(&tokens(50_000), &AgentBudgetAllocation::unbounded());
        assert_eq!(widened.tokens, Some(100_000));
        assert_eq!(
            widened.cost_micros,
            Some(10_000_000),
            "a partial top-up must not erase the caps it did not name"
        );
    }

    #[test]
    fn wall_clock_exhaustion_reports_the_ceiling_and_the_elapsed_time() {
        // Like every other dimension, the structured record carries the limit
        // in force and what was consumed against it — never the absolute
        // epoch deadline, which no consumer can compare to a configured
        // ceiling.
        let grant = AgentBudgetGrant::new(
            AgentBudgetAllocation::unbounded(),
            AgentBudgetLimits {
                max_wall_clock_millis: Some(60_000),
                max_active_millis: None,
                max_concurrent_effects: None,
            },
        );
        let started_at = AgentTimestampMillis::new(1_752_451_200_000);
        let mut budget = AgentRunBudget::allocate(grant, started_at);

        budget
            .charge_iteration(AgentTimestampMillis::new(1_752_451_200_001))
            .expect("the deadline has not passed");

        let exhaustion = budget
            .charge_iteration(AgentTimestampMillis::new(1_752_451_260_001))
            .expect_err("the deadline has passed");
        assert_eq!(exhaustion.dimension, AgentBudgetDimension::WallClock);
        assert_eq!(exhaustion.limit, 60_000);
        assert_eq!(exhaustion.consumed, 60_001);
    }

    #[test]
    fn a_child_can_never_be_granted_more_than_its_parent_can_afford() {
        let mut ledger = ledger(100);

        let first = ledger
            .open_child(child("run-a"), &tokens(80))
            .expect("the parent can afford it");
        assert_eq!(first.tokens, Some(80));

        // The request is not the grant: the parent narrows it to what it still
        // holds rather than widening itself to serve it.
        let second = ledger
            .open_child(child("run-b"), &tokens(80))
            .expect("a partial grant is still a grant");
        assert_eq!(second.tokens, Some(20));
        assert_eq!(ledger.available(AgentBudgetDimension::Tokens), Some(0));
    }

    #[test]
    fn an_unbounded_request_is_bounded_by_a_bounded_parent() {
        let mut ledger = ledger(100);
        let granted = ledger
            .open_child(child("run-a"), &AgentBudgetAllocation::unbounded())
            .expect("the parent grants what it holds");
        assert_eq!(granted.tokens, Some(100));
    }

    #[test]
    fn replaying_an_allocation_never_debits_the_parent_twice() {
        // Scenario 61's allocation half, at the ledger: the child's identity is
        // the deduplication key, so a re-driven allocation returns the original
        // grant rather than debiting again.
        let mut ledger = ledger(100);
        let first = ledger
            .open_child(child("run-a"), &tokens(60))
            .expect("the first grant");
        let replay = ledger
            .open_child(child("run-a"), &tokens(60))
            .expect("the replayed grant");

        assert_eq!(first, replay);
        assert_eq!(ledger.available(AgentBudgetDimension::Tokens), Some(40));
    }

    #[test]
    fn replaying_a_settlement_or_a_return_never_credits_the_parent_twice() {
        let mut ledger = ledger(100);
        ledger
            .open_child(child("run-a"), &tokens(60))
            .expect("the grant");

        for _ in 0..3 {
            let settled = ledger
                .settle_child(&child("run-a"), &consumed_tokens(25))
                .expect("the settlement");
            assert_eq!(settled.tokens, 25);
        }
        // Settlement counts consumption without releasing escrow: 100 - 25
        // consumed - 60 still outstanding.
        assert_eq!(ledger.available(AgentBudgetDimension::Tokens), Some(15));

        let released = ledger.return_child(&child("run-a")).expect("the return");
        assert_eq!(released.tokens, Some(35));
        assert_eq!(ledger.available(AgentBudgetDimension::Tokens), Some(75));

        // The escrow is closed. A replay that outlived both the journal window
        // and the record fails closed rather than crediting a second time.
        let replay = ledger
            .return_child(&child("run-a"))
            .expect_err("the escrow is closed");
        assert_eq!(replay.code(), "escrow-child-unknown");
        assert_eq!(ledger.available(AgentBudgetDimension::Tokens), Some(75));
    }

    #[test]
    fn a_return_before_a_settlement_is_refused() {
        // The ordering rule of the module documentation: releasing an
        // allocation before knowing what of it was spent would hand back
        // headroom that was already burned.
        let mut ledger = ledger(100);
        ledger
            .open_child(child("run-a"), &tokens(60))
            .expect("the grant");

        let refusal = ledger
            .return_child(&child("run-a"))
            .expect_err("nothing is known about what the child spent");
        assert_eq!(refusal.code(), "escrow-child-not-settled");
        assert_eq!(ledger.available(AgentBudgetDimension::Tokens), Some(40));
    }

    #[test]
    fn a_replayed_top_up_returns_its_original_grant_and_an_older_one_is_refused() {
        let mut ledger = ledger(100);
        ledger
            .open_child(child("run-a"), &tokens(40))
            .expect("the grant");

        let first = ledger
            .top_up_child(&child("run-a"), 1, &tokens(30))
            .expect("the top-up");
        assert_eq!(first.tokens, Some(30));

        let replay = ledger
            .top_up_child(&child("run-a"), 1, &tokens(30))
            .expect("the replayed top-up");
        assert_eq!(replay, first);
        assert_eq!(
            ledger
                .child(&child("run-a"))
                .expect("the escrow")
                .allocated()
                .tokens,
            Some(70)
        );

        let stale = ledger
            .top_up_child(&child("run-a"), 0, &tokens(30))
            .expect_err("an older sequence is refused");
        assert_eq!(stale.code(), "escrow-top-up-stale");
    }

    #[test]
    fn a_parent_with_nothing_left_grants_nothing_rather_than_widening_itself() {
        let mut ledger = ledger(40);
        ledger
            .open_child(child("run-a"), &tokens(40))
            .expect("the grant");

        let granted = ledger
            .top_up_child(&child("run-a"), 1, &tokens(30))
            .expect("a zero grant is an answer");
        assert_eq!(granted.tokens, Some(0));
    }

    #[test]
    fn over_consumption_is_recorded_and_saturates_the_parents_headroom() {
        // A final turn can bill past the allocation that admitted it. The
        // overspend is a fact, so the ledger records it rather than denying a
        // bill that has already been paid.
        let mut ledger = ledger(100);
        ledger
            .open_child(child("run-a"), &tokens(60))
            .expect("the grant");
        ledger
            .settle_child(&child("run-a"), &consumed_tokens(75))
            .expect("the settlement");
        ledger.return_child(&child("run-a")).expect("the return");

        assert_eq!(ledger.consumed().tokens, 75);
        assert_eq!(ledger.available(AgentBudgetDimension::Tokens), Some(25));
    }

    #[test]
    fn an_attempt_reservation_is_released_by_what_the_attempts_did_not_use() {
        let grant = AgentBudgetGrant::new(
            AgentBudgetAllocation {
                effect_attempts: Some(4),
                ..AgentBudgetAllocation::unbounded()
            },
            AgentBudgetLimits::unbounded(),
        );
        let now = AgentTimestampMillis::new(1_752_451_200_000);
        let mut budget = AgentRunBudget::allocate(grant, now);

        budget
            .reserve_tool_turn(1, 3, 0, now)
            .expect("three of four attempts");
        // The reservation is spoken for: a second effect wanting three attempts
        // cannot have the one attempt that is left.
        let exhaustion = budget
            .reserve_tool_turn(1, 3, 0, now)
            .expect_err("only one attempt is unreserved");
        assert_eq!(exhaustion.dimension, AgentBudgetDimension::EffectAttempts);

        budget.settle_effect(3, 1);
        assert_eq!(budget.consumption().effect_attempts, 1);
        assert_eq!(budget.reserved_attempts(), 0);
        // Two of the three reserved attempts went unused and are the run's
        // again.
        budget
            .reserve_tool_turn(1, 3, 0, now)
            .expect("the released attempts are spendable");
    }

    #[test]
    fn a_redispatch_reservation_is_checked_against_what_is_spoken_for() {
        // The redispatch half of the reservation discipline: a reconciliation
        // that authorizes a new generation reserves its attempt bound against
        // what is already consumed *and* reserved, exactly as a turn's
        // reservation is.
        let grant = AgentBudgetGrant::new(
            AgentBudgetAllocation {
                effect_attempts: Some(3),
                ..AgentBudgetAllocation::unbounded()
            },
            AgentBudgetLimits::unbounded(),
        );
        let now = AgentTimestampMillis::new(1_752_451_200_000);
        let mut budget = AgentRunBudget::allocate(grant, now);

        budget
            .reserve_tool_turn(1, 2, 0, now)
            .expect("two of three attempts");
        budget.reserve_attempts(1, 0).expect("the third is free");
        let exhaustion = budget
            .reserve_attempts(1, 0)
            .expect_err("everything is spoken for");
        assert_eq!(exhaustion.dimension, AgentBudgetDimension::EffectAttempts);
        assert_eq!(budget.reserved_attempts(), 3);
    }

    #[test]
    fn an_indeterminate_attempt_still_consumes_its_attempt_budget() {
        // Scenario 52's second clause: ambiguity does not make an attempt free.
        let grant = AgentBudgetGrant::new(
            AgentBudgetAllocation {
                effect_attempts: Some(1),
                ..AgentBudgetAllocation::unbounded()
            },
            AgentBudgetLimits::unbounded(),
        );
        let now = AgentTimestampMillis::new(1_752_451_200_000);
        let mut budget = AgentRunBudget::allocate(grant, now);

        budget
            .reserve_tool_turn(1, 1, 0, now)
            .expect("the only attempt");
        // The attempt reached durable `Started` and its outcome is unknown. It
        // is settled exactly as a known one would be.
        budget.settle_effect(1, 1);

        assert_eq!(budget.consumption().effect_attempts, 1);
        let exhaustion = budget
            .reserve_tool_turn(1, 1, 0, now)
            .expect_err("the attempt budget is spent");
        assert_eq!(exhaustion.dimension, AgentBudgetDimension::EffectAttempts);
    }

    #[test]
    fn a_reservation_ignores_the_level_and_refuses_only_a_limit_of_zero() {
        let limited = |limit: u32| {
            AgentBudgetGrant::new(
                AgentBudgetAllocation::unbounded(),
                AgentBudgetLimits {
                    max_wall_clock_millis: None,
                    max_active_millis: None,
                    max_concurrent_effects: Some(limit),
                },
            )
        };
        let now = AgentTimestampMillis::new(1_752_451_200_000);

        // The send step keeps the level, so three turns under a limit of two
        // all reserve, and each is charged its tool call.
        let mut budget = AgentRunBudget::allocate(limited(2), now);
        for turn in 1..=3 {
            budget
                .reserve_tool_turn(1, 1, 0, now)
                .unwrap_or_else(|exhaustion| panic!("turn {turn} reserves: {exhaustion}"));
        }
        assert_eq!(budget.consumption().tool_calls, 3);

        // No slot ever frees under a limit of zero, so the first turn is
        // refused, and nothing is charged.
        let mut budget = AgentRunBudget::allocate(limited(0), now);
        let exhaustion = budget
            .reserve_model_turn(1, 0, now)
            .expect_err("a limit of zero refuses");
        assert_eq!(
            exhaustion,
            AgentBudgetExhaustion::new(AgentBudgetDimension::ConcurrentEffects, 0, 0)
        );
        assert_eq!(budget.consumption(), AgentBudgetConsumption::default());
        assert_eq!(budget.reserved_attempts(), 0);
    }

    #[test]
    fn a_top_up_resumes_a_run_where_its_exhaustion_parked_it() {
        let grant = AgentBudgetGrant::new(
            AgentBudgetAllocation {
                model_calls: Some(1),
                ..AgentBudgetAllocation::unbounded()
            },
            AgentBudgetLimits::unbounded(),
        );
        let now = AgentTimestampMillis::new(1_752_451_200_000);
        let mut budget = AgentRunBudget::allocate(grant, now);

        budget.charge_model_call(now).expect("the only call");
        let exhaustion = budget
            .charge_model_call(now)
            .expect_err("the model-call budget is spent");
        assert_eq!(exhaustion.dimension, AgentBudgetDimension::ModelCalls);

        budget.credit(
            &AgentBudgetAllocation {
                model_calls: Some(2),
                ..AgentBudgetAllocation::nothing()
            },
            1,
        );
        assert_eq!(budget.top_ups(), 1);
        // Nothing already consumed is forgotten: the top-up resumes the run
        // where its exhaustion parked it rather than starting its ledger over.
        assert_eq!(budget.consumption().model_calls, 1);
        budget.charge_model_call(now).expect("the topped-up call");
    }

    #[test]
    fn a_runs_return_carries_what_it_held_and_did_not_spend() {
        let grant = AgentBudgetGrant::new(tokens(100), AgentBudgetLimits::unbounded());
        let now = AgentTimestampMillis::new(1_752_451_200_000);
        let mut budget = AgentRunBudget::allocate(grant, now);

        budget.record_usage(AgentModelUsage {
            input_tokens: 30,
            output_tokens: 10,
            cost_micros: 0,
            ..Default::default()
        });

        assert_eq!(budget.consumption().tokens, 40);
        assert_eq!(budget.unused().tokens, Some(60));
    }

    /// A run under a ceiling of `limit` effect attempts and no other.
    fn attempts(limit: u64) -> AgentRunBudget {
        AgentRunBudget::allocate(
            AgentBudgetGrant::new(
                AgentBudgetAllocation {
                    effect_attempts: Some(limit),
                    ..AgentBudgetAllocation::unbounded()
                },
                AgentBudgetLimits::unbounded(),
            ),
            AgentTimestampMillis::new(1_752_451_200_000),
        )
    }

    fn out_of_attempts(limit: u64, consumed: u64) -> AgentBudgetExhaustion {
        AgentBudgetExhaustion::new(AgentBudgetDimension::EffectAttempts, limit, consumed)
    }

    #[test]
    fn uncounted_attempts_are_left_out_of_the_check_and_the_consumption() {
        let mut budget = attempts(4);
        budget.reserve_attempts(1, 0).expect("one of four attempts");
        budget.settle_effect(1, 1);
        // A memory promotion, say, that made all three of its attempts.
        budget.hold_attempts(3);
        budget.settle_uncounted_effect(3, 3);

        assert_eq!(budget.consumption().effect_attempts, 1);
        assert_eq!(budget.uncounted_attempts(), 3);
        assert_eq!(budget.reserved_attempts(), 0);
        // The agent has made one attempt of its own, so three more fit.
        budget
            .reserve_attempts(3, 0)
            .expect("one made and three reserved is four");
        assert_eq!(
            budget.reserve_attempts(1, 0),
            Err(out_of_attempts(4, 4)),
            "the exhaustion reports the agent's own attempts"
        );
    }

    #[test]
    fn attempts_held_by_uncounted_calls_are_left_out_of_the_check() {
        let mut budget = attempts(2);
        budget.hold_attempts(5);
        budget
            .reserve_attempts(2, 5)
            .expect("the five held are not the agent's");
        assert_eq!(budget.reserved_attempts(), 7);
        assert_eq!(budget.reserve_attempts(1, 5), Err(out_of_attempts(2, 2)));
    }

    #[test]
    fn each_subtraction_comes_off_its_own_total() {
        // A held figure larger than what is reserved removes nothing the
        // agent has made.
        let mut made = attempts(3);
        made.reserve_attempts(2, 0).expect("two of three attempts");
        made.settle_effect(2, 2);
        assert_eq!(made.reserved_attempts(), 0);
        assert_eq!(made.reserve_attempts(2, 50), Err(out_of_attempts(3, 2)));

        // A counter larger than what was made removes nothing the agent holds
        // reserved.
        let mut reserved = attempts(3);
        reserved
            .reserve_attempts(2, 0)
            .expect("two of three attempts");
        let mut reserved = reserved.with_uncounted_attempts(50);
        assert_eq!(reserved.consumption().effect_attempts, 0);
        assert_eq!(reserved.reserve_attempts(2, 0), Err(out_of_attempts(3, 2)));

        // Both at their widest saturate at nothing of the agent's own, and
        // nothing panics.
        let mut widest = reserved.with_uncounted_attempts(u64::MAX);
        assert_eq!(widest.consumption().effect_attempts, 0);
        widest
            .reserve_attempts(2, u64::MAX)
            .expect("the agent's own figure is zero");
        assert_eq!(widest.reserved_attempts(), 4);
    }

    #[test]
    fn a_record_without_the_counter_counts_those_attempts_again() {
        // An older build that rewrites the record drops the counter it does
        // not know. The attempts it counted are then the agent's again: the
        // safe direction.
        let mut budget = attempts(10);
        budget.reserve_attempts(1, 0).expect("one attempt");
        budget.settle_effect(1, 1);
        budget.hold_attempts(3);
        budget.settle_uncounted_effect(3, 3);
        assert_eq!(budget.uncounted_attempts(), 3);

        let mut value = serde_json::to_value(budget).expect("the budget serializes");
        let removed = value
            .as_object_mut()
            .expect("the budget is an object")
            .remove("uncounted_attempts");
        assert_eq!(removed, Some(serde_json::json!(3)));
        let mut older: AgentRunBudget = serde_json::from_value(value).expect("the record decodes");

        assert_eq!(older.uncounted_attempts(), 0);
        assert_eq!(
            older.consumption().effect_attempts,
            budget.consumption().effect_attempts + 3
        );

        // Nine more attempts fit beside the agent's one, and not beside the
        // four it has once the counter is gone.
        budget
            .reserve_attempts(9, 0)
            .expect("one made and nine reserved is ten");
        assert_eq!(
            older.reserve_attempts(9, 0),
            Err(out_of_attempts(10, 4)),
            "the check counts the dropped counter's attempts again"
        );
    }

    #[test]
    fn a_budget_with_no_uncounted_attempts_serializes_as_before() {
        let mut budget = attempts(4);
        budget.reserve_attempts(1, 0).expect("one attempt");
        budget.settle_effect(1, 1);
        // An uncounted call that made no attempt adds nothing to the counter.
        budget.hold_attempts(3);
        budget.settle_uncounted_effect(3, 0);

        for budget in [attempts(4), budget] {
            let value = serde_json::to_value(budget).expect("the budget serializes");
            assert!(
                !value
                    .as_object()
                    .expect("the budget is an object")
                    .contains_key("uncounted_attempts"),
                "{value}"
            );
        }
    }

    fn at(millis: u64) -> AgentTimestampMillis {
        AgentTimestampMillis::new(millis)
    }

    /// A run under an active limit of `limit` and no other ceiling,
    /// allocated at `started_at`.
    fn active(limit: u64, started_at: u64) -> AgentRunBudget {
        AgentRunBudget::allocate(
            AgentBudgetGrant::new(
                AgentBudgetAllocation::unbounded(),
                AgentBudgetLimits {
                    max_active_millis: Some(limit),
                    ..AgentBudgetLimits::unbounded()
                },
            ),
            at(started_at),
        )
    }

    #[test]
    fn a_running_clock_counts_and_a_stopped_one_does_not() {
        let mut budget = active(1_000, 0);
        assert_eq!(budget.active_millis(at(0)), Some(0));
        assert!(!budget.active_clock_stopped(), "the clock starts running");

        // Running from 0 to 400, then stopped: nothing after 400 counts.
        budget.count_active(at(400), true);
        assert!(budget.active_clock_stopped());
        assert_eq!(budget.active_millis(at(5_000)), Some(400));

        // Stopped from 400 to 5,000, then running again.
        budget.count_active(at(5_000), false);
        assert!(!budget.active_clock_stopped());
        assert_eq!(budget.active_millis(at(5_000)), Some(400));
        assert_eq!(budget.active_millis(at(5_600)), Some(1_000));
    }

    #[test]
    fn a_clock_that_steps_back_adds_nothing() {
        let mut budget = active(10_000, 0);
        budget.count_active(at(1_000), false);
        assert_eq!(budget.active_millis(at(1_000)), Some(1_000));

        // A pod whose clock reads earlier counts nothing, never takes time
        // off, and leaves the last count where it was.
        budget.count_active(at(900), false);
        assert_eq!(budget.active_millis(at(900)), Some(1_000));
        assert_eq!(budget.active_millis(at(800)), Some(1_000));
        assert_eq!(
            clock_counted_at(&budget),
            1_000,
            "the last count never moves back"
        );

        // So the next count, on a pod whose clock reads later, adds only the
        // stretch since 1,000, and the difference between the two clocks is
        // not counted.
        budget.count_active(at(1_100), false);
        assert_eq!(clock_counted_at(&budget), 1_100);
        assert_eq!(
            budget.active_millis(at(1_100)),
            Some(1_100),
            "exactly 100 more"
        );
    }

    /// The other direction: a write stamped by a pod whose clock reads far
    /// ahead, while the clock runs, counts the whole jump as active time at
    /// once. The next check on a pod with a correct clock can end the run on
    /// active time early, and writes from such pods add nothing until real
    /// time reaches that stamp.
    #[test]
    fn a_clock_that_jumps_ahead_counts_the_jump_at_once() {
        let mut budget = active(10_000, 0);
        budget.count_active(at(1_000), false);

        budget.count_active(at(20_000), false);
        assert_eq!(
            budget.active_millis(at(20_000)),
            Some(20_000),
            "the jump is counted at once"
        );
        assert_eq!(
            budget
                .check_time(at(1_100))
                .map_err(|exhaustion| exhaustion.dimension),
            Err(AgentBudgetDimension::ActiveTime),
            "a pod with a correct clock finds the run over its limit"
        );

        budget.count_active(at(1_200), false);
        assert_eq!(clock_counted_at(&budget), 20_000);
        assert_eq!(
            budget.active_millis(at(1_200)),
            Some(20_000),
            "a write from a correct clock adds nothing"
        );
        assert_eq!(
            budget.active_millis(at(20_500)),
            Some(20_500),
            "time counts again once real time passes the stamp"
        );
    }

    #[test]
    fn a_budget_without_the_active_limit_has_no_clock() {
        let mut budget = attempts(4);
        assert_eq!(budget.active_millis(at(u64::MAX)), None);
        assert!(!budget.active_clock_stopped());
        assert_eq!(budget.active_end(), None);
        assert_eq!(budget.time_limit_at(), None);
        let before = budget;
        budget.count_active(at(u64::MAX), true);
        assert_eq!(budget, before, "a count without the limit does nothing");
        assert_eq!(budget.check_time(at(u64::MAX)), Ok(()));
    }

    /// The three states of a clock under a limit of 1,000: running with 400
    /// used at 400, stopped with 400 used at 400, and stopped with 1,100 used
    /// at 2,000.
    fn clock_states() -> [(&'static str, AgentRunBudget); 3] {
        let mut running = active(1_000, 0);
        running.count_active(at(400), false);
        let mut stopped = active(1_000, 0);
        stopped.count_active(at(400), true);
        let mut over = active(1_000, 900);
        over.count_active(at(2_000), true);
        [
            ("running", running),
            ("stopped and under", stopped),
            ("stopped and over", over),
        ]
    }

    #[test]
    fn the_active_end_while_running_stopped_and_over() {
        let [(_, running), (_, stopped), (_, over)] = clock_states();
        assert_eq!(running.active_millis(at(400)), Some(400));
        assert_eq!(running.active_end(), Some(at(1_000)));
        assert_eq!(stopped.active_end(), None, "a stopped clock has time left");
        // Stopped past the limit: the end is the instant it crossed it.
        assert_eq!(over.active_millis(at(2_000)), Some(1_100));
        assert_eq!(over.active_end(), Some(at(1_900)));

        for (state, budget) in clock_states() {
            assert_eq!(
                budget.time_limit_at(),
                budget.active_end(),
                "{state}: no elapsed limit, so the active end is the time limit"
            );
        }
    }

    #[test]
    fn a_stopped_clock_keeps_the_instant_it_crossed_its_limit() {
        // Running from 0 under a limit of 1,000, the clock crosses it at
        // 1,000, and a write at 1,300 stops it.
        let mut budget = active(1_000, 0);
        budget.count_active(at(1_300), true);
        assert_eq!(budget.active_end(), Some(at(1_000)));

        // Two more writes while it stands still change nothing.
        for write in [5_000, 9_000] {
            budget.count_active(at(write), true);
            assert_eq!(
                budget.active_end(),
                Some(at(1_000)),
                "after a write at {write}: still the instant it crossed the limit"
            );
            assert_eq!(budget.time_limit_at(), Some(at(1_000)));
            assert_eq!(budget.active_millis(at(write)), Some(1_300));
            assert_eq!(
                clock_counted_at(&budget),
                1_300,
                "after a write at {write}: the last count stays where the clock stopped"
            );
        }
    }

    /// Both limits under an active limit of 1,000 and an elapsed limit of
    /// `elapsed`, allocated at 0, with the clock run to 400.
    fn both_limits(elapsed: u64) -> AgentRunBudget {
        let mut budget = AgentRunBudget::allocate(
            AgentBudgetGrant::new(
                AgentBudgetAllocation::unbounded(),
                AgentBudgetLimits {
                    max_wall_clock_millis: Some(elapsed),
                    max_active_millis: Some(1_000),
                    ..AgentBudgetLimits::unbounded()
                },
            ),
            at(0),
        );
        budget.count_active(at(400), false);
        budget
    }

    #[test]
    fn check_time_and_time_limit_at_agree() {
        let deadline_first = both_limits(700);
        let active_end_first = both_limits(5_000);
        // Running past its limit, which it crossed at 1,000.
        let mut running_over = active(1_000, 0);
        running_over.count_active(at(1_500), false);
        // Under the widest limit, after standing still from 400 to 1,000:
        // its end would fall 600 past the last instant a timestamp holds.
        let mut endless = active(u64::MAX, 0);
        endless.count_active(at(400), true);
        endless.count_active(at(1_000), false);

        let mut states = clock_states().to_vec();
        states.extend([
            ("both limits, the deadline first", deadline_first),
            ("both limits, the active end first", active_end_first),
            ("running and over", running_over),
            ("an end past the last instant", endless),
        ]);
        for (state, budget) in states {
            let counted_at = clock_counted_at(&budget);
            let end = budget.time_limit_at();
            let mut instants = vec![counted_at, counted_at + 1_000_000, u64::MAX];
            if let Some(end) = end {
                let end = end.as_millis();
                instants.extend([end.saturating_sub(1), end, end.saturating_add(1)]);
            }
            for now in instants.into_iter().filter(|now| *now >= counted_at) {
                assert_eq!(
                    budget.check_time(at(now)).is_err(),
                    end.is_some_and(|end| end <= at(now)),
                    "{state} at {now}: the check and the reported end disagree"
                );
            }
        }

        assert_eq!(
            deadline_first.time_limit_at(),
            Some(at(700)),
            "the deadline, before the active end"
        );
        assert_eq!(
            active_end_first.time_limit_at(),
            Some(at(1_000)),
            "the active end, before the deadline"
        );
        assert_eq!(
            running_over.time_limit_at(),
            Some(at(1_000)),
            "the instant it crossed the limit"
        );
        assert_eq!(endless.time_limit_at(), None, "no end it can reach");
    }

    /// When the clock of `budget` was last counted.
    fn clock_counted_at(budget: &AgentRunBudget) -> u64 {
        budget
            .active
            .expect("the budget carries an active clock")
            .counted_at
            .as_millis()
    }

    #[test]
    fn the_elapsed_limit_is_checked_before_the_active_one() {
        let budget = AgentRunBudget::allocate(
            AgentBudgetGrant::new(
                AgentBudgetAllocation::unbounded(),
                AgentBudgetLimits {
                    max_wall_clock_millis: Some(1_000),
                    max_active_millis: Some(1_000),
                    ..AgentBudgetLimits::unbounded()
                },
            ),
            at(0),
        );
        let exhaustion = budget
            .check_time(at(2_000))
            .expect_err("both limits are crossed");
        assert_eq!(exhaustion.dimension, AgentBudgetDimension::WallClock);
    }

    #[test]
    fn active_exhaustion_reports_the_limit_and_the_time_used() {
        let mut budget = active(1_000, 0);
        assert_eq!(budget.check_time(at(999)), Ok(()));
        let crossed = AgentBudgetExhaustion::new(AgentBudgetDimension::ActiveTime, 1_000, 1_000);
        assert_eq!(budget.check_time(at(1_000)), Err(crossed));
        // The turn charges check it.
        assert_eq!(budget.charge_iteration(at(1_000)), Err(crossed));
        assert_eq!(budget.reserve_model_turn(1, 0, at(1_000)), Err(crossed));
        assert_eq!(budget.reserve_tool_turn(1, 1, 0, at(1_000)), Err(crossed));
        assert_eq!(budget.exhaustion(at(1_000)), Some(crossed));
    }

    #[test]
    fn a_budget_without_the_active_limit_serializes_as_before() {
        let grant = AgentBudgetGrant::new(
            AgentBudgetAllocation {
                model_calls: Some(5),
                tokens: Some(100),
                ..AgentBudgetAllocation::unbounded()
            },
            AgentBudgetLimits {
                max_wall_clock_millis: Some(60_000),
                max_active_millis: None,
                max_concurrent_effects: Some(2),
            },
        );
        let now = at(1_752_451_200_000);
        let mut budget = AgentRunBudget::allocate(grant, now);
        budget
            .reserve_model_turn(3, 0, now)
            .expect("the turn is affordable");
        budget.record_usage(AgentModelUsage {
            input_tokens: 30,
            output_tokens: 10,
            cost_micros: 7,
            ..Default::default()
        });
        budget.settle_effect(3, 1);
        budget.count_active(at(1_752_451_201_000), true);

        // Written by hand from the field order and attributes at ee47f7b3.
        assert_eq!(
            serde_json::to_string(&budget).expect("serializes"),
            concat!(
                r#"{"allocation":{"loop_iterations":null,"model_calls":5,"tool_calls":null,"#,
                r#""effects":null,"effect_attempts":null,"tokens":100,"cost_micros":null,"#,
                r#""descendants":null},"#,
                r#""limits":{"max_wall_clock_millis":60000,"max_concurrent_effects":2},"#,
                r#""consumed":{"loop_iterations":1,"model_calls":1,"tool_calls":0,"effects":1,"#,
                r#""effect_attempts":1,"tokens":40,"cost_micros":7,"descendants":0},"#,
                r#""reserved_attempts":0,"top_ups":0,"deadline":1752451260000}"#
            )
        );
    }

    #[test]
    fn a_budget_with_the_active_limit_round_trips_its_clock() {
        let mut budget = active(1_000, 0);
        budget.count_active(at(400), true);
        let value = serde_json::to_value(budget).expect("serializes");
        assert_eq!(
            value["limits"]["max_active_millis"],
            serde_json::json!(1_000)
        );
        assert_eq!(
            value["active"],
            serde_json::json!({ "used_millis": 400, "counted_at": 400, "stopped": true })
        );
        let decoded: AgentRunBudget = serde_json::from_value(value).expect("decodes");
        assert_eq!(decoded, budget);
    }

    /// A child's cap records whose figure it is only where that is not the
    /// agent's alone, and only in a dimension the cap bounds; a replay changes
    /// nothing; and an escrow written without the record reads as the
    /// agent's everywhere (issue #305).
    #[test]
    fn an_attributed_cap_keeps_only_the_binders_that_are_not_the_agents_alone() {
        let mut ledger = AgentEscrowLedger::new(AgentBudgetGrant::new(
            AgentBudgetAllocation::unbounded(),
            AgentBudgetLimits::unbounded(),
        ));
        let child = AgentEscrowChildId::new("run-1").expect("a valid child id");
        let cap = AgentBudgetAllocation {
            tool_calls: Some(3),
            cost_micros: Some(5),
            ..AgentBudgetAllocation::unbounded()
        };
        ledger
            .open_child_with_attributed_cap(
                child.clone(),
                &AgentBudgetAllocation::unbounded(),
                Some(cap),
                BTreeMap::from([
                    (
                        AgentBudgetDimension::ToolCalls,
                        AgentRunCapBinder::Deployment,
                    ),
                    (AgentBudgetDimension::Cost, AgentRunCapBinder::Agent),
                    (AgentBudgetDimension::Tokens, AgentRunCapBinder::Both),
                ]),
            )
            .expect("opening never errors");
        let escrow = ledger.child(&child).expect("held");
        assert_eq!(
            escrow.cap_bound_by(AgentBudgetDimension::ToolCalls),
            AgentRunCapBinder::Deployment
        );
        assert_eq!(
            escrow.cap_bound_by(AgentBudgetDimension::Cost),
            AgentRunCapBinder::Agent
        );
        assert_eq!(
            escrow.cap_bound_by(AgentBudgetDimension::Tokens),
            AgentRunCapBinder::Agent,
            "the cap does not bound tokens"
        );
        let mut json = serde_json::to_value(&ledger).expect("encodes");
        assert_eq!(
            json["outstanding"]["run-1"]["cap_bound_by"],
            serde_json::json!({ "tool-calls": "deployment" })
        );
        assert_eq!(
            ledger.schema_version,
            CURRENT_AGENT_ESCROW_LEDGER_SCHEMA_VERSION
        );

        let replayed = ledger.clone();
        ledger
            .open_child_with_attributed_cap(
                child.clone(),
                &AgentBudgetAllocation::unbounded(),
                Some(cap),
                BTreeMap::from([(AgentBudgetDimension::ToolCalls, AgentRunCapBinder::Both)]),
            )
            .expect("a replay answers");
        assert_eq!(ledger, replayed, "a replay changes nothing");

        json["outstanding"]["run-1"]
            .as_object_mut()
            .expect("an object")
            .remove("cap_bound_by");
        let older: AgentEscrowLedger = serde_json::from_value(json).expect("decodes");
        let escrow = older.child(&child).expect("held");
        assert_eq!(escrow.cap(), Some(&cap), "the cap itself is kept");
        assert_eq!(
            escrow.cap_bound_by(AgentBudgetDimension::ToolCalls),
            AgentRunCapBinder::Agent
        );

        let mut uncapped = AgentEscrowLedger::new(AgentBudgetGrant::new(
            AgentBudgetAllocation::unbounded(),
            AgentBudgetLimits::unbounded(),
        ));
        uncapped
            .open_child_with_attributed_cap(
                child.clone(),
                &AgentBudgetAllocation::unbounded(),
                None,
                BTreeMap::from([(
                    AgentBudgetDimension::ToolCalls,
                    AgentRunCapBinder::Deployment,
                )]),
            )
            .expect("opening never errors");
        let json = serde_json::to_value(&uncapped).expect("encodes");
        assert!(json["outstanding"]["run-1"].get("cap_bound_by").is_none());
        assert_eq!(
            uncapped.schema_version, INITIAL_AGENT_ESCROW_LEDGER_SCHEMA_VERSION,
            "binders without a cap stamp nothing"
        );
    }
}
