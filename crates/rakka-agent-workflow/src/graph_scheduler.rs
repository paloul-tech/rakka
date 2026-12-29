//! Deterministic compiled graph scheduler core.
//!
//! The scheduler is intentionally side-effect free in this slice. It evaluates
//! a compiled plan against durable graph state and returns updated state for
//! the caller to persist before any node work is executed.
//!
//! Two transitions serve the reconciliation park:
//! [`AgentGraphScheduler::park_waiting_node`] moves a waiting node onto a
//! person (`Waiting` on `Reconciliation`, cause recorded) and
//! [`AgentGraphScheduler::resume_parked_node`] moves it back to `Running` on
//! its next effect generation. Both stamp the state
//! [`INITIAL_AGENT_GRAPH_STATE_SCHEMA_VERSION`] (2), raising a lower version
//! and never lowering a higher one. Only
//! [`AgentGraphScheduler::resume_parked_iteration`], which resumes a parked
//! iterator with an effect body, stamps
//! [`CURRENT_AGENT_GRAPH_STATE_SCHEMA_VERSION`] (3). Abandoning a parked node
//! is the ordinary `fail_waiting_node` on `Reconciliation`, and abandoning a
//! parked iteration is [`AgentGraphScheduler::fail_iterator_iteration`].

use std::collections::{BTreeMap, BTreeSet};
use std::error::Error;
use std::fmt::{self, Display, Formatter};

use crate::graph_state::bounded_node_error_code;
use crate::{
    validate_compiled_execution_plan, AgentCompiledEdgeId, AgentCompiledEdgeMergeBehavior,
    AgentCompiledExecutionPlan, AgentCompiledNodeId, AgentCompiledNodeKind, AgentCompiledPlanEdge,
    AgentCompiledPlanNode, AgentCompiledPortDirection, AgentCompiledPortId,
    AgentGraphLoopInstanceState, AgentGraphNodeState, AgentGraphNodeStatus, AgentGraphRunState,
    AgentGraphStateSchemaVersion, AgentGraphTerminalStatus, AgentGraphWaitReason,
    AgentTimestampMillis, ArtifactRef, CURRENT_AGENT_GRAPH_STATE_SCHEMA_VERSION,
    INITIAL_AGENT_GRAPH_STATE_SCHEMA_VERSION,
};

/// Result type for graph scheduler operations.
pub type AgentGraphSchedulerResult<T> = Result<T, AgentGraphSchedulerError>;

/// Stable graph scheduler error.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AgentGraphSchedulerError {
    /// Compiled plan validation failed before scheduling.
    InvalidCompiledPlan {
        /// Stable compiled-plan validation code.
        validation_code: &'static str,
        /// Bounded diagnostic reason.
        reason: String,
    },
    /// Durable graph state does not match the compiled plan.
    PlanStateMismatch {
        /// Mismatched field.
        field: &'static str,
        /// Bounded diagnostic reason.
        reason: String,
    },
    /// Durable graph state is missing a node from the compiled plan.
    MissingNodeState {
        /// Missing node id.
        node_id: AgentCompiledNodeId,
    },
    /// A caller referenced a node not present in the compiled plan.
    UnknownNode {
        /// Unknown node id.
        node_id: AgentCompiledNodeId,
    },
    /// A node transition was not valid from the current durable status.
    InvalidNodeTransition {
        /// Node id.
        node_id: AgentCompiledNodeId,
        /// Current durable status.
        from: AgentGraphNodeStatus,
        /// Requested durable status.
        to: AgentGraphNodeStatus,
    },
    /// A branch node was completed without a valid branch selection.
    InvalidBranchSelection {
        /// Branch node id.
        node_id: AgentCompiledNodeId,
        /// Bounded diagnostic reason.
        reason: String,
    },
    /// An iterator node transition or iteration request was invalid.
    InvalidIteratorTransition {
        /// Iterator node id.
        node_id: AgentCompiledNodeId,
        /// Bounded diagnostic reason.
        reason: String,
    },
    /// Scheduler was asked to mutate a terminal graph.
    TerminalGraph {
        /// Terminal graph status.
        status: AgentGraphTerminalStatus,
    },
    /// A node was parked for reconciliation, or abandoned from it, without a
    /// cause code.
    EmptyCauseCode {
        /// Node id.
        node_id: AgentCompiledNodeId,
    },
    /// A graph node's inputs were refused: a port it does not declare as an
    /// input, a node that has already ended, or a different or new ref on a
    /// waiting node, whose inputs are locked (issue #71 item 5).
    InvalidNodeInputs {
        /// Node id.
        node_id: AgentCompiledNodeId,
        /// Bounded diagnostic reason.
        reason: String,
    },
    /// Durable graph state was written by a newer schema than this binary supports.
    UnsupportedSchemaVersion {
        /// Schema version found on the durable graph state.
        found: AgentGraphStateSchemaVersion,
        /// Newest schema version this binary reads.
        supported: AgentGraphStateSchemaVersion,
    },
}

impl AgentGraphSchedulerError {
    /// Stable scheduler error code.
    #[must_use]
    pub const fn code(&self) -> &'static str {
        match self {
            Self::InvalidCompiledPlan { .. } => "invalid-compiled-plan",
            Self::PlanStateMismatch { .. } => "graph-plan-state-mismatch",
            Self::MissingNodeState { .. } => "missing-graph-node-state",
            Self::UnknownNode { .. } => "unknown-graph-node",
            Self::InvalidNodeTransition { .. } => "invalid-graph-node-transition",
            Self::InvalidBranchSelection { .. } => "invalid-branch-selection",
            Self::InvalidIteratorTransition { .. } => "invalid-iterator-transition",
            Self::TerminalGraph { .. } => "terminal-graph",
            Self::EmptyCauseCode { .. } => "empty-reconciliation-cause",
            Self::InvalidNodeInputs { .. } => "invalid-graph-node-inputs",
            Self::UnsupportedSchemaVersion { .. } => "graph-state-schema-unsupported",
        }
    }
}

impl Display for AgentGraphSchedulerError {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidCompiledPlan {
                validation_code,
                reason,
            } => write!(
                f,
                "compiled graph plan failed validation ({validation_code}): {reason}"
            ),
            Self::PlanStateMismatch { field, reason } => {
                write!(
                    f,
                    "graph state field `{field}` does not match plan: {reason}"
                )
            }
            Self::MissingNodeState { node_id } => {
                write!(f, "graph state is missing node `{node_id}`")
            }
            Self::UnknownNode { node_id } => {
                write!(f, "compiled graph does not contain node `{node_id}`")
            }
            Self::InvalidNodeTransition { node_id, from, to } => write!(
                f,
                "node `{node_id}` cannot transition from `{}` to `{}`",
                from.as_label(),
                to.as_label()
            ),
            Self::InvalidBranchSelection { node_id, reason } => {
                write!(f, "branch node `{node_id}` has invalid selection: {reason}")
            }
            Self::InvalidIteratorTransition { node_id, reason } => {
                write!(
                    f,
                    "iterator node `{node_id}` has invalid transition: {reason}"
                )
            }
            Self::TerminalGraph { status } => {
                write!(
                    f,
                    "graph is already terminal with status `{}`",
                    status.as_label()
                )
            }
            Self::EmptyCauseCode { node_id } => {
                write!(
                    f,
                    "node `{node_id}` cannot be parked or abandoned without a cause code"
                )
            }
            Self::InvalidNodeInputs { node_id, reason } => {
                write!(f, "node `{node_id}` cannot record these inputs: {reason}")
            }
            Self::UnsupportedSchemaVersion { found, supported } => write!(
                f,
                "graph state schema version {} is newer than the supported {}",
                found.get(),
                supported.get()
            ),
        }
    }
}

impl Error for AgentGraphSchedulerError {}

/// Result of one scheduler state transition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgentGraphSchedulerTransition {
    /// Updated durable graph state for the caller to persist.
    pub state: AgentGraphRunState,
    /// Nodes changed by this transition, sorted by stable node id.
    pub changed_node_ids: Vec<AgentCompiledNodeId>,
    /// Nodes currently runnable after this transition, sorted by stable node id.
    pub runnable_node_ids: Vec<AgentCompiledNodeId>,
}

impl AgentGraphSchedulerTransition {
    fn new(state: AgentGraphRunState, changed_node_ids: Vec<AgentCompiledNodeId>) -> Self {
        let runnable_node_ids = runnable_nodes_from_state(&state);
        Self {
            state,
            changed_node_ids,
            runnable_node_ids,
        }
    }
}

/// Deterministic per-run compiled graph scheduler.
#[derive(Debug, Clone, Copy, Default)]
pub struct AgentGraphScheduler;

impl AgentGraphScheduler {
    /// Creates a graph scheduler.
    #[must_use]
    pub const fn new() -> Self {
        Self
    }

    /// Initializes durable graph state from a compiled plan.
    pub fn initialize_state(
        &self,
        plan: &AgentCompiledExecutionPlan,
        now: AgentTimestampMillis,
    ) -> AgentGraphSchedulerResult<AgentGraphRunState> {
        validate_plan(plan)?;
        let mut state =
            AgentGraphRunState::new(plan.plan_id.clone(), plan.plan_fingerprint.clone());
        for node in sorted_nodes(plan) {
            state.node_states.insert(
                node.node_id.clone(),
                AgentGraphNodeState::new(node.node_id.clone(), node.kind, now),
            );
        }
        Ok(state)
    }

    /// Computes pending nodes whose dependencies are satisfied.
    pub fn compute_ready_nodes(
        &self,
        plan: &AgentCompiledExecutionPlan,
        state: &AgentGraphRunState,
    ) -> AgentGraphSchedulerResult<Vec<AgentCompiledNodeId>> {
        validate_plan_state(plan, state)?;
        if state.terminal_status.is_some() {
            return Ok(Vec::new());
        }
        let incoming = incoming_edges_by_target(plan);
        let nodes = nodes_by_id(plan);
        let mut ready = Vec::new();
        for node in sorted_nodes(plan) {
            let Some(node_state) = state.node_states.get(&node.node_id) else {
                return Err(AgentGraphSchedulerError::MissingNodeState {
                    node_id: node.node_id.clone(),
                });
            };
            if node_state.status != AgentGraphNodeStatus::Pending {
                continue;
            }
            if dependencies_satisfied(plan, state, node, &nodes, &incoming)? {
                ready.push(node.node_id.clone());
            }
        }
        Ok(ready)
    }

    /// Returns currently runnable nodes from durable state.
    pub fn runnable_nodes(&self, state: &AgentGraphRunState) -> Vec<AgentCompiledNodeId> {
        runnable_nodes_from_state(state)
    }

    /// Marks all currently ready pending nodes as runnable.
    pub fn mark_ready_nodes_runnable(
        &self,
        plan: &AgentCompiledExecutionPlan,
        mut state: AgentGraphRunState,
        now: AgentTimestampMillis,
    ) -> AgentGraphSchedulerResult<AgentGraphSchedulerTransition> {
        ensure_not_terminal(&state)?;
        let ready = self.compute_ready_nodes(plan, &state)?;
        for node_id in &ready {
            let node_state = state.node_states.get_mut(node_id).ok_or_else(|| {
                AgentGraphSchedulerError::MissingNodeState {
                    node_id: node_id.clone(),
                }
            })?;
            node_state.status = AgentGraphNodeStatus::Runnable;
            node_state.dependencies_ready = true;
            node_state.updated_at = now;
        }
        if !ready.is_empty() {
            state.scheduler_revision += 1;
            state.blocked_reason = None;
        }
        Ok(AgentGraphSchedulerTransition::new(state, ready))
    }

    /// Transitions a runnable node to running.
    pub fn start_node(
        &self,
        plan: &AgentCompiledExecutionPlan,
        mut state: AgentGraphRunState,
        node_id: impl Into<AgentCompiledNodeId>,
        now: AgentTimestampMillis,
    ) -> AgentGraphSchedulerResult<AgentGraphSchedulerTransition> {
        ensure_not_terminal(&state)?;
        let node_id = node_id.into();
        validate_plan_state(plan, &state)?;
        ensure_known_node(plan, &node_id)?;
        transition_node(
            &mut state,
            &node_id,
            AgentGraphNodeStatus::Runnable,
            AgentGraphNodeStatus::Running,
            now,
            |node_state| {
                node_state.attempt += 1;
                node_state.started_at = Some(now);
                node_state.wait_reason = None;
                node_state.error_code = None;
            },
        )?;
        Ok(AgentGraphSchedulerTransition::new(state, vec![node_id]))
    }

    /// Records artifact refs on a node's declared input ports
    /// (`AgentGraphNodeState::input_refs`, issue #71 item 5).
    ///
    /// Each given port's ref is recorded; a port already holding a different
    /// ref is replaced, and ports not given are kept, until the node waits. A
    /// `Waiting` node's inputs are locked, because what it waits on (a
    /// person's decision, an effect, a timer) was given them: a different or
    /// a new ref is refused. It changes nothing about what the graph schedules
    /// next: no status, attempt, effect generation, readiness or wait reason.
    /// On a node that has not ended, recording the refs it already holds, or
    /// an empty map, changes nothing and lists no changed node, so a replayed
    /// write is the same.
    ///
    /// # Errors
    ///
    /// A terminal graph (`terminal-graph`), a state that does not match the
    /// plan, a node the plan does not hold (`unknown-graph-node`) or the state
    /// does not hold (`missing-graph-node-state`), and, under
    /// [`AgentGraphSchedulerError::InvalidNodeInputs`]
    /// (`invalid-graph-node-inputs`), a node that has already ended
    /// (`Completed`, `Skipped`, `Failed`, `Cancelled` or `Terminal`), a port
    /// the plan node does not declare as an input, or a different or new ref
    /// on a `Waiting` node. Every port is checked before anything is written.
    pub fn record_node_inputs(
        &self,
        plan: &AgentCompiledExecutionPlan,
        mut state: AgentGraphRunState,
        node_id: impl Into<AgentCompiledNodeId>,
        input_refs: BTreeMap<AgentCompiledPortId, ArtifactRef>,
        now: AgentTimestampMillis,
    ) -> AgentGraphSchedulerResult<AgentGraphSchedulerTransition> {
        ensure_not_terminal(&state)?;
        let node_id = node_id.into();
        validate_plan_state(plan, &state)?;
        let node = ensure_known_node(plan, &node_id)?;
        let node_state = state.node_states.get(&node_id).ok_or_else(|| {
            AgentGraphSchedulerError::MissingNodeState {
                node_id: node_id.clone(),
            }
        })?;
        if matches!(
            node_state.status,
            AgentGraphNodeStatus::Completed
                | AgentGraphNodeStatus::Skipped
                | AgentGraphNodeStatus::Failed
                | AgentGraphNodeStatus::Cancelled
                | AgentGraphNodeStatus::Terminal
        ) {
            return Err(AgentGraphSchedulerError::InvalidNodeInputs {
                node_id,
                reason: "the node has already ended".to_string(),
            });
        }
        for port_id in input_refs.keys() {
            let declared = node.input_ports.iter().any(|port| {
                port.port_id == *port_id && port.direction == AgentCompiledPortDirection::Input
            });
            if !declared {
                return Err(AgentGraphSchedulerError::InvalidNodeInputs {
                    node_id,
                    reason: format!(
                        "port `{port_id}` is not one of the node's declared input ports"
                    ),
                });
            }
        }
        let unchanged = input_refs.iter().all(|(port_id, artifact_ref)| {
            node_state.input_refs.get(port_id) == Some(artifact_ref)
        });
        if unchanged {
            return Ok(AgentGraphSchedulerTransition::new(state, Vec::new()));
        }
        if node_state.status == AgentGraphNodeStatus::Waiting {
            return Err(AgentGraphSchedulerError::InvalidNodeInputs {
                node_id,
                reason: "the node is waiting, so its inputs are locked".to_string(),
            });
        }
        if let Some(node_state) = state.node_states.get_mut(&node_id) {
            node_state.input_refs.extend(input_refs);
            node_state.updated_at = now;
        }
        state.scheduler_revision += 1;
        Ok(AgentGraphSchedulerTransition::new(state, vec![node_id]))
    }

    /// Transitions a running node to completed, or terminal for terminal nodes.
    pub fn complete_node(
        &self,
        plan: &AgentCompiledExecutionPlan,
        mut state: AgentGraphRunState,
        node_id: impl Into<AgentCompiledNodeId>,
        now: AgentTimestampMillis,
    ) -> AgentGraphSchedulerResult<AgentGraphSchedulerTransition> {
        ensure_not_terminal(&state)?;
        let node_id = node_id.into();
        validate_plan_state(plan, &state)?;
        let node = ensure_known_node(plan, &node_id)?;
        if node.kind == AgentCompiledNodeKind::Branch {
            return Err(AgentGraphSchedulerError::InvalidBranchSelection {
                node_id,
                reason: "branch nodes must complete with selected outgoing edge ids".to_string(),
            });
        }
        if node.kind == AgentCompiledNodeKind::Iterator {
            return Err(AgentGraphSchedulerError::InvalidIteratorTransition {
                node_id,
                reason: "iterator nodes must complete through iterator-specific transitions"
                    .to_string(),
            });
        }
        let next_status = if node.kind == AgentCompiledNodeKind::Terminal {
            AgentGraphNodeStatus::Terminal
        } else {
            AgentGraphNodeStatus::Completed
        };
        let mut changed_node_ids = vec![node_id.clone()];
        transition_node(
            &mut state,
            &node_id,
            AgentGraphNodeStatus::Running,
            next_status,
            now,
            |node_state| {
                node_state.completed_at = Some(now);
                node_state.wait_reason = None;
                node_state.error_code = None;
            },
        )?;
        if next_status == AgentGraphNodeStatus::Terminal {
            state.terminal_status = Some(AgentGraphTerminalStatus::Completed);
            let mut excluded_node_ids = BTreeSet::new();
            excluded_node_ids.insert(node_id);
            changed_node_ids.extend(cancel_unresolved_nodes(&mut state, now, &excluded_node_ids));
            changed_node_ids.extend(cancel_unresolved_loop_instances(&mut state, now));
        }
        changed_node_ids.sort();
        changed_node_ids.dedup();
        Ok(AgentGraphSchedulerTransition::new(state, changed_node_ids))
    }

    /// Transitions a running branch node to completed with durable selected paths.
    pub fn complete_branch_node<I, E>(
        &self,
        plan: &AgentCompiledExecutionPlan,
        mut state: AgentGraphRunState,
        node_id: impl Into<AgentCompiledNodeId>,
        selected_edge_ids: I,
        now: AgentTimestampMillis,
    ) -> AgentGraphSchedulerResult<AgentGraphSchedulerTransition>
    where
        I: IntoIterator<Item = E>,
        E: Into<AgentCompiledEdgeId>,
    {
        ensure_not_terminal(&state)?;
        let node_id = node_id.into();
        validate_plan_state(plan, &state)?;
        let node = ensure_known_node(plan, &node_id)?;
        if node.kind != AgentCompiledNodeKind::Branch {
            return Err(AgentGraphSchedulerError::InvalidBranchSelection {
                node_id,
                reason: "node is not a branch".to_string(),
            });
        }
        ensure_node_status(
            &state,
            &node_id,
            AgentGraphNodeStatus::Running,
            AgentGraphNodeStatus::Completed,
        )?;

        let selected_edge_ids = validate_branch_selection(plan, &node_id, selected_edge_ids)?;

        state
            .selected_branch_paths
            .insert(node_id.clone(), selected_edge_ids);
        {
            let node_state = state.node_states.get_mut(&node_id).ok_or_else(|| {
                AgentGraphSchedulerError::MissingNodeState {
                    node_id: node_id.clone(),
                }
            })?;
            node_state.status = AgentGraphNodeStatus::Completed;
            node_state.updated_at = now;
            node_state.completed_at = Some(now);
            node_state.wait_reason = None;
            node_state.error_code = None;
        }

        let mut changed_node_ids = vec![node_id];
        changed_node_ids.extend(propagate_skips(plan, &mut state, now)?);
        changed_node_ids.sort();
        changed_node_ids.dedup();

        state.scheduler_revision += 1;
        state.blocked_reason = None;

        Ok(AgentGraphSchedulerTransition::new(state, changed_node_ids))
    }

    /// Returns the active iteration index for an iterator node, when one exists.
    pub fn current_iterator_iteration_index(
        &self,
        state: &AgentGraphRunState,
        node_id: impl Into<AgentCompiledNodeId>,
    ) -> Option<u32> {
        let node_id = node_id.into();
        current_iterator_iteration_index(state, &node_id)
    }

    /// Returns the active iteration of an iterator node, when one exists.
    ///
    /// The active iteration is the lowest-indexed one still `Pending` or
    /// `Running`.
    #[must_use]
    pub fn active_iteration<'a>(
        &self,
        state: &'a AgentGraphRunState,
        node_id: impl Into<AgentCompiledNodeId>,
    ) -> Option<&'a AgentGraphLoopInstanceState> {
        let node_id = node_id.into();
        let index = current_iterator_iteration_index(state, &node_id)?;
        state
            .loop_instances
            .iter()
            .find(|instance| instance.node_id == node_id && instance.iteration_index == index)
    }

    /// Starts the next deterministic iteration for a running iterator node.
    ///
    /// It is [`Self::start_iterator_iteration_with_item`] with no item
    /// reference. When the next index reaches the iterator's `max_iterations`
    /// (with or without an effect body) the node fails under
    /// `iterator-bound-exceeded` and the graph fails; the graph's other
    /// unresolved nodes and loop instances are cancelled, as
    /// [`Self::fail_node`] cancels them, and listed in the transition's
    /// changed nodes.
    pub fn start_iterator_iteration(
        &self,
        plan: &AgentCompiledExecutionPlan,
        state: AgentGraphRunState,
        node_id: impl Into<AgentCompiledNodeId>,
        now: AgentTimestampMillis,
    ) -> AgentGraphSchedulerResult<AgentGraphSchedulerTransition> {
        self.start_iterator_iteration_with_item(plan, state, node_id, None, now)
    }

    /// Starts the next deterministic iteration, recording `item_ref` on the new
    /// loop instance.
    ///
    /// The bound behaves as in [`Self::start_iterator_iteration`]: reaching it
    /// fails the node under `iterator-bound-exceeded` and the graph, and
    /// cancels the graph's other unresolved nodes and loop instances.
    pub fn start_iterator_iteration_with_item(
        &self,
        plan: &AgentCompiledExecutionPlan,
        mut state: AgentGraphRunState,
        node_id: impl Into<AgentCompiledNodeId>,
        item_ref: Option<ArtifactRef>,
        now: AgentTimestampMillis,
    ) -> AgentGraphSchedulerResult<AgentGraphSchedulerTransition> {
        ensure_not_terminal(&state)?;
        let node_id = node_id.into();
        validate_plan_state(plan, &state)?;
        let node = ensure_iterator_node(plan, &node_id)?;
        ensure_node_status(
            &state,
            &node_id,
            AgentGraphNodeStatus::Running,
            AgentGraphNodeStatus::Running,
        )?;
        if current_iterator_iteration_index(&state, &node_id).is_some() {
            return Err(AgentGraphSchedulerError::InvalidIteratorTransition {
                node_id,
                reason: "an iteration is already active".to_string(),
            });
        }

        let max_iterations = node
            .iterator_policy
            .expect("validated iterator node should have policy")
            .max_iterations;
        let iteration_index = next_iterator_iteration_index(&state, &node_id);
        if iteration_index >= max_iterations {
            let mut changed_node_ids = vec![node_id.clone()];
            transition_node(
                &mut state,
                &node_id,
                AgentGraphNodeStatus::Running,
                AgentGraphNodeStatus::Failed,
                now,
                |node_state| {
                    node_state.completed_at = Some(now);
                    node_state.error_code = Some("iterator-bound-exceeded".to_string());
                    node_state.wait_reason = None;
                },
            )?;
            state.terminal_status = Some(AgentGraphTerminalStatus::Failed);
            changed_node_ids.extend(cancel_graph_work_after_failure(&mut state, &node_id, now));
            changed_node_ids.sort();
            changed_node_ids.dedup();
            return Ok(AgentGraphSchedulerTransition::new(state, changed_node_ids));
        }

        let mut iteration = AgentGraphLoopInstanceState::new(node_id.clone(), iteration_index, now)
            .status(AgentGraphNodeStatus::Running);
        iteration.item_ref = item_ref;
        state.loop_instances.push(iteration);
        state.scheduler_revision += 1;
        state.blocked_reason = None;

        Ok(AgentGraphSchedulerTransition::new(state, vec![node_id]))
    }

    /// Completes one active iterator iteration.
    ///
    /// Refused on an iterator with an effect body: there the iteration
    /// completes from its effect, through
    /// [`Self::complete_iterator_iteration_from_effect`].
    pub fn complete_iterator_iteration(
        &self,
        plan: &AgentCompiledExecutionPlan,
        mut state: AgentGraphRunState,
        node_id: impl Into<AgentCompiledNodeId>,
        iteration_index: u32,
        now: AgentTimestampMillis,
    ) -> AgentGraphSchedulerResult<AgentGraphSchedulerTransition> {
        ensure_not_terminal(&state)?;
        let node_id = node_id.into();
        validate_plan_state(plan, &state)?;
        let node = ensure_iterator_node(plan, &node_id)?;
        ensure_body_less_iterator(node)?;
        ensure_node_status(
            &state,
            &node_id,
            AgentGraphNodeStatus::Running,
            AgentGraphNodeStatus::Running,
        )?;

        let Some(loop_instance) = state.loop_instances.iter_mut().find(|instance| {
            instance.node_id == node_id && instance.iteration_index == iteration_index
        }) else {
            return Err(AgentGraphSchedulerError::InvalidIteratorTransition {
                node_id,
                reason: format!("iteration `{iteration_index}` does not exist"),
            });
        };
        if loop_instance.status != AgentGraphNodeStatus::Running {
            return Err(AgentGraphSchedulerError::InvalidIteratorTransition {
                node_id,
                reason: format!(
                    "iteration `{iteration_index}` is `{}`",
                    loop_instance.status.as_label()
                ),
            });
        }
        loop_instance.status = AgentGraphNodeStatus::Completed;
        loop_instance.completed_at = Some(now);
        state.scheduler_revision += 1;
        state.blocked_reason = None;

        Ok(AgentGraphSchedulerTransition::new(state, vec![node_id]))
    }

    /// Completes a running iterator node after zero or more iterations.
    ///
    /// It is [`Self::complete_iterator_node_with_outputs`] with no outputs.
    pub fn complete_iterator_node(
        &self,
        plan: &AgentCompiledExecutionPlan,
        state: AgentGraphRunState,
        node_id: impl Into<AgentCompiledNodeId>,
        now: AgentTimestampMillis,
    ) -> AgentGraphSchedulerResult<AgentGraphSchedulerTransition> {
        self.complete_iterator_node_with_outputs(plan, state, node_id, BTreeMap::new(), now)
    }

    /// Completes a running iterator node after zero or more iterations and
    /// records the owner's collected `output_refs`, keyed by output port, as
    /// the outputs its successors read.
    ///
    /// No iteration may be active, and the recorded iterations must be within
    /// the iterator's bound.
    pub fn complete_iterator_node_with_outputs(
        &self,
        plan: &AgentCompiledExecutionPlan,
        mut state: AgentGraphRunState,
        node_id: impl Into<AgentCompiledNodeId>,
        output_refs: BTreeMap<AgentCompiledPortId, ArtifactRef>,
        now: AgentTimestampMillis,
    ) -> AgentGraphSchedulerResult<AgentGraphSchedulerTransition> {
        ensure_not_terminal(&state)?;
        let node_id = node_id.into();
        validate_plan_state(plan, &state)?;
        let node = ensure_iterator_node(plan, &node_id)?;
        ensure_node_status(
            &state,
            &node_id,
            AgentGraphNodeStatus::Running,
            AgentGraphNodeStatus::Completed,
        )?;
        if current_iterator_iteration_index(&state, &node_id).is_some() {
            return Err(AgentGraphSchedulerError::InvalidIteratorTransition {
                node_id,
                reason: "cannot complete iterator while an iteration is active".to_string(),
            });
        }
        let max_iterations = node
            .iterator_policy
            .expect("validated iterator node should have policy")
            .max_iterations;
        if next_iterator_iteration_index(&state, &node_id) > max_iterations {
            return Err(AgentGraphSchedulerError::InvalidIteratorTransition {
                node_id,
                reason: "recorded iterations exceed iterator bound".to_string(),
            });
        }
        transition_node(
            &mut state,
            &node_id,
            AgentGraphNodeStatus::Running,
            AgentGraphNodeStatus::Completed,
            now,
            |node_state| {
                node_state.output_refs.extend(output_refs);
                node_state.completed_at = Some(now);
                node_state.wait_reason = None;
                node_state.error_code = None;
            },
        )?;

        Ok(AgentGraphSchedulerTransition::new(state, vec![node_id]))
    }

    /// Completes the active iteration of an iterator with an effect body from
    /// its effect's `output_refs`, and returns the node to `Running`.
    ///
    /// The node must be `Waiting` on `reason` (the check
    /// [`Self::complete_waiting_node`] makes), so a parked node can be
    /// completed by a late completion; a node that is not `Waiting`, or waits
    /// on another reason, is refused under `invalid-graph-node-transition`.
    /// `iteration_index` must be the node's active, `Running` iteration; any
    /// other index, and an iterator without a body, is refused under
    /// `invalid-iterator-transition`. The node's wait reason and error code
    /// are cleared and the iteration gets `completed_at`.
    #[allow(clippy::too_many_arguments)]
    pub fn complete_iterator_iteration_from_effect(
        &self,
        plan: &AgentCompiledExecutionPlan,
        mut state: AgentGraphRunState,
        node_id: impl Into<AgentCompiledNodeId>,
        reason: AgentGraphWaitReason,
        iteration_index: u32,
        output_refs: BTreeMap<AgentCompiledPortId, ArtifactRef>,
        now: AgentTimestampMillis,
    ) -> AgentGraphSchedulerResult<AgentGraphSchedulerTransition> {
        ensure_not_terminal(&state)?;
        let node_id = node_id.into();
        validate_plan_state(plan, &state)?;
        let node = ensure_iterator_node(plan, &node_id)?;
        ensure_body_iterator(node)?;
        ensure_node_wait_reason(&state, &node_id, reason)?;
        let iteration = active_running_iteration(&mut state, &node_id, iteration_index)?;
        iteration.status = AgentGraphNodeStatus::Completed;
        iteration.completed_at = Some(now);
        iteration.output_refs.extend(output_refs);
        transition_node(
            &mut state,
            &node_id,
            AgentGraphNodeStatus::Waiting,
            AgentGraphNodeStatus::Running,
            now,
            |node_state| {
                node_state.wait_reason = None;
                node_state.error_code = None;
            },
        )?;
        Ok(AgentGraphSchedulerTransition::new(state, vec![node_id]))
    }

    /// Fails the active iteration of an iterator with an effect body.
    ///
    /// The iteration is marked `Failed` (with `completed_at`), then the node
    /// and the graph fail as [`Self::fail_waiting_node`] fails them, and the
    /// graph's other unresolved nodes and loop instances are cancelled. The
    /// node must be `Waiting` on `reason`: a node that is not `Waiting`, or
    /// waits on another reason, is refused under
    /// `invalid-graph-node-transition`. `iteration_index` must be its active,
    /// `Running` iteration; any other index, and an iterator without a body,
    /// is refused under `invalid-iterator-transition`.
    #[allow(clippy::too_many_arguments)]
    pub fn fail_iterator_iteration(
        &self,
        plan: &AgentCompiledExecutionPlan,
        mut state: AgentGraphRunState,
        node_id: impl Into<AgentCompiledNodeId>,
        reason: AgentGraphWaitReason,
        iteration_index: u32,
        error_code: impl Into<String>,
        now: AgentTimestampMillis,
    ) -> AgentGraphSchedulerResult<AgentGraphSchedulerTransition> {
        ensure_not_terminal(&state)?;
        let node_id = node_id.into();
        validate_plan_state(plan, &state)?;
        let node = ensure_iterator_node(plan, &node_id)?;
        ensure_body_iterator(node)?;
        ensure_node_wait_reason(&state, &node_id, reason)?;
        let error_code = error_code.into();
        let iteration = active_running_iteration(&mut state, &node_id, iteration_index)?;
        iteration.status = AgentGraphNodeStatus::Failed;
        iteration.completed_at = Some(now);
        let mut changed_node_ids = vec![node_id.clone()];
        transition_node(
            &mut state,
            &node_id,
            AgentGraphNodeStatus::Waiting,
            AgentGraphNodeStatus::Failed,
            now,
            |node_state| {
                node_state.completed_at = Some(now);
                node_state.error_code = Some(bounded_node_error_code(&error_code).to_string());
                node_state.wait_reason = None;
            },
        )?;
        state.terminal_status = Some(AgentGraphTerminalStatus::Failed);
        changed_node_ids.extend(cancel_graph_work_after_failure(&mut state, &node_id, now));
        changed_node_ids.sort();
        changed_node_ids.dedup();
        Ok(AgentGraphSchedulerTransition::new(state, changed_node_ids))
    }

    /// Resumes a parked iterator with an effect body as running: the person
    /// decided the call never ran, so the active iteration opens its next
    /// effect generation.
    ///
    /// As [`Self::resume_parked_node`], except that the bumped
    /// `effect_generation` is the active iteration's, never the node's (which
    /// stays what it was), and the state is stamped
    /// [`CURRENT_AGENT_GRAPH_STATE_SCHEMA_VERSION`], the version that writes an
    /// iteration's generation. The node must wait on
    /// [`AgentGraphWaitReason::Reconciliation`] and have an active, `Running`
    /// iteration; an iterator without a body is refused under
    /// `invalid-iterator-transition`.
    pub fn resume_parked_iteration(
        &self,
        plan: &AgentCompiledExecutionPlan,
        mut state: AgentGraphRunState,
        node_id: impl Into<AgentCompiledNodeId>,
        now: AgentTimestampMillis,
    ) -> AgentGraphSchedulerResult<AgentGraphSchedulerTransition> {
        ensure_not_terminal(&state)?;
        let node_id = node_id.into();
        validate_plan_state(plan, &state)?;
        let node = ensure_iterator_node(plan, &node_id)?;
        ensure_body_iterator(node)?;
        ensure_node_wait_reason(&state, &node_id, AgentGraphWaitReason::Reconciliation)?;
        let Some(index) = current_iterator_iteration_index(&state, &node_id) else {
            return Err(AgentGraphSchedulerError::InvalidIteratorTransition {
                node_id,
                reason: "no iteration is active".to_string(),
            });
        };
        let iteration = active_running_iteration(&mut state, &node_id, index)?;
        iteration.effect_generation = iteration.effect_generation.saturating_add(1);
        transition_node(
            &mut state,
            &node_id,
            AgentGraphNodeStatus::Waiting,
            AgentGraphNodeStatus::Running,
            now,
            |node_state| {
                node_state.wait_reason = None;
                node_state.error_code = None;
            },
        )?;
        state.graph_schema_version = state
            .graph_schema_version
            .max(CURRENT_AGENT_GRAPH_STATE_SCHEMA_VERSION);
        Ok(AgentGraphSchedulerTransition::new(state, vec![node_id]))
    }

    /// Cancels a non-terminal graph run and all unresolved graph work.
    ///
    /// It checks the state against `plan`, then answers what
    /// [`Self::cancel_graph_state`] answers.
    pub fn cancel_graph_run(
        &self,
        plan: &AgentCompiledExecutionPlan,
        state: AgentGraphRunState,
        now: AgentTimestampMillis,
    ) -> AgentGraphSchedulerResult<AgentGraphSchedulerTransition> {
        validate_plan_state(plan, &state)?;
        self.cancel_graph_state(state, now)
    }

    /// Cancels a non-terminal graph run and all unresolved graph work, from
    /// its durable state alone (issue #71 item 4).
    ///
    /// Cancelling needs no plan: it resolves every unresolved node and loop
    /// instance the state holds, and the transition's changed nodes are the
    /// ones it cancelled. The run core's cancel uses it, so a cancel's sender
    /// supplies no plan.
    ///
    /// - A state from a newer graph schema is refused with
    ///   [`AgentGraphSchedulerError::UnsupportedSchemaVersion`].
    /// - A graph already `Cancelled` is answered unchanged, with no changed
    ///   nodes.
    /// - A graph that ended another way is refused with
    ///   [`AgentGraphSchedulerError::TerminalGraph`].
    ///
    /// The transition is not persisted. Settle the cancelled nodes' outbox
    /// entries
    /// ([`AgentGraphEffectBridge::settle_cancelled_nodes`](crate::AgentGraphEffectBridge::settle_cancelled_nodes))
    /// before persisting it.
    pub fn cancel_graph_state(
        &self,
        mut state: AgentGraphRunState,
        now: AgentTimestampMillis,
    ) -> AgentGraphSchedulerResult<AgentGraphSchedulerTransition> {
        if state.graph_schema_version > CURRENT_AGENT_GRAPH_STATE_SCHEMA_VERSION {
            return Err(AgentGraphSchedulerError::UnsupportedSchemaVersion {
                found: state.graph_schema_version,
                supported: CURRENT_AGENT_GRAPH_STATE_SCHEMA_VERSION,
            });
        }
        if let Some(status) = state.terminal_status {
            if status == AgentGraphTerminalStatus::Cancelled {
                return Ok(AgentGraphSchedulerTransition::new(state, Vec::new()));
            }
            return Err(AgentGraphSchedulerError::TerminalGraph { status });
        }

        let excluded_node_ids = BTreeSet::new();
        let mut changed_node_ids = cancel_unresolved_nodes(&mut state, now, &excluded_node_ids);
        changed_node_ids.extend(cancel_unresolved_loop_instances(&mut state, now));
        changed_node_ids.sort();
        changed_node_ids.dedup();

        state.terminal_status = Some(AgentGraphTerminalStatus::Cancelled);
        state.blocked_reason = None;
        state.scheduler_revision += 1;

        Ok(AgentGraphSchedulerTransition::new(state, changed_node_ids))
    }

    /// Transitions a running node to waiting.
    pub fn wait_node(
        &self,
        plan: &AgentCompiledExecutionPlan,
        mut state: AgentGraphRunState,
        node_id: impl Into<AgentCompiledNodeId>,
        reason: AgentGraphWaitReason,
        now: AgentTimestampMillis,
    ) -> AgentGraphSchedulerResult<AgentGraphSchedulerTransition> {
        ensure_not_terminal(&state)?;
        let node_id = node_id.into();
        validate_plan_state(plan, &state)?;
        ensure_known_node(plan, &node_id)?;
        transition_node(
            &mut state,
            &node_id,
            AgentGraphNodeStatus::Running,
            AgentGraphNodeStatus::Waiting,
            now,
            |node_state| {
                node_state.wait_reason = Some(reason);
            },
        )?;
        Ok(AgentGraphSchedulerTransition::new(state, vec![node_id]))
    }

    /// Parks a waiting node on a person.
    ///
    /// The node stays `Waiting`; its wait reason becomes
    /// [`AgentGraphWaitReason::Reconciliation`] and `cause_code` is recorded in
    /// `error_code`. The node must currently wait on `from_reason` (a parked
    /// node is re-parked under a new cause with `from_reason` set to
    /// `Reconciliation`). This is the transition that writes a version-2 wait
    /// reason, so it stamps the state
    /// [`INITIAL_AGENT_GRAPH_STATE_SCHEMA_VERSION`] (2), raising a lower
    /// version and never lowering a higher one. Only
    /// [`Self::resume_parked_iteration`] stamps
    /// [`CURRENT_AGENT_GRAPH_STATE_SCHEMA_VERSION`] (3).
    pub fn park_waiting_node(
        &self,
        plan: &AgentCompiledExecutionPlan,
        mut state: AgentGraphRunState,
        node_id: impl Into<AgentCompiledNodeId>,
        from_reason: AgentGraphWaitReason,
        cause_code: impl Into<String>,
        now: AgentTimestampMillis,
    ) -> AgentGraphSchedulerResult<AgentGraphSchedulerTransition> {
        ensure_not_terminal(&state)?;
        let node_id = node_id.into();
        validate_plan_state(plan, &state)?;
        ensure_known_node(plan, &node_id)?;
        let cause_code = cause_code.into();
        if cause_code.trim().is_empty() {
            return Err(AgentGraphSchedulerError::EmptyCauseCode { node_id });
        }
        ensure_node_wait_reason(&state, &node_id, from_reason)?;
        transition_node(
            &mut state,
            &node_id,
            AgentGraphNodeStatus::Waiting,
            AgentGraphNodeStatus::Waiting,
            now,
            |node_state| {
                node_state.wait_reason = Some(AgentGraphWaitReason::Reconciliation);
                node_state.error_code = Some(bounded_node_error_code(&cause_code).to_string());
            },
        )?;
        state.graph_schema_version = state
            .graph_schema_version
            .max(INITIAL_AGENT_GRAPH_STATE_SCHEMA_VERSION);
        Ok(AgentGraphSchedulerTransition::new(state, vec![node_id]))
    }

    /// Resumes a parked node as running: the person decided the call never
    /// ran, so the node opens its next effect generation.
    ///
    /// The node must wait on [`AgentGraphWaitReason::Reconciliation`]. Its
    /// wait reason and cause are cleared, `effect_generation` moves by one,
    /// and `attempt` and `started_at` stay what they were. The caller's next
    /// effect schedule mints the new generation.
    ///
    /// An iterator with an effect body is refused under
    /// `invalid-iterator-transition`: its active iteration, not the node,
    /// opens the next generation, through [`Self::resume_parked_iteration`].
    pub fn resume_parked_node(
        &self,
        plan: &AgentCompiledExecutionPlan,
        mut state: AgentGraphRunState,
        node_id: impl Into<AgentCompiledNodeId>,
        now: AgentTimestampMillis,
    ) -> AgentGraphSchedulerResult<AgentGraphSchedulerTransition> {
        ensure_not_terminal(&state)?;
        let node_id = node_id.into();
        validate_plan_state(plan, &state)?;
        let node = ensure_known_node(plan, &node_id)?;
        ensure_not_body_iterator(node)?;
        ensure_node_wait_reason(&state, &node_id, AgentGraphWaitReason::Reconciliation)?;
        transition_node(
            &mut state,
            &node_id,
            AgentGraphNodeStatus::Waiting,
            AgentGraphNodeStatus::Running,
            now,
            |node_state| {
                node_state.wait_reason = None;
                node_state.error_code = None;
                node_state.effect_generation = node_state.effect_generation.saturating_add(1);
            },
        )?;
        state.graph_schema_version = state
            .graph_schema_version
            .max(INITIAL_AGENT_GRAPH_STATE_SCHEMA_VERSION);
        Ok(AgentGraphSchedulerTransition::new(state, vec![node_id]))
    }

    /// Transitions a waiting node to completed and records output artifact refs.
    ///
    /// An iterator with an effect body is refused under
    /// `invalid-iterator-transition`: its iteration completes from the effect,
    /// through [`Self::complete_iterator_iteration_from_effect`].
    pub fn complete_waiting_node(
        &self,
        plan: &AgentCompiledExecutionPlan,
        mut state: AgentGraphRunState,
        node_id: impl Into<AgentCompiledNodeId>,
        reason: AgentGraphWaitReason,
        output_refs: BTreeMap<AgentCompiledPortId, ArtifactRef>,
        now: AgentTimestampMillis,
    ) -> AgentGraphSchedulerResult<AgentGraphSchedulerTransition> {
        ensure_not_terminal(&state)?;
        let node_id = node_id.into();
        validate_plan_state(plan, &state)?;
        let node = ensure_known_node(plan, &node_id)?;
        ensure_not_body_iterator(node)?;
        ensure_node_wait_reason(&state, &node_id, reason)?;
        transition_node(
            &mut state,
            &node_id,
            AgentGraphNodeStatus::Waiting,
            AgentGraphNodeStatus::Completed,
            now,
            |node_state| {
                node_state.output_refs.extend(output_refs);
                node_state.completed_at = Some(now);
                node_state.wait_reason = None;
                node_state.error_code = None;
            },
        )?;
        Ok(AgentGraphSchedulerTransition::new(state, vec![node_id]))
    }

    /// Transitions a waiting node to failed and marks the graph failed.
    ///
    /// An iterator with an effect body is refused under
    /// `invalid-iterator-transition`: its iteration fails from the effect,
    /// through [`Self::fail_iterator_iteration`].
    pub fn fail_waiting_node(
        &self,
        plan: &AgentCompiledExecutionPlan,
        mut state: AgentGraphRunState,
        node_id: impl Into<AgentCompiledNodeId>,
        reason: AgentGraphWaitReason,
        error_code: impl Into<String>,
        now: AgentTimestampMillis,
    ) -> AgentGraphSchedulerResult<AgentGraphSchedulerTransition> {
        ensure_not_terminal(&state)?;
        let node_id = node_id.into();
        validate_plan_state(plan, &state)?;
        let node = ensure_known_node(plan, &node_id)?;
        ensure_not_body_iterator(node)?;
        ensure_node_wait_reason(&state, &node_id, reason)?;
        let error_code = error_code.into();
        let mut changed_node_ids = vec![node_id.clone()];
        transition_node(
            &mut state,
            &node_id,
            AgentGraphNodeStatus::Waiting,
            AgentGraphNodeStatus::Failed,
            now,
            |node_state| {
                node_state.completed_at = Some(now);
                node_state.error_code = Some(bounded_node_error_code(&error_code).to_string());
                node_state.wait_reason = None;
            },
        )?;
        state.terminal_status = Some(AgentGraphTerminalStatus::Failed);
        let mut excluded_node_ids = BTreeSet::new();
        excluded_node_ids.insert(node_id);
        changed_node_ids.extend(cancel_unresolved_nodes(&mut state, now, &excluded_node_ids));
        changed_node_ids.extend(cancel_unresolved_loop_instances(&mut state, now));
        changed_node_ids.sort();
        changed_node_ids.dedup();
        Ok(AgentGraphSchedulerTransition::new(state, changed_node_ids))
    }

    /// Transitions a running node to failed and marks the graph failed.
    pub fn fail_node(
        &self,
        plan: &AgentCompiledExecutionPlan,
        mut state: AgentGraphRunState,
        node_id: impl Into<AgentCompiledNodeId>,
        error_code: impl Into<String>,
        now: AgentTimestampMillis,
    ) -> AgentGraphSchedulerResult<AgentGraphSchedulerTransition> {
        ensure_not_terminal(&state)?;
        let node_id = node_id.into();
        validate_plan_state(plan, &state)?;
        ensure_known_node(plan, &node_id)?;
        let error_code = error_code.into();
        let mut changed_node_ids = vec![node_id.clone()];
        transition_node(
            &mut state,
            &node_id,
            AgentGraphNodeStatus::Running,
            AgentGraphNodeStatus::Failed,
            now,
            |node_state| {
                node_state.completed_at = Some(now);
                node_state.error_code = Some(bounded_node_error_code(&error_code).to_string());
                node_state.wait_reason = None;
            },
        )?;
        state.terminal_status = Some(AgentGraphTerminalStatus::Failed);
        let mut excluded_node_ids = BTreeSet::new();
        excluded_node_ids.insert(node_id);
        changed_node_ids.extend(cancel_unresolved_nodes(&mut state, now, &excluded_node_ids));
        changed_node_ids.extend(cancel_unresolved_loop_instances(&mut state, now));
        changed_node_ids.sort();
        changed_node_ids.dedup();
        Ok(AgentGraphSchedulerTransition::new(state, changed_node_ids))
    }
}

fn validate_plan(plan: &AgentCompiledExecutionPlan) -> AgentGraphSchedulerResult<()> {
    validate_compiled_execution_plan(plan).map_err(|error| {
        AgentGraphSchedulerError::InvalidCompiledPlan {
            validation_code: error.code(),
            reason: error.to_string(),
        }
    })
}

fn validate_plan_state(
    plan: &AgentCompiledExecutionPlan,
    state: &AgentGraphRunState,
) -> AgentGraphSchedulerResult<()> {
    validate_plan(plan)?;
    if state.plan_id != plan.plan_id {
        return Err(AgentGraphSchedulerError::PlanStateMismatch {
            field: "plan_id",
            reason: format!("state has {}, plan has {}", state.plan_id, plan.plan_id),
        });
    }
    if state.plan_fingerprint != plan.plan_fingerprint {
        return Err(AgentGraphSchedulerError::PlanStateMismatch {
            field: "plan_fingerprint",
            reason: format!(
                "state has {}, plan has {}",
                state.plan_fingerprint, plan.plan_fingerprint
            ),
        });
    }
    if state.graph_schema_version > CURRENT_AGENT_GRAPH_STATE_SCHEMA_VERSION {
        return Err(AgentGraphSchedulerError::UnsupportedSchemaVersion {
            found: state.graph_schema_version,
            supported: CURRENT_AGENT_GRAPH_STATE_SCHEMA_VERSION,
        });
    }
    let nodes = nodes_by_id(plan);
    for node_id in nodes.keys() {
        if !state.node_states.contains_key(node_id) {
            return Err(AgentGraphSchedulerError::MissingNodeState {
                node_id: node_id.clone(),
            });
        }
    }
    for node_id in state.node_states.keys() {
        if !nodes.contains_key(node_id) {
            return Err(AgentGraphSchedulerError::UnknownNode {
                node_id: node_id.clone(),
            });
        }
    }
    Ok(())
}

fn ensure_not_terminal(state: &AgentGraphRunState) -> AgentGraphSchedulerResult<()> {
    if let Some(status) = state.terminal_status {
        return Err(AgentGraphSchedulerError::TerminalGraph { status });
    }
    Ok(())
}

fn ensure_known_node<'a>(
    plan: &'a AgentCompiledExecutionPlan,
    node_id: &AgentCompiledNodeId,
) -> AgentGraphSchedulerResult<&'a AgentCompiledPlanNode> {
    plan.nodes
        .iter()
        .find(|node| node.node_id == *node_id)
        .ok_or_else(|| AgentGraphSchedulerError::UnknownNode {
            node_id: node_id.clone(),
        })
}

fn ensure_iterator_node<'a>(
    plan: &'a AgentCompiledExecutionPlan,
    node_id: &AgentCompiledNodeId,
) -> AgentGraphSchedulerResult<&'a AgentCompiledPlanNode> {
    let node = ensure_known_node(plan, node_id)?;
    if node.kind != AgentCompiledNodeKind::Iterator {
        return Err(AgentGraphSchedulerError::InvalidIteratorTransition {
            node_id: node_id.clone(),
            reason: "node is not an iterator".to_string(),
        });
    }
    if node.iterator_policy.is_none() {
        return Err(AgentGraphSchedulerError::InvalidIteratorTransition {
            node_id: node_id.clone(),
            reason: "iterator node is missing iterator policy".to_string(),
        });
    }
    Ok(node)
}

fn ensure_body_iterator(node: &AgentCompiledPlanNode) -> AgentGraphSchedulerResult<()> {
    if node
        .iterator_policy
        .and_then(|policy| policy.body_kind())
        .is_none()
    {
        return Err(AgentGraphSchedulerError::InvalidIteratorTransition {
            node_id: node.node_id.clone(),
            reason: "iterator has no effect body".to_string(),
        });
    }
    Ok(())
}

fn ensure_body_less_iterator(node: &AgentCompiledPlanNode) -> AgentGraphSchedulerResult<()> {
    if node
        .iterator_policy
        .and_then(|policy| policy.body_kind())
        .is_some()
    {
        return Err(AgentGraphSchedulerError::InvalidIteratorTransition {
            node_id: node.node_id.clone(),
            reason: "an iteration of an iterator with an effect body completes from its effect"
                .to_string(),
        });
    }
    Ok(())
}

/// Refuses an iterator with an effect body: its iteration, not the node,
/// completes, fails and resumes.
fn ensure_not_body_iterator(node: &AgentCompiledPlanNode) -> AgentGraphSchedulerResult<()> {
    if node.kind == AgentCompiledNodeKind::Iterator {
        ensure_body_less_iterator(node)?;
    }
    Ok(())
}

fn active_running_iteration<'a>(
    state: &'a mut AgentGraphRunState,
    node_id: &AgentCompiledNodeId,
    iteration_index: u32,
) -> AgentGraphSchedulerResult<&'a mut AgentGraphLoopInstanceState> {
    if current_iterator_iteration_index(state, node_id) != Some(iteration_index) {
        return Err(AgentGraphSchedulerError::InvalidIteratorTransition {
            node_id: node_id.clone(),
            reason: format!("iteration `{iteration_index}` is not the active iteration"),
        });
    }
    let iteration = state
        .loop_instances
        .iter_mut()
        .find(|instance| {
            instance.node_id == *node_id && instance.iteration_index == iteration_index
        })
        .expect("the active iteration exists");
    if iteration.status != AgentGraphNodeStatus::Running {
        return Err(AgentGraphSchedulerError::InvalidIteratorTransition {
            node_id: node_id.clone(),
            reason: format!(
                "iteration `{iteration_index}` is `{}`",
                iteration.status.as_label()
            ),
        });
    }
    Ok(iteration)
}

/// Cancels every unresolved node (except `failed_node_id`) and loop instance
/// of a graph that just failed, answering the nodes it changed.
fn cancel_graph_work_after_failure(
    state: &mut AgentGraphRunState,
    failed_node_id: &AgentCompiledNodeId,
    now: AgentTimestampMillis,
) -> Vec<AgentCompiledNodeId> {
    let mut excluded_node_ids = BTreeSet::new();
    excluded_node_ids.insert(failed_node_id.clone());
    let mut changed_node_ids = cancel_unresolved_nodes(state, now, &excluded_node_ids);
    changed_node_ids.extend(cancel_unresolved_loop_instances(state, now));
    changed_node_ids.sort();
    changed_node_ids.dedup();
    changed_node_ids
}

fn sorted_nodes(plan: &AgentCompiledExecutionPlan) -> Vec<&AgentCompiledPlanNode> {
    let mut nodes: Vec<_> = plan.nodes.iter().collect();
    nodes.sort_by(|left, right| left.node_id.cmp(&right.node_id));
    nodes
}

fn nodes_by_id(
    plan: &AgentCompiledExecutionPlan,
) -> BTreeMap<AgentCompiledNodeId, &AgentCompiledPlanNode> {
    plan.nodes
        .iter()
        .map(|node| (node.node_id.clone(), node))
        .collect()
}

fn incoming_edges_by_target(
    plan: &AgentCompiledExecutionPlan,
) -> BTreeMap<AgentCompiledNodeId, Vec<&AgentCompiledPlanEdge>> {
    let mut incoming = BTreeMap::<AgentCompiledNodeId, Vec<&AgentCompiledPlanEdge>>::new();
    for edge in &plan.edges {
        incoming
            .entry(edge.target_node_id.clone())
            .or_default()
            .push(edge);
    }
    for edges in incoming.values_mut() {
        edges.sort_by(|left, right| left.edge_id.cmp(&right.edge_id));
    }
    incoming
}

fn outgoing_edges_by_source(
    plan: &AgentCompiledExecutionPlan,
) -> BTreeMap<AgentCompiledNodeId, Vec<&AgentCompiledPlanEdge>> {
    let mut outgoing = BTreeMap::<AgentCompiledNodeId, Vec<&AgentCompiledPlanEdge>>::new();
    for edge in &plan.edges {
        outgoing
            .entry(edge.source_node_id.clone())
            .or_default()
            .push(edge);
    }
    for edges in outgoing.values_mut() {
        edges.sort_by(|left, right| left.edge_id.cmp(&right.edge_id));
    }
    outgoing
}

fn dependencies_satisfied(
    plan: &AgentCompiledExecutionPlan,
    state: &AgentGraphRunState,
    node: &AgentCompiledPlanNode,
    nodes: &BTreeMap<AgentCompiledNodeId, &AgentCompiledPlanNode>,
    incoming: &BTreeMap<AgentCompiledNodeId, Vec<&AgentCompiledPlanEdge>>,
) -> AgentGraphSchedulerResult<bool> {
    if plan.entry_node_ids.contains(&node.node_id) {
        return Ok(true);
    }
    let required_edges = required_incoming_edges(node, incoming);
    if node.kind == AgentCompiledNodeKind::Join {
        return join_dependencies_satisfied(state, &required_edges, nodes);
    }
    if required_edges.is_empty() {
        return optional_dependencies_satisfied(state, node, nodes, incoming);
    }
    for edge in required_edges {
        let Some(source_node) = nodes.get(&edge.source_node_id) else {
            return Err(AgentGraphSchedulerError::UnknownNode {
                node_id: edge.source_node_id.clone(),
            });
        };
        let Some(source_state) = state.node_states.get(&edge.source_node_id) else {
            return Err(AgentGraphSchedulerError::MissingNodeState {
                node_id: edge.source_node_id.clone(),
            });
        };
        if !source_satisfies_dependency(state, source_node, source_state, edge) {
            return Ok(false);
        }
    }
    Ok(true)
}

fn required_incoming_edges<'a>(
    node: &AgentCompiledPlanNode,
    incoming: &'a BTreeMap<AgentCompiledNodeId, Vec<&'a AgentCompiledPlanEdge>>,
) -> Vec<&'a AgentCompiledPlanEdge> {
    incoming
        .get(&node.node_id)
        .cloned()
        .unwrap_or_default()
        .into_iter()
        .filter(|edge| target_port_required(node, edge))
        .collect()
}

fn target_port_required(node: &AgentCompiledPlanNode, edge: &AgentCompiledPlanEdge) -> bool {
    node.input_ports
        .iter()
        .find(|port| port.port_id == edge.target_port_id)
        .is_none_or(|port| port.required)
}

fn join_dependencies_satisfied(
    state: &AgentGraphRunState,
    required_edges: &[&AgentCompiledPlanEdge],
    nodes: &BTreeMap<AgentCompiledNodeId, &AgentCompiledPlanNode>,
) -> AgentGraphSchedulerResult<bool> {
    let wait_for_any = required_edges
        .iter()
        .any(|edge| edge.merge_behavior == Some(AgentCompiledEdgeMergeBehavior::WaitForAny));
    if wait_for_any {
        return required_edges.iter().try_fold(false, |ready, edge| {
            Ok(ready || edge_source_completed(state, edge, nodes)?)
        });
    }

    let mut has_completed_source = false;
    for edge in required_edges {
        if edge_source_completed(state, edge, nodes)? {
            has_completed_source = true;
            continue;
        }
        if !edge_permanently_unsatisfied(state, edge, nodes)? {
            return Ok(false);
        }
    }
    Ok(has_completed_source)
}

fn edge_source_completed(
    state: &AgentGraphRunState,
    edge: &AgentCompiledPlanEdge,
    nodes: &BTreeMap<AgentCompiledNodeId, &AgentCompiledPlanNode>,
) -> AgentGraphSchedulerResult<bool> {
    let Some(source_node) = nodes.get(&edge.source_node_id) else {
        return Err(AgentGraphSchedulerError::UnknownNode {
            node_id: edge.source_node_id.clone(),
        });
    };
    let Some(source_state) = state.node_states.get(&edge.source_node_id) else {
        return Err(AgentGraphSchedulerError::MissingNodeState {
            node_id: edge.source_node_id.clone(),
        });
    };
    Ok(source_satisfies_dependency(
        state,
        source_node,
        source_state,
        edge,
    ))
}

fn source_satisfies_dependency(
    state: &AgentGraphRunState,
    source_node: &AgentCompiledPlanNode,
    source_state: &AgentGraphNodeState,
    edge: &AgentCompiledPlanEdge,
) -> bool {
    if !edge_is_active(state, source_node, edge) {
        return false;
    }
    matches!(
        source_state.status,
        AgentGraphNodeStatus::Completed | AgentGraphNodeStatus::Terminal
    ) || (source_node.kind == AgentCompiledNodeKind::Terminal
        && source_state.status == AgentGraphNodeStatus::Completed)
}

fn edge_is_active(
    state: &AgentGraphRunState,
    source_node: &AgentCompiledPlanNode,
    edge: &AgentCompiledPlanEdge,
) -> bool {
    if source_node.kind != AgentCompiledNodeKind::Branch {
        return true;
    }
    state
        .selected_branch_paths
        .get(&source_node.node_id)
        .is_some_and(|selected| selected.contains(&edge.edge_id))
}

fn edge_permanently_unsatisfied(
    state: &AgentGraphRunState,
    edge: &AgentCompiledPlanEdge,
    nodes: &BTreeMap<AgentCompiledNodeId, &AgentCompiledPlanNode>,
) -> AgentGraphSchedulerResult<bool> {
    let Some(source_node) = nodes.get(&edge.source_node_id) else {
        return Err(AgentGraphSchedulerError::UnknownNode {
            node_id: edge.source_node_id.clone(),
        });
    };
    let Some(source_state) = state.node_states.get(&edge.source_node_id) else {
        return Err(AgentGraphSchedulerError::MissingNodeState {
            node_id: edge.source_node_id.clone(),
        });
    };
    if matches!(
        source_state.status,
        AgentGraphNodeStatus::Skipped | AgentGraphNodeStatus::Cancelled
    ) {
        return Ok(true);
    }
    if source_node.kind == AgentCompiledNodeKind::Branch {
        return Ok(state
            .selected_branch_paths
            .get(&source_node.node_id)
            .map_or(
                matches!(
                    source_state.status,
                    AgentGraphNodeStatus::Completed | AgentGraphNodeStatus::Terminal
                ),
                |selected| !selected.contains(&edge.edge_id),
            ));
    }
    Ok(false)
}

fn transition_node(
    state: &mut AgentGraphRunState,
    node_id: &AgentCompiledNodeId,
    expected: AgentGraphNodeStatus,
    next: AgentGraphNodeStatus,
    now: AgentTimestampMillis,
    apply: impl FnOnce(&mut AgentGraphNodeState),
) -> AgentGraphSchedulerResult<()> {
    let node_state = state.node_states.get_mut(node_id).ok_or_else(|| {
        AgentGraphSchedulerError::MissingNodeState {
            node_id: node_id.clone(),
        }
    })?;
    if node_state.status != expected {
        return Err(AgentGraphSchedulerError::InvalidNodeTransition {
            node_id: node_id.clone(),
            from: node_state.status,
            to: next,
        });
    }
    node_state.status = next;
    node_state.updated_at = now;
    apply(node_state);
    state.scheduler_revision += 1;
    state.blocked_reason = None;
    Ok(())
}

fn ensure_node_status(
    state: &AgentGraphRunState,
    node_id: &AgentCompiledNodeId,
    expected: AgentGraphNodeStatus,
    next: AgentGraphNodeStatus,
) -> AgentGraphSchedulerResult<()> {
    let node_state = state.node_states.get(node_id).ok_or_else(|| {
        AgentGraphSchedulerError::MissingNodeState {
            node_id: node_id.clone(),
        }
    })?;
    if node_state.status != expected {
        return Err(AgentGraphSchedulerError::InvalidNodeTransition {
            node_id: node_id.clone(),
            from: node_state.status,
            to: next,
        });
    }
    Ok(())
}

fn ensure_node_wait_reason(
    state: &AgentGraphRunState,
    node_id: &AgentCompiledNodeId,
    expected: AgentGraphWaitReason,
) -> AgentGraphSchedulerResult<()> {
    let node_state = state.node_states.get(node_id).ok_or_else(|| {
        AgentGraphSchedulerError::MissingNodeState {
            node_id: node_id.clone(),
        }
    })?;
    if node_state.status != AgentGraphNodeStatus::Waiting {
        return Err(AgentGraphSchedulerError::InvalidNodeTransition {
            node_id: node_id.clone(),
            from: node_state.status,
            to: AgentGraphNodeStatus::Completed,
        });
    }
    if node_state.wait_reason != Some(expected) {
        return Err(AgentGraphSchedulerError::InvalidNodeTransition {
            node_id: node_id.clone(),
            from: node_state.status,
            to: AgentGraphNodeStatus::Completed,
        });
    }
    Ok(())
}

fn current_iterator_iteration_index(
    state: &AgentGraphRunState,
    node_id: &AgentCompiledNodeId,
) -> Option<u32> {
    state
        .loop_instances
        .iter()
        .filter(|instance| {
            instance.node_id == *node_id
                && matches!(
                    instance.status,
                    AgentGraphNodeStatus::Pending | AgentGraphNodeStatus::Running
                )
        })
        .map(|instance| instance.iteration_index)
        .min()
}

fn next_iterator_iteration_index(state: &AgentGraphRunState, node_id: &AgentCompiledNodeId) -> u32 {
    state
        .loop_instances
        .iter()
        .filter(|instance| instance.node_id == *node_id)
        .map(|instance| instance.iteration_index)
        .max()
        .map_or(0, |iteration_index| iteration_index.saturating_add(1))
}

fn cancel_unresolved_nodes(
    state: &mut AgentGraphRunState,
    now: AgentTimestampMillis,
    excluded_node_ids: &BTreeSet<AgentCompiledNodeId>,
) -> Vec<AgentCompiledNodeId> {
    let mut changed_node_ids = Vec::new();
    for (node_id, node_state) in &mut state.node_states {
        if excluded_node_ids.contains(node_id) || !node_status_is_unresolved(node_state.status) {
            continue;
        }
        node_state.status = AgentGraphNodeStatus::Cancelled;
        node_state.dependencies_ready = false;
        node_state.updated_at = now;
        node_state.completed_at = Some(now);
        node_state.wait_reason = None;
        node_state.error_code = None;
        changed_node_ids.push(node_id.clone());
    }
    changed_node_ids
}

fn cancel_unresolved_loop_instances(
    state: &mut AgentGraphRunState,
    now: AgentTimestampMillis,
) -> Vec<AgentCompiledNodeId> {
    let mut changed_node_ids = Vec::new();
    for loop_instance in &mut state.loop_instances {
        if !node_status_is_unresolved(loop_instance.status) {
            continue;
        }
        loop_instance.status = AgentGraphNodeStatus::Cancelled;
        loop_instance.completed_at = Some(now);
        changed_node_ids.push(loop_instance.node_id.clone());
    }
    changed_node_ids
}

fn node_status_is_unresolved(status: AgentGraphNodeStatus) -> bool {
    matches!(
        status,
        AgentGraphNodeStatus::Pending
            | AgentGraphNodeStatus::Runnable
            | AgentGraphNodeStatus::Running
            | AgentGraphNodeStatus::Waiting
    )
}

fn validate_branch_selection<I, E>(
    plan: &AgentCompiledExecutionPlan,
    branch_node_id: &AgentCompiledNodeId,
    selected_edge_ids: I,
) -> AgentGraphSchedulerResult<Vec<AgentCompiledEdgeId>>
where
    I: IntoIterator<Item = E>,
    E: Into<AgentCompiledEdgeId>,
{
    let mut selected_edge_ids: Vec<_> = selected_edge_ids.into_iter().map(Into::into).collect();
    selected_edge_ids.sort();
    selected_edge_ids.dedup();
    if selected_edge_ids.is_empty() {
        return Err(AgentGraphSchedulerError::InvalidBranchSelection {
            node_id: branch_node_id.clone(),
            reason: "at least one outgoing edge must be selected".to_string(),
        });
    }

    let outgoing = outgoing_edges_by_source(plan);
    let valid_edge_ids: BTreeSet<_> = outgoing
        .get(branch_node_id)
        .cloned()
        .unwrap_or_default()
        .into_iter()
        .map(|edge| edge.edge_id.clone())
        .collect();
    for edge_id in &selected_edge_ids {
        if !valid_edge_ids.contains(edge_id) {
            return Err(AgentGraphSchedulerError::InvalidBranchSelection {
                node_id: branch_node_id.clone(),
                reason: format!("edge `{edge_id}` is not an outgoing branch edge"),
            });
        }
    }
    Ok(selected_edge_ids)
}

fn propagate_skips(
    plan: &AgentCompiledExecutionPlan,
    state: &mut AgentGraphRunState,
    now: AgentTimestampMillis,
) -> AgentGraphSchedulerResult<Vec<AgentCompiledNodeId>> {
    let incoming = incoming_edges_by_target(plan);
    let nodes = nodes_by_id(plan);
    let mut changed_node_ids = Vec::new();

    loop {
        let mut skipped_this_pass = Vec::new();
        for node in sorted_nodes(plan) {
            let Some(node_state) = state.node_states.get(&node.node_id) else {
                return Err(AgentGraphSchedulerError::MissingNodeState {
                    node_id: node.node_id.clone(),
                });
            };
            if node_state.status != AgentGraphNodeStatus::Pending
                || plan.entry_node_ids.contains(&node.node_id)
            {
                continue;
            }
            if node_should_skip(state, node, &nodes, &incoming)? {
                skipped_this_pass.push(node.node_id.clone());
            }
        }

        if skipped_this_pass.is_empty() {
            break;
        }

        for node_id in skipped_this_pass {
            let Some(node_state) = state.node_states.get_mut(&node_id) else {
                return Err(AgentGraphSchedulerError::MissingNodeState {
                    node_id: node_id.clone(),
                });
            };
            if node_state.status != AgentGraphNodeStatus::Pending {
                continue;
            }
            node_state.status = AgentGraphNodeStatus::Skipped;
            node_state.dependencies_ready = false;
            node_state.updated_at = now;
            node_state.completed_at = Some(now);
            node_state.wait_reason = None;
            node_state.error_code = None;
            changed_node_ids.push(node_id);
        }
    }

    changed_node_ids.sort();
    changed_node_ids.dedup();
    Ok(changed_node_ids)
}

fn node_should_skip(
    state: &AgentGraphRunState,
    node: &AgentCompiledPlanNode,
    nodes: &BTreeMap<AgentCompiledNodeId, &AgentCompiledPlanNode>,
    incoming: &BTreeMap<AgentCompiledNodeId, Vec<&AgentCompiledPlanEdge>>,
) -> AgentGraphSchedulerResult<bool> {
    let required_edges = required_incoming_edges(node, incoming);
    if node.kind == AgentCompiledNodeKind::Join {
        if required_edges.is_empty() {
            return Ok(false);
        }
        if required_edges.iter().try_fold(false, |completed, edge| {
            Ok(completed || edge_source_completed(state, edge, nodes)?)
        })? {
            return Ok(false);
        }
        return required_edges.iter().try_fold(true, |all_blocked, edge| {
            Ok(all_blocked && edge_permanently_unsatisfied(state, edge, nodes)?)
        });
    }
    if required_edges.is_empty() {
        return optional_dependencies_blocked(state, node, nodes, incoming);
    }
    required_edges.iter().try_fold(false, |should_skip, edge| {
        Ok(should_skip || edge_permanently_unsatisfied(state, edge, nodes)?)
    })
}

/// Evaluates readiness for a non-entry, non-join node that has no *required*
/// incoming edges (its incoming edges, if any, all target optional ports).
///
/// Such a node becomes ready once every incoming edge has settled — each source
/// either completed or is permanently unsatisfied — and at least one incoming
/// edge produced a usable result. A node with no incoming edges at all (an
/// unreachable non-entry node) is never ready; [`node_should_skip`] skips it
/// instead. This keeps an optional-only-input node (including a `Terminal` node
/// reached through an optional port) from stalling forever in `Pending`.
fn optional_dependencies_satisfied(
    state: &AgentGraphRunState,
    node: &AgentCompiledPlanNode,
    nodes: &BTreeMap<AgentCompiledNodeId, &AgentCompiledPlanNode>,
    incoming: &BTreeMap<AgentCompiledNodeId, Vec<&AgentCompiledPlanEdge>>,
) -> AgentGraphSchedulerResult<bool> {
    let edges = incoming
        .get(&node.node_id)
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    let mut any_satisfied = false;
    for edge in edges {
        if edge_source_completed(state, edge, nodes)? {
            any_satisfied = true;
        } else if !edge_permanently_unsatisfied(state, edge, nodes)? {
            return Ok(false);
        }
    }
    Ok(any_satisfied)
}

/// Decides whether a non-entry, non-join node with no *required* incoming edges
/// should be skipped: it is skipped when every incoming edge is permanently
/// unsatisfied (vacuously true when the node has no incoming edges at all, i.e.
/// it is unreachable). This is the skip counterpart of
/// [`optional_dependencies_satisfied`]; together they guarantee such a node
/// always resolves to runnable or skipped rather than stalling in `Pending`.
fn optional_dependencies_blocked(
    state: &AgentGraphRunState,
    node: &AgentCompiledPlanNode,
    nodes: &BTreeMap<AgentCompiledNodeId, &AgentCompiledPlanNode>,
    incoming: &BTreeMap<AgentCompiledNodeId, Vec<&AgentCompiledPlanEdge>>,
) -> AgentGraphSchedulerResult<bool> {
    let edges = incoming
        .get(&node.node_id)
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    for edge in edges {
        if !edge_permanently_unsatisfied(state, edge, nodes)? {
            return Ok(false);
        }
    }
    Ok(true)
}

fn runnable_nodes_from_state(state: &AgentGraphRunState) -> Vec<AgentCompiledNodeId> {
    if state.terminal_status.is_some() {
        return Vec::new();
    }
    state
        .node_states
        .iter()
        .filter_map(|(node_id, node)| {
            (node.status == AgentGraphNodeStatus::Runnable).then_some(node_id.clone())
        })
        .collect()
}
