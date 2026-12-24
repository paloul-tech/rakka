# Deployment Work Gate Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Let a deployment hold new runs at the assignment decision, cap what each run may spend, and refuse a creation instead of holding it when the caller asks (issue #305, items 1–3).

**Architecture:** A deployment-supplied `AgentWorkGate` is asked beside the agent read on the two readiness paths of the task entity. Its answer (start with ceilings, hold with a code, or a fault) travels beside `AgentAssignmentReadiness` into the pure `decide_assignment`, which holds after the agent's own refusals and the assignments-used-up check, and composes the deployment's ceilings with the agent's by minimum. A fault skips the decision everywhere except the new `CreateUnlessHeld` command. The gate is optional wiring on the task store, the sharded entity and its settings, and the A2A service.

**Tech Stack:** Rust 1.88 workspace; `rakka-agent`, `rakka-a2a`; tokio tests over in-memory durable stores.

**Spec:** `docs/superpowers/specs/2026-12-24-deployment-work-gate-design.md` (read it with this plan; line numbers there are at `6bc17aa5`).

## Global Constraints

- MSRV 1.88. `unsafe_code = "forbid"`, `missing_docs` warns and validation runs clippy with `-D warnings`: every public item gets a doc comment.
- New stable codes, never changed once shipped: refusal reason / creation error `work-held`; gate fault `task-work-gate-failed`.
- New metric: `rakka.agent.work_gate.faults`, Counter, unit `{fault}`, no labels.
- Hold code bound: non-empty, at most 64 bytes, only `a-z`, `0-9`, `-`. Anything else is a fault.
- A gate error's message is bounded like a refusal detail (`AGENT_TASK_DETAIL_MAX_LENGTH`).
- Nothing from the task's content or any credential goes into `AgentWorkRequest`, a log line, a metric or a stored record.
- Stack rule (issue #162): no large future added inline on the settle pass; the gate's future is boxed by its trait. Do not box an existing door without grepping for `size_of_val` first.
- Task record version: `CURRENT_AGENT_TASK_STATE_SCHEMA_VERSION` becomes 3; the task kind reads versions 1 to 3; only a `last_refusal` with `WorkHeld` stamps 3. The cap attribution is never stamped.
- Run tests per crate (`cargo test -p <crate> --all-features --test <file>`), never the one-shot workspace test. Never add `-D warnings` to the doc build.
- Between tasks the controller runs `pgrep -fl 'cargo|rustc'` on its own, reads it, then `cargo clean` (owner rule; disk pressure). Never mid-task.
- Commit messages end with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.

## Review Focus

1. **A hold code that changes between passes** (the host renames its reason): one new `AssignmentRefused` row per change, none while it stays the same. Test in Task 2.
2. **A "start" whose cost ceiling is 0**: the run starts, its first model call is granted nothing, and the task records `cap_stop_bound_by = Deployment`. Test in Task 4.
3. **A gate that holds a delegated child** (the host never does, but it is the host's policy): the child is held like root work, and the parent's delegation stays open rather than failing. Test in Task 8.
4. **A retry after a failed run** (`max_run_retries > 0`): the gate is asked again with origin `Root`, and the new run takes the cap in force at that moment. Test in Task 4.
5. **No gate wired**: behaviour is exactly today's, and `CreateUnlessHeld` is `Create`. The existing suites passing proves most of it; one explicit test pins the command. Test in Task 6.

---

## File Map

- **Create** `crates/rakka-agent/src/work_gate.rs`: the gate trait, request, origin, admission, error, hold-code check, the crate-private answer type.
- **Modify** `crates/rakka-agent/src/definition.rs`: `AgentBudgetCeilings::narrowed_to`.
- **Modify** `crates/rakka-agent/src/budget.rs`: `AgentRunCapBinder`, the escrow child's `cap_bound_by`, `open_child_with_attributed_cap`.
- **Modify** `crates/rakka-agent/src/task.rs`: refusal reason, errors, store wiring, origin, asking, decision order, cap composition, cap-stop attribution, `CreateUnlessHeld`, the seal, sharded entity and settings wiring.
- **Modify** `crates/rakka-agent/src/schema.rs`: task version 3 and its 1–3 window.
- **Modify** `crates/rakka-agent/src/query.rs`: `AgentGoalTaskNode::cap_stop_bound_by`.
- **Modify** `crates/rakka-agent/src/observability.rs`: the fault counter and its catalogue entry.
- **Modify** `crates/rakka-agent/src/testkit.rs`: `ScriptedWorkGate`, `install_work_gate` on the in-process task transport and the wake delivery.
- **Modify** `crates/rakka-agent/src/lib.rs`: exports.
- **Modify** `crates/rakka-a2a/src/agents/service.rs`: `with_work_gate`, applied in `task_store`.
- **Tests:** create `crates/rakka-agent/tests/work_gate.rs`; extend `tests/common/mod.rs`, `tests/agent_budgets_bind_runs.rs`, `tests/task_state_version.rs`, `tests/task_entity.rs`, `tests/team_claim_assignment.rs`, `crates/rakka-a2a/tests/agents_surface.rs`, `crates/rakka-a2a/tests/collaboration_surface.rs`.
- **Docs:** `docs/rakka-agents.md`, `docs/rakka-compatibility.md`, `docs/rakka-agent-observability-catalogue.md`, `CHANGELOG.md`.

---

### Task 1: The gate's public types and the scripted test gate

**Files:**
- Create: `crates/rakka-agent/src/work_gate.rs`
- Modify: `crates/rakka-agent/src/definition.rs` (beside `AgentBudgetCeilings`, `:420`)
- Modify: `crates/rakka-agent/src/testkit.rs`
- Modify: `crates/rakka-agent/src/lib.rs`

**Interfaces:**
- Produces (all `pub`, exported from `rakka_agent`):
  - `pub type AgentWorkGateFuture<'a> = Pin<Box<dyn Future<Output = Result<AgentWorkAdmission, AgentWorkGateError>> + Send + 'a>>;`
  - `pub trait AgentWorkGate: Send + Sync { fn admit<'a>(&'a self, request: &'a AgentWorkRequest) -> AgentWorkGateFuture<'a>; }`
  - `#[non_exhaustive] #[derive(Debug, Clone, PartialEq, Eq)] pub struct AgentWorkRequest { pub task: AgentTaskScope, pub agent: AgentId, pub origin: AgentWorkOrigin }` with `pub fn new(task, agent, origin) -> Self`.
  - `#[non_exhaustive] #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)] pub enum AgentWorkOrigin { Root, DelegatedChild, Epoch, HandoffTarget, TeamClaim }` with `pub const fn as_label(self) -> &'static str` (`root`, `delegated-child`, `epoch`, `handoff-target`, `team-claim`).
  - `#[non_exhaustive] #[derive(Debug, Clone, PartialEq, Eq)] pub enum AgentWorkAdmission { Start { ceilings: AgentBudgetCeilings }, Hold { code: String } }`.
  - `#[derive(Debug, Clone, PartialEq, Eq)] pub struct AgentWorkGateError` with `pub fn new(message: impl Into<String>) -> Self` (bounds the message to `AGENT_TASK_DETAIL_MAX_LENGTH` on a char boundary) and `pub fn message(&self) -> &str`; implements `Display` and `std::error::Error`.
  - `pub const AGENT_WORK_HOLD_CODE_MAX_BYTES: usize = 64;`
  - `pub const AGENT_WORK_HELD_CODE: &str = "work-held";`
  - `pub fn validate_work_hold_code(code: &str) -> Result<(), AgentWorkGateError>`.
  - `impl AgentBudgetCeilings { pub fn narrowed_to(&self, other: &Self) -> Self }`: per field, the smaller of two `Some`, else whichever is `Some`.
  - Testkit: `pub enum ScriptedWorkAnswer { Start(AgentBudgetCeilings), Hold(String), Fail(String) }`; `pub struct ScriptedWorkGate` with `pub fn new(default: ScriptedWorkAnswer) -> Arc<Self>`, `pub fn starting() -> Arc<Self>` (start, unbounded), `pub fn answer(&self, answer: ScriptedWorkAnswer)` (sets the default and clears per-origin answers), `pub fn answer_for(&self, origin: AgentWorkOrigin, answer: ScriptedWorkAnswer)`, `pub fn requests(&self) -> Vec<AgentWorkRequest>`, `pub fn calls(&self) -> usize`; `impl AgentWorkGate for ScriptedWorkGate` (records the request, then answers the per-origin answer or the default; `Fail` answers `Err(AgentWorkGateError::new(..))`).
- Crate-private, in `work_gate.rs`: `pub(crate) enum AgentWorkAnswer { NotAsked, Start(AgentBudgetCeilings), Hold(String), Fault(String) }` with `pub(crate) fn deployment_ceilings(&self) -> Option<&AgentBudgetCeilings>` and `pub(crate) fn is_fault(&self) -> bool`.

- [ ] **Step 1: Write the failing unit tests** (inline `#[cfg(test)]` in `work_gate.rs` and `definition.rs`)

```rust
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

#[test]
fn ceilings_narrow_by_minimum_per_dimension() {
    let agent = AgentBudgetCeilings { max_cost_micros: Some(500), max_tool_calls: Some(3), ..AgentBudgetCeilings::unbounded() };
    let deployment = AgentBudgetCeilings { max_cost_micros: Some(200), max_tokens: Some(1_000), ..AgentBudgetCeilings::unbounded() };
    let narrowed = agent.narrowed_to(&deployment);
    assert_eq!(narrowed.max_cost_micros, Some(200));
    assert_eq!(narrowed.max_tool_calls, Some(3));
    assert_eq!(narrowed.max_tokens, Some(1_000));
    assert_eq!(narrowed.max_wall_clock_millis, None);
    assert_eq!(agent.narrowed_to(&AgentBudgetCeilings::unbounded()), agent);
}
```

And in `testkit.rs`'s tests: `the_scripted_gate_answers_per_origin_and_records_requests`: default `Hold("monthly-allowance")`, `answer_for(DelegatedChild, Start(unbounded))`; a `Root` request answers `Hold { code: "monthly-allowance" }`, a `DelegatedChild` request answers `Start`, `calls() == 2`, `requests()` holds both in order; `answer(Fail("down"))` makes both origins answer `Err` whose message is `"down"`.

- [ ] **Step 2: Run them to see them fail**

Run: `cargo test -p rakka-agent --all-features --lib work_gate` and `cargo test -p rakka-agent --all-features --lib ceilings_narrow`
Expected: compile errors (types not defined).

- [ ] **Step 3: Implement the types listed under Interfaces**

`work_gate.rs` gets a module doc explaining the gate's contract: asked before a decision that would assign a run; must bound its own latency, because the task waits on it; sees no task content.

- [ ] **Step 4: Run the tests to see them pass**

Same commands. Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add crates/rakka-agent/src/work_gate.rs crates/rakka-agent/src/definition.rs crates/rakka-agent/src/testkit.rs crates/rakka-agent/src/lib.rs
git commit -m "The work gate's public types and a scripted test gate (issue #305)"
```

---

### Task 2: Wire the gate into the task store and hold at the decision

**Files:**
- Modify: `crates/rakka-agent/src/task.rs` (refusal reason `:2730`; `read_readiness` `:14684`; `resolve_readiness` `:14598`; `transition` `:16122`; settle `decide_assignment` `:16021`; free `decide_assignment` `:10990`; `pending_assignment_refusal` `:10823`; `with_wake_timers` `:13737` as the model)
- Modify: `crates/rakka-agent/src/testkit.rs` (`InProcessTaskEntityTransport`, `:884`; the wake delivery with `apply_once`, `:1495`)
- Modify: `crates/rakka-agent/tests/common/mod.rs`
- Create: `crates/rakka-agent/tests/work_gate.rs`
- Modify: `crates/rakka-agent/tests/team_claim_assignment.rs`

**Interfaces:**
- Consumes: Task 1's types.
- Produces:
  - `AgentAssignmentRefusalReason::WorkHeld` with `code() == "work-held"`.
  - `impl AgentTaskEntityStore { pub fn with_work_gate(self, gate: Arc<dyn AgentWorkGate>) -> Self }`.
  - Testkit: `InProcessTaskEntityTransport::install_work_gate(&self, gate: Arc<dyn AgentWorkGate>)` and the same on the wake delivery, following `install_segments`.
  - Fixture: `pub work_gate: Option<Arc<dyn AgentWorkGate>>` and `pub fn with_work_gate(self, gate: Arc<dyn AgentWorkGate>) -> Self`, which installs on the task transport and wake delivery. Every task-store construction site in `common/mod.rs` that applies `with_segments` also applies the gate (a small helper that wires one store is fine).
  - Crate-private: `struct AssignmentInputs { readiness: AgentAssignmentReadiness, work: AgentWorkAnswer }`; `fn work_origin(task: &AgentTask) -> AgentWorkOrigin`; `fn creation_work_origin(creation: &AgentTaskCreation) -> AgentWorkOrigin`; `async fn ask_work_gate(&self, agent: &AgentId, origin: AgentWorkOrigin) -> AgentWorkAnswer`; `decide_assignment(state, readiness, work: &AgentWorkAnswer, now)`; `pending_assignment_refusal(task, readiness, work)`.

Decisions this task implements (spec, "Where it is asked" and "What the decision does with the answer"):
- Origin, first match wins: handoff pending → `HandoffTarget`; team claim pending → `TeamClaim`; `is_epoch` (`:9074`) or a creation's `wake` → `Epoch`; `delegation` or `parent` set → `DelegatedChild`; else `Root`. `RecordHandoff` is `HandoffTarget`.
- Asked when a gate is wired, `readiness.refusal()` is `None`, and the task is handing off, being claimed, or has assignments left (`task.assignments < task.definition.limits.max_assignments`; a creation always has). Otherwise `NotAsked`.
- `ask_work_gate` maps `Ok(Start)` → `Start`, `Ok(Hold { code })` with a valid code → `Hold(code)`, and an error or invalid code → `Fault(message)`. (Task 5 adds the warning and counter.)
- `decide_assignment` order: agent refusals; team-coordination door; assignments exhausted; **hold** (`HandoffTarget` → `resolve_handoff_refusal(state, AGENT_WORK_HELD_CODE, now)`; `TeamClaim` → `resolve_team_claim_refusal(state, AGENT_WORK_HELD_CODE, now)`; otherwise `refuse_assignment(state, readiness, WorkHeld, code, now)`, with no call to `apply_goal_exhaustion`); budget check; assignment. A `Fault` never reaches it (`debug_assert!`); Task 5 makes the callers skip.
- `pending_assignment_refusal` mirrors that order: a hold on a task's own assignment reports `(WorkHeld, code)`; a hold on a pending handoff or claim reports `None`.
- This task passes `Start` ceilings through untouched; Task 4 composes them.

- [ ] **Step 1: Write the failing tests** in `crates/rakka-agent/tests/work_gate.rs` (module doc: issue #305; every test drives real entities over durable stores)

```rust
#[tokio::test]
async fn a_held_task_spends_no_assignment_and_a_later_pass_writes_nothing() {
    let gate = ScriptedWorkGate::new(ScriptedWorkAnswer::Hold("monthly-allowance".into()));
    let fx = Fixture::new(/* the default adapter */).with_work_gate(gate.clone());
    fx.instantiate_agent().await;
    fx.create_task().await;
    let task = fx.task_snapshot().await; // or the file's existing snapshot helper
    assert_eq!(task.status, AgentTaskStatus::Created);
    assert_eq!(task.assignment_generation.get(), 0);
    let refusal = task.last_refusal.expect("the hold is on record");
    assert_eq!(refusal.reason, AgentAssignmentRefusalReason::WorkHeld);
    assert_eq!(refusal.detail, "monthly-allowance");
    assert_eq!(gate.requests()[0].origin, AgentWorkOrigin::Root);
    let (revision, history) = (task_revision(&fx).await, task_history(&fx).await);
    fx.settle().await;
    assert_eq!(task_revision(&fx).await, revision);
    assert_eq!(task_history(&fx).await, history);
}

#[tokio::test]
async fn a_settle_pass_alone_starts_a_held_task_when_the_gate_opens() { /* hold, then gate.answer(Start(unbounded)), settle: generation 1, status Assigned or InProgress */ }

#[tokio::test]
async fn a_changed_hold_code_is_recorded_once_per_change() { /* Review Focus 1: Hold("a"), settle, Hold("b"), settle, settle: exactly two AssignmentRefused rows, details "work-held: a" and "work-held: b" */ }

#[tokio::test]
async fn the_agents_own_refusal_comes_first_and_the_gate_is_not_asked() { /* suspended agent: last_refusal AgentNotActive, gate.calls() == 0 */ }

#[tokio::test]
async fn a_terminated_agents_task_still_cancels_under_a_hold() { /* terminal_reason CancellationRequested { reason: "agent-terminated" } */ }

#[tokio::test]
async fn a_human_owned_task_never_asks_the_gate() { /* gate.calls() == 0 */ }

#[tokio::test]
async fn an_epoch_is_asked_with_the_epoch_origin() { /* continuous root admits a wake; the epoch task's request has origin Epoch */ }

#[tokio::test]
async fn a_hold_on_a_handoff_resolves_it_refused_work_held() { /* handoff target held: handoff status refused with code "work-held", source resumes */ }

#[tokio::test]
async fn a_goal_deadline_ends_a_held_task() { /* held goal task past its deadline ends as a passed deadline ends it today */ }

#[tokio::test]
async fn a_held_task_does_not_apply_its_goals_exhaustion_policy() { /* the goal_budget.rs permanent-exhaustion setup, under a hold: goal stays Active, last_refusal WorkHeld */ }

#[tokio::test]
async fn exhausted_assignments_end_the_task_even_when_the_gate_would_hold() { /* setup from task_entity.rs's RunAcceptanceProbe::refusing; switch to Hold before the decision that finds the limit: terminal_reason AssignmentsExhausted, and that decision did not ask the gate */ }
```

Models for the setups: `agent_terminate.rs` (`create_handoff_task`, terminated agent), `goal_budget.rs` (permanent exhaustion), `goal_contract.rs` (deadline), `task_entity.rs:776` (`RunAcceptanceProbe::refusing`). If the exhausted case needs `task_entity.rs`'s own fixture, put that one test there.

In `team_claim_assignment.rs`: `a_hold_on_a_team_claim_resolves_the_claim_refused_work_held`: the claim's result carries code `work-held`, and the request's origin is `TeamClaim`.

- [ ] **Step 2: Run them to see them fail**

Run: `cargo test -p rakka-agent --all-features --test work_gate` and `--test team_claim_assignment`
Expected: compile errors (`with_work_gate`, `WorkHeld` not defined).

- [ ] **Step 3: Implement the store wiring, origin, asking and decision order as listed above.** Update the rustdoc of `refuse_assignment`, `decide_assignment`, `pending_assignment_refusal` and `AgentAssignmentRefusal` to name the hold.

- [ ] **Step 4: Run the new tests, then the suites that drive the decision**

Run: `cargo test -p rakka-agent --all-features --test work_gate --test team_claim_assignment --test task_entity --test agent_terminate --test agent_budgets_bind_runs --test autonomy_admission --test goal_budget`
Expected: all PASS; no gate wired means no behaviour change.

- [ ] **Step 5: Commit**

```bash
git commit -am "A held task waits at its assignment decision (issue #305)"
```
(`git add` the new test file first.)

---

### Task 3: Record version 3 for a hold, and a task read window of 1 to 3

**Files:**
- Modify: `crates/rakka-agent/src/schema.rs` (`:66-89`; `n_plus_one` `:700-724`)
- Modify: `crates/rakka-agent/src/task.rs` (`seal` `:13358`; `holds_version_2_content` `:13369`)
- Modify: `crates/rakka-agent/tests/task_state_version.rs`
- Modify: `docs/rakka-compatibility.md` (the schema-version table row for `agent-task-state`, held by `compatibility_currency.rs::every_durable_record_schema_version_is_documented_and_current`)

**Interfaces:**
- Consumes: `AgentAssignmentRefusalReason::WorkHeld` (Task 2).
- Produces: `CURRENT_AGENT_TASK_STATE_SCHEMA_VERSION == 3`. Crate-private `fn holds_version_3_content(task: &AgentTask) -> bool` (true when `last_refusal` has reason `WorkHeld`). The default `AgentSchemaPolicy` gives `AgentRecordKind::TaskState` the window `new(CURRENT_AGENT_TASK_STATE_SCHEMA_VERSION, StateSchemaVersion::new(1))`, beside the run state and escrow ledger exceptions.

- [ ] **Step 1: Write the failing tests** in `task_state_version.rs`

```rust
#[tokio::test]
async fn a_held_task_is_stored_at_version_3() { /* gate holds; version_of(&stored(&fx).await) == 3 */ }

#[tokio::test]
async fn a_version_2_build_refuses_a_version_3_task() { /* a policy whose TaskState window is new(2, 1) refuses the held record with the schema error */ }

#[tokio::test]
async fn version_1_and_version_2_records_still_load_under_the_default_policy() { /* a v1 record and a v2 record (retry content) both recover and keep their versions on a plain write */ }

#[tokio::test]
async fn the_seal_stamps_2_for_retry_content_and_3_only_for_a_hold() { /* use `sealed`/`edited`: retry content → 2; WorkHeld last_refusal → 3; a v3 record keeps 3 when the hold is replaced */ }
```

Existing tests that assert `CURRENT_AGENT_TASK_STATE_SCHEMA_VERSION` is 2 (for example `a_version_1_build_refuses_a_version_2_task`) are updated to name version 2 explicitly rather than the constant.

- [ ] **Step 2: Run them to see them fail**

Run: `cargo test -p rakka-agent --all-features --test task_state_version`
Expected: the version-3 tests fail.

- [ ] **Step 3: Implement**: bump the constant and rewrite its rustdoc (version 3 adds the hold); widen the window and extend the `n_plus_one` comment; `seal` raises to 3 for version-3 content, else to 2 for version-2 content, never lowering.

- [ ] **Step 4: Run the tests and the currency suite**

Run: `cargo test -p rakka-agent --all-features --test task_state_version --test compatibility_currency`
Expected: PASS after the compatibility table row says 3.

- [ ] **Step 5: Commit** (`"A held task's record is stamped version 3; tasks read 1 to 3 (issue #305)"`)

---

### Task 4: The deployment's cap, composed by minimum and attributed

**Files:**
- Modify: `crates/rakka-agent/src/budget.rs` (`AgentChildEscrow` `:801`; `open_child_with_cap` `:978`)
- Modify: `crates/rakka-agent/src/task.rs` (`agent_bound_request` `:10846`, `agent_bound_limits` `:10859`, `agent_run_cap` `:10880`, the decision's escrow opening `:11120` area, the cap-stop branch `:11974-11985`, `AgentTask` `:4251`, `AgentTaskSnapshot` `:5010`)
- Modify: `crates/rakka-agent/src/query.rs` (`AgentGoalTaskNode` `:1538-1606`, assembly `:2842`)
- Modify: `crates/rakka-agent/tests/agent_budgets_bind_runs.rs`

**Interfaces:**
- Consumes: `AgentWorkAnswer::deployment_ceilings`, `AgentBudgetCeilings::narrowed_to`.
- Produces:
  - `#[non_exhaustive] #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)] #[serde(rename_all = "kebab-case")] pub enum AgentRunCapBinder { Agent, Deployment, Both }` with `as_label`.
  - `AgentChildEscrow`: field `cap_bound_by: BTreeMap<AgentBudgetDimension, AgentRunCapBinder>`, `#[serde(default, skip_serializing_if = "BTreeMap::is_empty")]`, holding only non-`Agent` entries; `pub fn cap_bound_by(&self, dimension: AgentBudgetDimension) -> AgentRunCapBinder` (absent → `Agent`).
  - `AgentEscrowLedger::open_child_with_attributed_cap(&mut self, child: AgentEscrowChildId, request: &AgentBudgetAllocation, cap: Option<AgentBudgetAllocation>, bound_by: BTreeMap<AgentBudgetDimension, AgentRunCapBinder>) -> AgentEscrowResult<AgentBudgetAllocation>`; `open_child_with_cap` calls it with an empty map. `Agent` entries are dropped before storing.
  - `AgentTask::cap_stop_bound_by: Option<AgentRunCapBinder>` (`#[serde(default, skip_serializing_if = "Option::is_none")]`, stored only for `Deployment` or `Both`).
  - `AgentTaskSnapshot::cap_stop_bound_by` and `AgentGoalTaskNode::cap_stop_bound_by`, both `Option<AgentRunCapBinder>`, resolved: `Some(stored binder or Agent)` when `agent_cap_stop` is set, `None` otherwise.
  - Crate-private signatures: `agent_bound_request(task, ceilings: &AgentBudgetCeilings)`, `agent_bound_limits(task, ceilings: &AgentBudgetCeilings)`, `agent_run_cap(task, agent: &AgentBudgetCeilings, deployment: Option<&AgentBudgetCeilings>) -> Option<(AgentBudgetAllocation, BTreeMap<AgentBudgetDimension, AgentRunCapBinder>)>`, where the decision passes `readiness.budgets.narrowed_to(deployment)` to the first two.

Binder rule per capped dimension, with `a` the agent's figure and `p` the deployment's: `p` absent or `a < p` → `Agent`; `a` absent or `p < a` → `Deployment`; equal → `Both`. The "can it bind" test in `agent_run_cap` uses the smaller figure, unchanged otherwise.

The cap-stop branch sets `task.cap_stop_bound_by` alongside `task.agent_cap_stop`: `None` for `Agent`, else the binder of the dimension the run ran out of, read from the run's escrow child.

- [ ] **Step 1: Write the failing tests** in `agent_budgets_bind_runs.rs` (extend its module doc: issue #305)

```rust
#[tokio::test]
async fn a_run_with_no_cost_limit_takes_the_deployments_cap() { /* agent and task unbounded in cost; gate Start(max_cost_micros: 300); the run's grant and its escrow cap say 300 */ }

#[tokio::test]
async fn a_lower_limit_of_its_own_keeps_its_own_figure() { /* agent caps cost at 100, deployment 300: grant 100, binder Agent */ }

#[tokio::test]
async fn a_task_waiting_while_the_cap_changes_takes_the_new_cap() { /* hold, change to Start(200), settle: grant 200 */ }

#[tokio::test]
async fn a_stop_at_the_deployments_cap_says_the_deployment_bound_it() { /* tool-call cap 1 from the deployment, agent unbounded; run asks a second top-up: agent_cap_stop Some(gen 1), snapshot and goal node cap_stop_bound_by Some(Deployment); goal policy not asked */ }

#[tokio::test]
async fn a_stop_at_equal_figures_says_both_bound_it() { /* agent and deployment both 1: Some(Both) */ }

#[tokio::test]
async fn a_stop_at_the_agents_cap_still_says_the_agent() { /* no gate: Some(Agent), and the stored record has no cap_stop_bound_by key */ }

#[tokio::test]
async fn a_handoffs_target_takes_the_deployments_cap() { /* the file's existing handoff-target model, gate Start(max_tool_calls: 1): the target's run grant is 1 */ }

#[tokio::test]
async fn a_retry_after_a_failed_run_is_asked_again_and_takes_the_cap_in_force() { /* Review Focus 4: max_run_retries 1; first run fails; gate now Start(200): second request origin Root, grant 200 */ }

#[tokio::test]
async fn a_zero_cost_start_stops_the_run_at_its_first_model_call() { /* Review Focus 2: Start(max_cost_micros: 0): run starts, first model turn granted nothing, cap_stop_bound_by Some(Deployment) */ }

#[tokio::test]
async fn a_capped_runs_record_is_not_stamped() { /* deployment cap binds: stored task JSON keeps version 1 and carries cap_bound_by under the child */ }
```

- [ ] **Step 2: Run them to see them fail**

Run: `cargo test -p rakka-agent --all-features --test agent_budgets_bind_runs`
Expected: compile errors, then assertion failures.

- [ ] **Step 3: Implement the composition, the binder storage and the attribution as listed.** Rewrite `agent_cap_stop`'s rustdoc on `AgentTask`, `AgentTaskSnapshot` and `AgentGoalTaskNode`: a per-run cap stopped the run; `cap_stop_bound_by` says whose; widening the agent helps only when it says `Agent` or `Both` with the deployment widened too.

- [ ] **Step 4: Run the tests and the neighbouring suites**

Run: `cargo test -p rakka-agent --all-features --test agent_budgets_bind_runs --test goal_budget --test goal_view --test operational_query`
Expected: PASS.

- [ ] **Step 5: Commit** (`"The deployment's cap binds each run, and a stop says whose cap it was (issue #305)"`)

---

### Task 5: A gate fault decides nothing and fails nothing

**Files:**
- Modify: `crates/rakka-agent/src/task.rs` (`ask_work_gate`; `transition`'s decide step `:16160`; settle `decide_assignment` `:16021`; `task_refusal_may_be_stale` `:17341`; `AgentTaskError` `:17405`)
- Modify: `crates/rakka-agent/src/observability.rs` (constant beside `METRIC_AGENT_EPOCHS` `:1233`; entry in `AGENT_DOMAIN_METRIC_INSTRUMENTS` `:1606`)
- Modify: `docs/rakka-agent-observability-catalogue.md` (a row in the agent metrics table near `:58-60`)
- Modify: `crates/rakka-agent/tests/work_gate.rs`

**Interfaces:**
- Consumes: Task 2's asking and `AgentWorkAnswer::Fault`.
- Produces:
  - `pub const METRIC_AGENT_WORK_GATE_FAULTS: &str = "rakka.agent.work_gate.faults";` catalogued as Counter, `{fault}`, no labels, no buckets, with the description "Work-gate answers that could not be used: an error or an out-of-bound hold code. The decision is skipped and asked again on the next settle pass."
  - `AgentTaskError::WorkGate { agent: AgentId, message: String }`, `code() == "task-work-gate-failed"`, listed beside `AgentRead` in `task_refusal_may_be_stale`. Only `CreateUnlessHeld` (Task 6) returns it.

Behaviour (spec, "A gate that faults", option B):
- `ask_work_gate` on a fault: `tracing::warn!` with the task id, agent id and origin label (no request content), then `record_agent_domain_counter(self.metrics.as_ref(), METRIC_AGENT_WORK_GATE_FAULTS, 1, &[])`.
- Command path: the transition commits; its decide step is skipped when the answer is a fault.
- Settle pass (and exchange delivery through `make_local_progress`): the decision step returns `Ok(false)` on a fault, so every later step runs and `settle_side_effects` returns its progress.
- The skip prediction neither records nor clears anything on a fault.

- [ ] **Step 1: Write the failing tests** in `work_gate.rs`

```rust
#[tokio::test]
async fn a_gate_fault_commits_a_create_undecided_and_answers_success() {
    // gate Fail("unreachable"), fixture with an in-memory metrics recorder
    // reply is Applied; status Created; generation 0; last_refusal None;
    // metrics.counter_total("rakka.agent.work_gate.faults") >= 1.0
}

#[tokio::test]
async fn a_settle_pass_carries_on_past_a_gate_fault() { /* settle returns Ok(progress); no AssignmentRefused row; owed history still published */ }

#[tokio::test]
async fn the_first_settle_after_the_gate_recovers_starts_the_task() { /* fault, then Start: generation 1 */ }

#[tokio::test]
async fn an_out_of_bound_hold_code_is_a_fault_not_a_hold() { /* Hold("Not Valid"): nothing recorded, counter moves */ }

#[tokio::test]
async fn an_exchange_delivered_during_a_fault_still_replies() { /* a continuous root admits a wake while the gate faults: the epoch's creation exchange is accepted, the epoch exists undecided; after Start and a settle its run starts */ }

#[tokio::test]
async fn a_handoff_during_a_fault_records_the_transfer_and_offers_the_target_later() { /* RecordHandoff commits, handoff target not yet offered; gate Start, settle: the target's generation is offered */ }
```

- [ ] **Step 2: Run to see them fail**

Run: `cargo test -p rakka-agent --all-features --test work_gate fault`
Expected: FAIL (Task 2's `debug_assert!` or a missing skip).

- [ ] **Step 3: Implement the skips, the warning, the counter and the catalogue entry and row.**

- [ ] **Step 4: Run the tests and the catalogue suite**

Run: `cargo test -p rakka-agent --all-features --test work_gate --test metric_catalogue --test agent_metrics`
Expected: PASS.

- [ ] **Step 5: Commit** (`"A work-gate fault skips the decision and fails nothing (issue #305)"`)

---

### Task 6: `CreateUnlessHeld`

**Files:**
- Modify: `crates/rakka-agent/src/task.rs` (`AgentTaskEntityCommand` `:16480` and every `match` on it: `operation_id`, `records_decision` `:16749`, `trigger_telemetry`, `resolve_readiness`, the `apply` `Create` arm `:13985-14005`; `AgentTaskError`)
- Modify: `crates/rakka-agent/tests/work_gate.rs`

**Interfaces:**
- Consumes: Tasks 2 and 5.
- Produces:
  - `AgentTaskEntityCommand::CreateUnlessHeld { operation_id: AgentOperationId, creation: Box<AgentTaskCreation> }` (serde `create-unless-held`), a decision like `Create`.
  - `AgentTaskError::WorkHeld { agent: AgentId, code: String }`, `code() == "work-held"`; `Display` names the agent and the gate's code. Treated like `AgentTerminated` by `task_refusal_may_be_stale`.

Behaviour: identical to `Create`, sharing its arm, plus: the gate is asked even when the agent's own facts refuse, except for a terminated assignee; inside the transition closure, after `create_task` and after the terminated check, a `Hold(code)` returns `Err(WorkHeld)` and a `Fault(message)` returns `Err(WorkGate)`, so the replay probe and the already-created answer come first and nothing commits. A creation with no assignee or a human-owned definition is not asked.

- [ ] **Step 1: Write the failing tests** in `work_gate.rs`

```rust
#[tokio::test]
async fn create_unless_held_is_refused_work_held_and_commits_nothing() { /* Err(WorkHeld { code: "monthly-allowance", .. }); stored record absent */ }

#[tokio::test]
async fn a_replayed_create_unless_held_that_committed_answers_its_first_result() { /* Start, commit; Hold; replay same op id: Duplicate with the first outcome */ }

#[tokio::test]
async fn create_unless_held_of_an_existing_task_answers_already_created() { /* different op id under a hold: task-already-created */ }

#[tokio::test]
async fn a_suspended_assignees_creation_is_still_asked_and_refused() { /* gate.calls() == 1; Err(WorkHeld) */ }

#[tokio::test]
async fn a_human_owned_create_unless_held_is_not_asked() { /* gate.calls() == 0; created */ }

#[tokio::test]
async fn create_unless_held_during_a_fault_fails_and_commits_nothing() { /* Err(WorkGate) code task-work-gate-failed; record absent */ }

#[tokio::test]
async fn without_a_gate_create_unless_held_is_create() { /* Review Focus 5: no gate: the same reply and stored record as Create under another task id */ }
```

- [ ] **Step 2: Run to see them fail.** `cargo test -p rakka-agent --all-features --test work_gate create_unless_held`. Expected: compile error.

- [ ] **Step 3: Implement.**

- [ ] **Step 4: Run.** `cargo test -p rakka-agent --all-features --test work_gate --test agent_terminate --test task_entity`. Expected: PASS.

- [ ] **Step 5: Commit** (`"CreateUnlessHeld refuses a creation the gate holds (issue #305)"`)

---

### Task 7: The sharded entity and its settings carry the gate

**Files:**
- Modify: `crates/rakka-agent/src/task.rs` (`AgentTaskEntity::with_wake_timers` `:16954`; `AgentTaskEntityShardingSettings` `:17054-17110` and its `Debug`; the init that applies settings to each hosted entity `:17301`)
- Modify: `crates/rakka-agent/tests/task_entity.rs`

**Interfaces:**
- Produces: `AgentTaskEntity::with_work_gate(self, gate: Arc<dyn AgentWorkGate>) -> Self`; `AgentTaskEntityShardingSettings::with_work_gate(self, gate: Arc<dyn AgentWorkGate>) -> Self`; the settings' `Debug` reports whether a gate is wired.

- [ ] **Step 1: Write the failing tests** in `task_entity.rs`, modelled on `a_task_persists_passivates_and_recovers_on_another_owner` (`:1111`)

```rust
#[tokio::test]
async fn a_gate_wired_through_the_sharding_settings_is_asked() { /* hold: the Create reply's status is Created and the gate saw one Root request */ }

#[tokio::test]
async fn a_sharded_create_unless_held_is_rejected_work_held() { /* reply Rejected { code: "work-held", message containing "monthly-allowance" } */ }
```

- [ ] **Step 2: Run to see them fail.** `cargo test -p rakka-agent --all-features --test task_entity gate`. Expected: compile error.

- [ ] **Step 3: Implement**, mirroring the wake-timer wiring.

- [ ] **Step 4: Run.** Same command. Expected: PASS.

- [ ] **Step 5: Commit** (`"The sharded task entity carries the work gate (issue #305)"`)

---

### Task 8: The A2A service carries the gate (proofs 3 and 7)

**Files:**
- Modify: `crates/rakka-a2a/src/agents/service.rs` (field beside `segments`, `:150`; `with_work_gate` beside `with_segments` `:325`; `task_store` `:251`)
- Modify: `crates/rakka-a2a/tests/agents_surface.rs` (its `Fixture::with_segments` `:153` is the model)
- Modify: `crates/rakka-a2a/tests/collaboration_surface.rs` (its `Fixture::with_authorizer` `:207`)

**Interfaces:**
- Consumes: `rakka_agent::{AgentWorkGate, AgentWorkOrigin}`, `rakka_agent::testkit::{ScriptedWorkGate, ScriptedWorkAnswer}`, `InProcessTaskEntityTransport::install_work_gate`.
- Produces: `RakkaAgentA2AService::with_work_gate(self, gate: Arc<dyn AgentWorkGate>) -> Self`, applied in `task_store` so every store the service builds has it. The test fixtures also install the gate on their in-process task transport.

- [ ] **Step 1: Write the failing tests**

In `agents_surface.rs`:
```rust
#[tokio::test]
async fn a_store_built_through_the_service_asks_the_gate() { /* gate holds; message/send creates the task; its last_refusal is work-held; the gate saw one Root request for the target agent */ }
```

In `collaboration_surface.rs`, modelled on `a_delegation_creates_exactly_one_child_across_the_a2a_surface` (`:582`):
```rust
#[tokio::test]
async fn a_delegated_child_starts_while_root_work_is_held() {
    // gate starts everything; create the parent; then answer(Hold("monthly-allowance"))
    // and answer_for(DelegatedChild, Start(unbounded)); pump the coordinator and specialist.
    // The child's request has origin DelegatedChild and it ran; the parent run is Completed.
    // A fresh plain send to the coordinator is held (last_refusal work-held).
}

#[tokio::test]
async fn a_held_delegated_child_leaves_its_parents_delegation_open() { /* Review Focus 3: DelegatedChild held: child Created with work-held; the parent's cell is ChildCreated, not failed; the parent run not ended */ }

#[tokio::test]
async fn a_delegation_during_a_gate_fault_creates_its_child_and_starts_it_later() { /* gate Fail while the coordinator delegates: cell ChildCreated, child undecided; gate Start, settle the child, pump: parent Completed */ }
```

- [ ] **Step 2: Run to see them fail.** `cargo test -p rakka-a2a --all-features --test agents_surface --test collaboration_surface gate`. Expected: compile error.

- [ ] **Step 3: Implement `with_work_gate` and the fixture wiring.** Extend `task_store`'s rustdoc: the gate rides along, like the segment sink.

- [ ] **Step 4: Run.** `cargo test -p rakka-a2a --all-features --test agents_surface --test collaboration_surface`. Expected: PASS.

- [ ] **Step 5: Commit** (`"The A2A service's task stores ask the work gate (issue #305)"`)

---

### Task 9: Product docs, compatibility and changelog; full validation

**Files:**
- Modify: `docs/rakka-agents.md` (a section "A deployment's work gate" after "Stopping an agent", `:1496`; and the host-rules list that holds "Keep settling a task until it has ended and owes nothing", `:695`)
- Modify: `docs/rakka-compatibility.md` (a new issue #305 entry in the style of the #254 entry, `:1740-1760`)
- Modify: `CHANGELOG.md` (Unreleased → Added)

Content the docs must carry (spec, "Docs"):
- **rakka-agents.md:** what the gate is asked and when; the origins; the decision order; what a hold does (no assignment, recorded once, asked again each pass, goal policy not consulted, deadline still ends it; handoff and claim resolve `work-held`); the cap, its composition and `cap_stop_bound_by`; `CreateUnlessHeld` and its replay and already-created answers; a fault (only `CreateUnlessHeld` fails; warning and `rakka.agent.work_gate.faults`); the sharded caller sees `Rejected { code: "work-held" }` with the gate's code only in the message. Host rule: wire the gate on the store builder, the sharding settings and the A2A service; keep it cheap and bounded, since a task waits on it; keep settling held tasks.
- **rakka-compatibility.md:** new types and command; codes `work-held` and `task-work-gate-failed`; the metric; task record version 3, the 1–3 window, what an earlier build does with a held record (refuses it) and with the unstamped attribution (drops it, keeps the cap); a policy-override warning like the run state's; compile notes (`AgentTask`, `AgentTaskSnapshot` gain a field and are not `#[non_exhaustive]`; `AgentGoalTaskNode` is; `AgentChildEscrow` gains a private field; the new enums are non-exhaustive); rollback is gone once a task has been held.
- **CHANGELOG.md:** one Added entry naming the gate, the cap and its attribution, `CreateUnlessHeld`, and the version-3 note.

- [ ] **Step 1: Write the docs.**

- [ ] **Step 2: Run the doc-holding suites.** `cargo test -p rakka-agent --all-features --test compatibility_currency --test product_doc_currency --test metric_catalogue` and `cargo test -p rakka-testkit --test repository_hygiene`. Expected: PASS.

- [ ] **Step 3: Full validation.** `scripts/validate.sh > /private/tmp/claude-501/s/671592990982/scratchpad/validate.log 2>&1; echo "exit $?"` (never pipe into `tail`: it reports `tail`'s code). If the one-shot workspace test is killed under load, run the remaining crates' tests one by one and record which. Expected: exit 0; doc build has no new warnings from these changes.

- [ ] **Step 4: Commit** (`"Docs: a deployment's work gate (issue #305)"`)

---

## Self-review notes

- Spec coverage: gate types (T1); asked where, origin, order, hold, handoff/claim (T2); records and window (T3); cap and attribution (T4); fault option B, counter, catalogue (T5); `CreateUnlessHeld` (T6); wiring in the three places (T2 store, T7 sharded, T8 A2A); docs (T9). The host's proofs: 1 → T2; 2 → T2 and T4; 3 and 7 → T8; 4 → T4; 5 → T5 and T6; 6 → T6.
- Left to the implementer, as the spec says: the private carrier's exact name, the binder map's storage details, docs wording, the test gate's internals.
