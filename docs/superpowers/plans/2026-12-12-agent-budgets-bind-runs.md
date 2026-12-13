# Bind Every Run to Its Agent's Budgets: Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Every run's grant is narrowed, at assignment, to the assigned agent's envelope budgets, and no top-up takes a run past them (issue #257, part 4).

**Architecture:**
- **At assignment.** `decide_assignment` already loads the assignee's record into `AgentAssignmentReadiness`. That readiness now carries the agent definition's budget ceilings, and the run's request and limits are narrowed to them before the task checks what it can afford.
- **Top-ups.** A top-up is applied in an exchange accept that can't read the agent, so the task's per-run escrow record keeps a cap. The cap is kept only in the dimensions where the agent's ceiling can bind.
- **After a cap stop.** A run stopped at its cap is a per-run limit. The task records it, and follows issue #254's rule.

**Tech Stack:** Rust 1.88, crate `rakka-agent` (`budget.rs`, `schema.rs`, `task.rs`, `task/ended_run.rs`), serde, tokio tests with the crate's `tests/common` fixture.

**Spec:** `docs/superpowers/specs/2026-12-12-agent-budgets-bind-runs-design.md` (approved 2026-12-12). Section numbers below (5.2, 5.3, 5.3a, ...) are the design's.

## Global Constraints

- **Branch.** Work on `agent-budgets-bind-runs`, in the main checkout, with no worktree.
- **Commits.** Every commit message ends with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- **Lints.**
  - Workspace lints: `unsafe_code = "forbid"`, `missing_docs = "warn"`, clippy `-D warnings`.
  - Every new public item needs a doc comment.
- **Toolchain.** Run clippy and `scripts/validate.sh` with rustup stable first on PATH: `T=$(rustup run stable rustc --print sysroot); env PATH="$T/bin:$PATH" <command>`.
- **Validate's exit code.** Redirect `scripts/validate.sh` output to a file and capture `$?`. Never pipe it into `tail`.
- **Doc build.** Never add `-D warnings` to it.
- **Error codes.** Keep them stable. This plan adds no error code, exchange kind, decision kind, metric or status.
- **Never widen.** The agent's ceilings only ever narrow a grant (anti-goal A2).
- **Refuse, never drop.** A ledger holding a cap is stamped schema version 3. An older build refuses it with `schema-version-ahead`, and nothing lowers a stamp (A3).
- **Unchanged bytes.** A ledger with no cap encodes byte for byte as it does on main 3d232850.
- **A1.** The agent's cap never triggers the goal's exhaustion policy (park, escalate or end for budget). When the cap and the task's own ledger are both empty in a dimension, the ledger wins and the policy runs as today (design 5.3).
- **Readers that keep the task's own request** (documented, not changed): `may_retry` in `task/ended_run.rs` and `epoch_ledger_shortfall` in `task.rs`.
- **Public repo.** No host, customer or personal details in code, tests, docs or commits.

## Review Focus

1. **A handoff to an agent capped at zero** in a dimension the source used. The target's run is assigned, with zero in that dimension. The handoff does not resolve `handoff-budget-unaffordable`. Owned by Task 2.
2. **An epoch task under an epoch budget wider than its agent.** The epoch's run gets the agent's figures, and its ledger records a cap and is stamped 3. The continuous goal's own affordability check is unchanged. Owned by Task 2.
3. **A top-up re-driven after a cap stop** (same sequence). It returns the same zero grant, keeps the cap-stop record, and never calls the goal's exhaustion policy on the replay. Owned by Task 3.
4. **A ledger whose capped child has returned** stays at version 3 and loads in this build. Owned by Task 1.
5. **Mixed dimensions.** The task's own `run_allocation` is narrower than the agent in some dimensions and wider in others: each dimension takes the smaller figure. Owned by Task 2.

---

### Task 1: The escrow ledger's per-run cap and version 3

**Files:**
- Modify: `crates/rakka-agent/src/budget.rs`. `AgentChildEscrow` (~772), `AgentEscrowLedger::new` (~830), `open_child` (~911), `top_up_child` (~950).
- Modify: `crates/rakka-agent/src/schema.rs`. The ledger constants (~178-208) and `AgentSchemaPolicy::n_plus_one` (~680).
- Modify: `crates/rakka-agent/src/lib.rs` (~510). Re-export the new constant beside `INITIAL_AGENT_ESCROW_LEDGER_SCHEMA_VERSION`.
- Modify: `docs/rakka-compatibility.md`.
  - The records-table cell `| agent-escrow-ledger | rakka-agent | 2 |` becomes `3`. `compatibility_currency` fails without it.
  - The escrow-ledger bullet (~211) states versions 1-3 and the window.
- Test: `crates/rakka-agent/tests/escrow_ledger.rs` (new tests appended).
- Test: `crates/rakka-agent/tests/schema_compatibility.rs`.
  - The version-constant test (~397-413) now expects 3 and a window of 1-3.
  - `an_escrow_ledger_is_stamped_2_only_with_the_active_limit` keeps passing unchanged.

**Interfaces:**
- Produces:
  - `pub const AGENT_ESCROW_LEDGER_ACTIVE_LIMIT_SCHEMA_VERSION: StateSchemaVersion = StateSchemaVersion::new(2);` in `schema.rs`. It is the version `AgentEscrowLedger::new` stamps when the limits carry `max_active_millis`.
  - `CURRENT_AGENT_ESCROW_LEDGER_SCHEMA_VERSION` becomes `StateSchemaVersion::new(3)`. `INITIAL_…` stays 1.
  - `AgentChildEscrow::cap(&self) -> Option<&AgentBudgetAllocation>`: the most that child may hold in total, top-ups included.
  - `AgentEscrowLedger::open_child_with_cap(&mut self, child: AgentEscrowChildId, request: &AgentBudgetAllocation, cap: Option<AgentBudgetAllocation>) -> AgentEscrowResult<AgentBudgetAllocation>`.
  - `open_child(child, request)` keeps its signature and delegates with `None`.
  - `top_up_child` keeps its signature.
- Consumes: nothing new.

- [ ] **Step 1: Write the failing tests in `tests/escrow_ledger.rs`**

Use a ledger built with `AgentEscrowLedger::new(AgentBudgetGrant::new(allocation, AgentBudgetLimits::unbounded()))`, with `tool_calls` bounded at 10, and child `AgentEscrowChildId::new("run-1")`.

```rust
#[test]
fn a_capped_child_is_granted_no_more_than_its_cap_across_top_ups() {
    // cap tool_calls 3; request tool_calls unbounded
    let first = ledger.open_child_with_cap(child.clone(), &request, Some(cap)).unwrap();
    assert_eq!(first.get(AgentBudgetDimension::ToolCalls), Some(3));
    let more = ledger.top_up_child(&child, 1, &request).unwrap();
    assert_eq!(more.get(AgentBudgetDimension::ToolCalls), Some(0));
    assert_eq!(ledger.available(AgentBudgetDimension::ToolCalls), Some(7));
    assert_eq!(ledger.schema_version(), StateSchemaVersion::new(3));
}

#[test]
fn a_top_up_fills_a_capped_child_up_to_its_cap_and_no_further() {
    // ledger tool_calls 10, a sibling child holding 8; cap tool_calls 5
    // first grant is 2 (escrow-limited); sibling returns; top-up grants 3, not 8
    assert_eq!(first.get(AgentBudgetDimension::ToolCalls), Some(2));
    assert_eq!(more.get(AgentBudgetDimension::ToolCalls), Some(3));
    assert_eq!(ledger.child(&child).unwrap().allocated().get(AgentBudgetDimension::ToolCalls), Some(5));
}

#[test]
fn a_child_opened_without_a_cap_encodes_and_tops_up_as_before() {
    let mut plain = ledger.clone();
    plain.open_child(child.clone(), &request).unwrap();
    let json = serde_json::to_value(&plain).unwrap();
    assert!(json["outstanding"]["run-1"].get("cap").is_none());
    assert_eq!(plain.schema_version(), StateSchemaVersion::new(1));
    // top_up_child grants the full available headroom, as on main
}

#[test]
fn a_capped_ledger_stays_at_version_3_after_its_capped_child_returns() {
    // open_child_with_cap, settle_child, return_child
    assert_eq!(ledger.schema_version(), StateSchemaVersion::new(3));
    let round_trip: AgentEscrowLedger = serde_json::from_value(serde_json::to_value(&ledger).unwrap()).unwrap();
    assert_eq!(round_trip, ledger);
}

#[test]
fn an_active_limit_ledger_is_still_opened_at_version_2() {
    assert_eq!(limited.schema_version(), AGENT_ESCROW_LEDGER_ACTIVE_LIMIT_SCHEMA_VERSION);
}
```

`a_capped_ledger_stays_at_version_3_after_its_capped_child_returns` is Review Focus 4.

In `tests/schema_compatibility.rs`, the version-constant assertions become:

```rust
assert_eq!(CURRENT_AGENT_ESCROW_LEDGER_SCHEMA_VERSION, StateSchemaVersion::new(3));
let escrow = AgentSchemaPolicy::default().compatibility(AgentRecordKind::EscrowLedger);
assert_eq!(escrow.minimum_supported(), StateSchemaVersion::new(1));
assert_eq!(escrow.current(), StateSchemaVersion::new(3));
```

Add one load-path test there, `a_task_whose_ledger_holds_a_cap_is_refused_by_a_version_2_reader`, which builds a capped ledger, wraps it in a stored task (the file's `stored_task` pattern) and loads with `reader_at(AgentRecordKind::EscrowLedger, 2)`. Expect `schema-version-ahead`. If building the task needs Task 2's assignment path, write it in Task 2's Step 1 instead, and say so in the report.

- [ ] **Step 2: Run them and see them fail**

Run: `cargo test -p rakka-agent --test escrow_ledger --test schema_compatibility`
Expected: compile errors for `open_child_with_cap`, `cap` and the new constant, then version assertion failures.

- [ ] **Step 3: Implement**

- **The cap field.** `AgentChildEscrow` gains `#[serde(default, skip_serializing_if = "Option::is_none")] cap: Option<AgentBudgetAllocation>`.
- **Opening a child.**
  - `open_child_with_cap` narrows the first allocation to `request`, then to the available allocation, then to `cap` when it is set.
  - A replay for an existing child returns the original allocation and changes nothing, as `open_child` does.
  - A `Some` cap raises `schema_version` to `CURRENT_AGENT_ESCROW_LEDGER_SCHEMA_VERSION`. The stamp is never lowered.
- **Top-ups.** `top_up_child` narrows its grant to the child's remaining room under its cap: per dimension, `cap − allocated`, saturating at 0, where the cap bounds it.
- **`new`.** It stamps `AGENT_ESCROW_LEDGER_ACTIVE_LIMIT_SCHEMA_VERSION` where it stamped `CURRENT_…`.
- **The read window.** `AgentSchemaPolicy::n_plus_one` widens the escrow ledger's window to 1-3 with `with_compatibility`, exactly as it does for `RunState`.
  - Its doc comment gains the reason: N/N+1 at 3 would stop reading version-1 ledgers, which most tasks hold.
- **Doc comments.**
  - Rewrite the doc comments on the three constants, `new` and the cap to state the stamping rule: 1 by default, 2 with the active limit, 3 once any child carries a cap, never lowered.
  - Update `docs/rakka-compatibility.md`'s table cell and escrow-ledger bullet to match.

- [ ] **Step 4: Run the tests and see them pass**

Run: `cargo test -p rakka-agent --test escrow_ledger --test schema_compatibility --test compatibility_currency`
Expected: all pass.

- [ ] **Step 5: Run the crate**

Run: `cargo test -p rakka-agent`
Expected: no regressions.
- A test elsewhere that asserted `CURRENT_AGENT_ESCROW_LEDGER_SCHEMA_VERSION == 2` as the active-limit stamp switches to the new constant. Name each one in the report.

- [ ] **Step 6: Commit**

```bash
git add crates/rakka-agent/src/budget.rs crates/rakka-agent/src/schema.rs crates/rakka-agent/src/lib.rs crates/rakka-agent/tests/escrow_ledger.rs crates/rakka-agent/tests/schema_compatibility.rs docs/rakka-compatibility.md
git commit -m "Give a task's run escrow a cap, stamped ledger version 3 (issue #257)"
```

---

### Task 2: Bind each run's grant to its agent at assignment

**Files:**
- Modify: `crates/rakka-agent/src/task.rs`:
  - `AgentAssignmentReadiness` (~4015), `from_agent_state` (~4064), `not_instantiated` (~4115);
  - `permanent_budget_exhaustion` (~9626), `task_budget_refusal` (~10341), `pending_assignment_refusal` (~10381);
  - `decide_assignment` (~10596-10627).
- Modify: `crates/rakka-agent/src/task/ended_run.rs`. `may_retry` (~249) passes the task's own request.
- Test: `crates/rakka-agent/tests/agent_budgets_bind_runs.rs` (new).
- Patterns to copy for setups:
  - `tests/run_time_limits.rs` and `tests/schema_compatibility.rs` (agent plus task fixture);
  - `tests/handoff_record.rs` (handoff);
  - `tests/agent_entity.rs` (`AgentEntityCommand::PublishDefinition`);
  - `tests/epoch_admission_ledger.rs` (epoch tasks).

**Interfaces:**
- Consumes (Task 1): `AgentEscrowLedger::open_child_with_cap`, `AgentChildEscrow::cap`.
- Produces:
  - `AgentAssignmentReadiness::budgets: AgentBudgetCeilings`, a public field with `#[serde(default)]`.
    - It is read from `state.definition().envelope().budgets`.
    - It is `AgentBudgetCeilings::default()` in `not_instantiated`, which is refused before it is read.
  - Private, in `task.rs`:
    - `fn agent_bound_request(task: &AgentTask, readiness: &AgentAssignmentReadiness) -> AgentBudgetAllocation`, which is `task.definition.run_allocation_request().narrowed_to(&AgentBudgetAllocation::from_ceilings(&readiness.budgets))`.
    - `fn agent_bound_limits(task: &AgentTask, readiness: &AgentAssignmentReadiness) -> AgentBudgetLimits`, which is `task.escrow.limits().narrowed_to(&AgentBudgetLimits::from_ceilings(&readiness.budgets))`.
    - `fn agent_run_cap(task: &AgentTask, readiness: &AgentAssignmentReadiness) -> Option<AgentBudgetAllocation>` (algorithm below).
  - Changed signatures:
    - `task_budget_refusal(task: &AgentTask, request: &AgentBudgetAllocation)`.
    - `permanent_budget_exhaustion(task: &AgentTask, request: &AgentBudgetAllocation)`.
    - Both use `request` where they read `task.definition.run_allocation_request()` today.

`agent_run_cap`: the cap holds a dimension only where the agent's ceiling can bind (design 5.3). For each dimension `d` in `AgentBudgetDimension::CONSERVED`:
- `agent_d = AgentBudgetAllocation::from_ceilings(&readiness.budgets).get(d)`.
- `asked_d = task.definition.run_allocation_request().get(d)`.
- `most_d`, the most this task's ledger could ever give one run:
  - `None` (unbounded) when `task.escrow.allocation().get(d)` is `None`.
  - Otherwise, when `task.goal_state.is_some()`, the ledger can be widened (by `resume_goal`) up to the definition's ceiling: `None` if `AgentBudgetAllocation::from_ceilings(&task.definition.budgets).get(d)` is `None`, else the max of that ceiling and the allocation.
  - Otherwise, the allocation.
- `d` binds when `agent_d == Some(a)`, `asked_d != Some(0)`, and `most_d` is `None` or `a < most_d`. Its cap value is `a`.
- The result is `None` when no dimension binds. Otherwise it is an allocation that is unbounded except in the binding dimensions.

- [ ] **Step 1: Write the failing tests in `tests/agent_budgets_bind_runs.rs`**

Helpers in the file:
- an agent envelope with `task_definitions` plus the given `AgentBudgetCeilings` (`fx.instantiate_agent_with_envelope`);
- a task definition with the given ceilings;
- `stored_task(fx) -> serde_json::Value`, read without a schema check, as in `schema_compatibility.rs`.

```rust
#[tokio::test]
async fn a_run_gets_its_agents_figures_where_the_task_allows_more() {
    // agent: tool_calls 4, tokens 1_000, wall clock 30_000, active 20_000, calls at once 1
    // task:  tool_calls 50, tokens unbounded, wall clock 60_000
    let run = fx.run_snapshot().await.unwrap();
    assert_eq!(run.budget.allocation().get(AgentBudgetDimension::ToolCalls), Some(4));
    assert_eq!(run.budget.allocation().get(AgentBudgetDimension::Tokens), Some(1_000));
    assert_eq!(run.budget.limits().max_wall_clock_millis, Some(30_000));
    assert_eq!(run.budget.limits().max_active_millis, Some(20_000));
    assert_eq!(run.budget.limits().max_concurrent_effects, Some(1));
    let task = stored_task(&fx).await;
    assert_eq!(task["task"]["escrow"]["schema_version"], json!(3));
    // the task's escrow is debited only 4 tool calls: available is 46
}

#[tokio::test]
async fn a_run_gets_its_tasks_figures_where_the_agent_allows_more() {
    // agent: tool_calls 100; task: tool_calls 5
    assert_eq!(run.budget.allocation().get(AgentBudgetDimension::ToolCalls), Some(5));
    assert!(task["task"]["escrow"]["outstanding"][RUN_KEY].get("cap").is_none());
    assert_eq!(task["task"]["escrow"]["schema_version"], json!(1));
}

#[tokio::test]
async fn each_dimension_takes_the_smaller_of_the_task_request_and_the_agent() {
    // task run_allocation: tool_calls 2, tokens 9_000; agent: tool_calls 6, tokens 3_000
    assert_eq!(run.budget.allocation().get(AgentBudgetDimension::ToolCalls), Some(2));
    assert_eq!(run.budget.allocation().get(AgentBudgetDimension::Tokens), Some(3_000));
}

#[tokio::test]
async fn an_agent_allowed_no_tool_calls_is_assigned_and_ends_on_its_first_call() {
    // agent: tool_calls 0; task: tool_calls 10. The model's first turn calls a tool.
    assert!(stored_task(&fx).await["task"]["last_refusal"].is_null());
    // after pumping: the run is Failed with BudgetExhausted on ToolCalls, limit 0
}

#[tokio::test]
async fn a_handoff_target_is_bound_by_its_own_agent() {
    // source agent: tool_calls 8; target agent: tool_calls 0; task: tool_calls 20
    // after the handoff is accepted: the target's run holds tool_calls 0, and the
    // handoff did not resolve "handoff-budget-unaffordable"
}

#[tokio::test]
async fn a_reassigned_task_gives_the_broader_agent_its_figures_from_what_is_left() {
    // generation 1 under an agent with tool_calls 3 ends; generation 2 goes to an
    // agent with tool_calls 30; the task's ledger held 20 and generation 1 spent 3
    // the second run holds tool_calls 17
}

#[tokio::test]
async fn the_agents_elapsed_limit_ends_the_run_at_the_agents_deadline() {
    // agent wall clock 1_000; task wall clock 60_000
    // FireCheckpointTimers at accepted_at + 1_000 ends the run BudgetExhausted on WallClock
}

#[tokio::test]
async fn the_settle_pass_predicts_the_bound_decision() {
    // a task ledger with tool_calls exhausted (0 available, nothing outstanding)
    // and an agent capped at tool_calls 0: no refusal is recorded, and the run is assigned;
    // the same ledger and an agent with tool_calls 5: BudgetUnavailable is recorded once,
    // and a second settle pass records nothing new
}

#[tokio::test]
async fn a_narrowing_republish_binds_the_next_run_and_not_the_one_going() {
    // run 1 assigned under tool_calls 10; PublishDefinition narrows the agent to 4;
    // run 1 still holds 10; the next generation's run holds 4
}

#[tokio::test]
async fn a_team_claim_is_bound_by_the_claiming_agent() {
    // setup as tests/team_claim_assignment.rs; claiming agent tool_calls 3; task tool_calls 30
    // the claimed run holds tool_calls 3
}

#[tokio::test]
async fn an_epoch_run_is_bound_by_its_agent_under_a_wider_epoch_budget() {
    // wake policy epoch budget tool_calls 50; epoch agent tool_calls 5
    // the epoch task's run holds 5, and its ledger is stamped 3
}
```

The handoff test is Review Focus 1, the epoch test Review Focus 2, the mixed-dimensions test Review Focus 5.

The design's case 12 (recovery): assert that the stored assignment envelope's `budget` equals the bound grant, and that re-delivering it (the fixture's exchange redelivery, as `tests/handoff_recovery.rs` does) leaves the run's grant unchanged. Name it `a_redelivered_assignment_carries_the_same_bound_grant`.

If a setup needs a fixture hook that doesn't exist, add it to `tests/common/mod.rs` and name it in the report.

- [ ] **Step 2: Run them and see them fail**

Run: `cargo test -p rakka-agent --test agent_budgets_bind_runs`
Expected: assertion failures. The run holds the task's figures, and the zero-ceiling agent is refused `BudgetUnavailable`.

- [ ] **Step 3: Implement**

- **The readiness field.** Add `budgets` to the readiness, with a doc comment naming the agent definition's envelope as its source (design 5.1).
- **`decide_assignment`.**
  - Derive `request = agent_bound_request(task, readiness)` once, before the budget check.
  - Pass it to `task_budget_refusal` and `permanent_budget_exhaustion`.
  - Open the child with `open_child_with_cap(child, &request, agent_run_cap(task, readiness))`.
  - Build the grant as `AgentBudgetGrant::new(allocation, agent_bound_limits(task, readiness))`.
- **`pending_assignment_refusal`** passes `&agent_bound_request(task, readiness)`.
- **`may_retry`** passes `&task.definition.run_allocation_request()`, with a comment: it reads no agent, so it may decline a retry the bound decision would have assigned (design 5.2).
- **`epoch_ledger_shortfall`** is unchanged. Add one sentence to its doc saying it keeps the epoch definition's request because its callers read no agent (design 5.6).

- [ ] **Step 4: Run the tests and see them pass**

Run: `cargo test -p rakka-agent --test agent_budgets_bind_runs`
Expected: all pass.

- [ ] **Step 5: Run the crate and the example that walks assignments**

Run: `cargo test -p rakka-agent && cargo test -p rakka-example-durable-agent-acceptance`
Expected: no regressions.
- A test whose agent envelope carried budgets the task was meant to override now sees the agent's figures. Fix that test's setup, not the code, and name each one in the report.

- [ ] **Step 6: Commit**

```bash
git add crates/rakka-agent/src/task.rs crates/rakka-agent/src/task/ended_run.rs crates/rakka-agent/tests/agent_budgets_bind_runs.rs crates/rakka-agent/tests/common/mod.rs
git commit -m "Bind each run's grant to its agent's budgets at assignment (issue #257)"
```

---

### Task 3: A run stopped at its agent's cap

**Files:**
- Modify: `crates/rakka-agent/src/task.rs`:
  - `AgentTask` (~4210) gains a field, and every place the crate builds an `AgentTask` sets it;
  - `apply_top_up` (~11410).
- Modify: `crates/rakka-agent/src/task/ended_run.rs`. `waits_for_budget` (~203).
- Test: `crates/rakka-agent/tests/agent_budgets_bind_runs.rs`. Copy the goal, top-up and ended-run helpers from `tests/goal_budget.rs`: `create_goal_task`, `end_the_run_on_its_budget`, `park_the_goal`, `top_up`, `assert_let_go`, `assert_ended_with_its_run`.

**Interfaces:**
- Consumes (Task 1): `AgentChildEscrow::cap`. Consumes (Task 2): the capped child that `decide_assignment` opens.
- Produces: `pub agent_cap_stop: Option<AgentAssignmentGeneration>` on `AgentTask`, with `#[serde(default, skip_serializing_if = "Option::is_none")]`.
  - It holds the generation whose run a top-up refused at its agent's cap.
  - Its doc comment says that it is tied to the generation, so a later generation never matches it, and that it only exists where a capped ledger (version 3) does.

- [ ] **Step 1: Write the failing tests**

```rust
#[tokio::test]
async fn a_run_stopped_at_its_agents_cap_ends_its_task_without_parking_the_goal() {
    // goal policy Park for ToolCalls; task ledger tool_calls 20; agent tool_calls 2
    // the run makes 2 tool calls, asks for a top-up, gets 0, ends BudgetExhausted
    assert_eq!(goal_of(&task).wait(), None);
    assert_ended_with_its_run(&fx, 1, "budget-exhausted").await;
    assert_eq!(task.agent_cap_stop, Some(AgentAssignmentGeneration::new(1)));
}

#[tokio::test]
async fn a_capped_run_on_a_goal_a_person_once_resumed_is_not_let_go() {
    // as above, but the goal was parked and resumed by a person before generation 2;
    // generation 2's run stops at its agent's cap
    assert_ended_with_its_run(&fx, 2, "budget-exhausted").await;
    // no generation 3 is assigned
}

#[tokio::test]
async fn when_the_cap_and_the_task_ledger_are_both_empty_the_goal_parks() {
    // task ledger tool_calls 2; agent tool_calls 2; policy Park
    // the top-up gets 0 and the goal parks for ToolCalls, as it does today
    assert!(matches!(goal_of(&task).wait(), Some(AgentGoalWaitReason::BudgetExhausted { .. })));
    assert_eq!(task.agent_cap_stop, None);
}

#[tokio::test]
async fn a_task_that_opted_into_retries_starts_a_new_run_bound_by_its_agent() {
    // max_run_retries 1, the run reports repeatable; after the cap stop,
    // generation 2's run holds the agent's figure again
}

#[tokio::test]
async fn a_redriven_top_up_after_a_cap_stop_keeps_the_record_and_parks_nothing() {
    // re-apply the same AgentBudgetTopUpRequest (same sequence) after a sibling
    // has emptied the task's ledger in that dimension
    // same zero grant; agent_cap_stop unchanged; the goal is not parked
}
```

The last test is Review Focus 3.

- [ ] **Step 2: Run them and see them fail**

Run: `cargo test -p rakka-agent --test agent_budgets_bind_runs`
Expected: the new tests fail. The goal parks on a cap stop, and the resumed-goal test assigns generation 3.

- [ ] **Step 3: Implement**

`apply_top_up` reads `task.escrow.available(dimension)` before `top_up_child`. When `dimension.is_conserved()` and the grant is zero in it, it decides in this order:
1. **Already recorded.** `task.agent_cap_stop == Some(request.generation)`: nothing more (replay).
2. **Cap stop.** The ledger had headroom in the dimension (the read before the top-up was not `Some(0)`), and the child's `cap()` bounds the dimension. Set `task.agent_cap_stop = Some(request.generation)`, and don't call `apply_goal_exhaustion`.
3. **Otherwise** call `apply_goal_exhaustion`, as today. That covers the escrow being empty, which wins when both are.

`waits_for_budget` returns `false` when `task.agent_cap_stop` equals the ended assignment's generation. Add a bullet to its doc comment saying why (design 5.3a).

- [ ] **Step 4: Run the tests and see them pass**

Run: `cargo test -p rakka-agent --test agent_budgets_bind_runs --test goal_budget --test failed_run_retries --test failed_run_ends_task`
Expected: all pass.

- [ ] **Step 5: Run the crate**

Run: `cargo test -p rakka-agent`
Expected: no regressions.

- [ ] **Step 6: Commit**

```bash
git add crates/rakka-agent/src/task.rs crates/rakka-agent/src/task/ended_run.rs crates/rakka-agent/tests/agent_budgets_bind_runs.rs
git commit -m "End a run stopped at its agent's cap by its task's rule, never parking the goal (issue #257)"
```

---

### Task 4: Documentation

**Files:**
- Modify: `docs/rakka-agents.md`, item 6 (Budgets, ~356). Add a paragraph that leads with **A run is bound by its agent's budgets** (issue #257). It covers:
  - narrowing at assignment, for every way a run is assigned;
  - per run, not per agent, fixed at assignment;
  - the cap on top-ups;
  - what a cap stop does: issue #254's rule, never the goal's policy, and the ledger winning when both are empty;
  - the two readers that keep the task's own request.
- Modify: `docs/plans/rakka-agent/spec.md` 9.7 (~990). Add the design 5.7 text: the hierarchy begins at two ceilings, and a run's grant MUST NOT exceed either.
- Modify: `docs/rakka-compatibility.md`. Add an entry for issue #257 part 4 beside part 3's (~1822), in that entry's style:
  - **What changes.** It is behaviour-breaking for every deployment whose task definitions allow more than their agents. It is source-breaking for one public field each on `AgentAssignmentReadiness` and `AgentTask`.
  - **Records.** The escrow ledger moves to version 3 only where a cap binds, and its read window becomes 1-3.
  - **Mixed builds.** An older replica assigns without binding, and refuses a version-3 ledger.
  - **Rollback.** A rollback refuses those tasks until rolled forward.
  - **Epoch tasks.** They can record a cap even under narrowed task definitions.
- Modify: `CHANGELOG.md`. One entry under the unreleased section, in the style of part 3's.
- Test: `crates/rakka-agent/tests/product_doc_currency.rs` and `compatibility_currency.rs` must pass.

**Interfaces:**
- Consumes the names Tasks 1-3 produced. No code.

- [ ] **Step 1: Write the four doc changes**
- [ ] **Step 2: Run the doc tests**

Run: `cargo test -p rakka-agent --test product_doc_currency --test compatibility_currency`
Expected: pass.

- [ ] **Step 3: Check your own doc comments locally**

Run: `RUSTDOCFLAGS="-D warnings" cargo doc -p rakka-agent --no-deps`
Expected: no warnings from items this branch added. Don't add the flag to any script.

- [ ] **Step 4: Commit**

```bash
git add docs/rakka-agents.md docs/plans/rakka-agent/spec.md docs/rakka-compatibility.md CHANGELOG.md
git commit -m "Document binding every run to its agent's budgets (issue #257)"
```
