# Stranded Epoch Result Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A transition in the wake path keeps the 6 KiB reserve only when it adds an occurrence. Otherwise it checks the full 32 KiB bound. A promotion that doesn't fit is dropped instead of refusing the settlement. Roots that an older build stranded are repaired on the settle pass (issue #248).

**Architecture:**
- Two transitions, `settle_epoch_end` (its live branch) and `complete_wake_occurrence`, each split into a body that takes a `promote` flag and a shared wrapper. The wrapper runs the promoting body on a scratch copy and checks the bound that fits what it did. If a promotion doesn't fit, it runs the body again on the original without promoting.
- `admit_wake` picks the bound from whether it added an occurrence.
- Every check moves after all growth.
- #246's settle-pass step becomes "owed epoch ends". It finds open epoch escrow children whose creation was refused (today) or whose result the root's journal holds as refused `task-state-too-large` (new). It settles the new kind as `Cancelled`, charging the child's whole allocation.

**Tech Stack:** Rust 1.88 workspace; `rakka-agent` only (`src/task.rs`, `src/observability.rs`, one new test file, docs).

**Spec:** `docs/superpowers/specs/2026-12-01-stranded-epoch-result-design.md`

## Global Constraints

- No new durable field, status, history kind, error code, decision kind or schema version. The repair reuses `AgentTaskHistoryKind::EpochSettled`.
- The repair's history detail is exactly `result-refused <wake> task-state-too-large`, with `<wake>` printed the way `creation-refused <wake> <code>` prints it.
- The metric is `rakka.agent.epochs` (`METRIC_AGENT_EPOCHS`) with `outcome="stranded"`, one per repaired epoch, emitted after the step's write commits.
- The repair matches only the exact code `task-state-too-large`, on an `applied` `EpochResult` for `epoch_result_operation_id(tenant, goal, wake)`.
- A repaired epoch is `AgentEpochOutcomeClass::Cancelled` with no digest. Its consumption is, for each dimension in `AgentBudgetDimension::CONSERVED`, `allocated.get(d).unwrap_or(0)`.
- Warnings carry the code only, never a tenant, task, goal or wake id (the crate's rule, `task.rs:14140`).
- Bounds:
  - a wake-path transition checks `AGENT_TASK_STATE_GROWTH_RESERVE_BYTES` when it admitted, promoted or parked an occurrence, and `0` otherwise;
  - the check runs after everything the transition adds;
  - the ended branch of `settle_epoch_end` is unchanged.
- Admissions and parks that don't fit are still refused; only a settlement or a hand release falls back.
- Workspace lints: every public item has a doc comment, and `clippy -D warnings` passes. All new functions are private.
- Run `cargo clean` between tasks (disk pressure), never while a subagent's cargo run may be live.
- Use per-crate test runs. Capture `scripts/validate.sh`'s exit code from a file, never through `tail`.
- Run clippy under rustup stable:
  `T=$(rustup run stable rustc --print sysroot); env PATH="$T/bin:$PATH" cargo clippy -p rakka-agent --all-targets --all-features -- -D warnings`.
- Don't push, open a PR, or publish anything.

## Review Focus

1. **A refused creation and a stranded result owed in the same pass.**
   Expected: both settle in the step's one write; `refused` 1 and `stranded` 1; both children returned. Test in Task 4.
2. **The genuine result arriving after the repair.** Expected: it is
   answered from the journal as the stored refusal; consumption, history and counts are unchanged. Test in Task 4.
3. **The dropped promotion leaves nothing behind.** Expected: no escrow child for the parked occurrence, no owed creation, and `counters().admitted` unchanged (`promote_admittable_within` also charges the goal's window, `wake.rs:3014`). Assertions in Tasks 1 and 2.
4. **A cancelling root holding a stranded result.** Expected: the repair returns the budget, and the cancel finalizes on a following pass. Test in Task 4.
5. **On a live root over the line, a coalesce that replaces the parked binding.** Expected: it is answered (the parked binding is replaced), because it adds no occurrence. Test in Task 3.

---

### Task 1: An epoch's settlement checks the full bound and drops a promotion that doesn't fit

**Files:**
- Modify: `crates/rakka-agent/src/task.rs` (`settle_epoch_end`, `:7852-8066`)
- Create: `crates/rakka-agent/tests/stranded_epoch_result.rs` (`mod common;` as its siblings)

**Interfaces:**
- Produces, in `task.rs`:
  - `struct LiveEpochEnd { release: Option<AgentWakeRelease>, owed: Vec<AgentExchangeEnvelope>, promoted: bool }`.
  - `fn settle_live_epoch_end(state: &mut AgentTaskState, end: &EpochEnd<'_>, now: AgentTimestampMillis, promote: bool) -> AgentTaskResult<LiveEpochEnd>`. It holds today's non-ended branch, from `close_admission_on_cancellation` through `settle_epoch_ledger_gate`, with no bound check. `promotes` becomes `promote && human_owned_epoch(task).is_none()`, and `promoted` is `admitted_next.is_some()`.
  - `fn apply_with_promotion_fallback<T>(state: &mut AgentTaskState, apply: impl Fn(&mut AgentTaskState, bool) -> AgentTaskResult<(T, bool)>) -> AgentTaskResult<T>`:
    - run `apply(scratch, true)` on `state.clone()`;
    - check the task's bound with the reserve if it reported `true` (promoted), else `0`;
    - on success commit the scratch;
    - on `MaterializedStateTooLarge` after a promotion, run `apply(state, false)` and check `0`;
    - any other error is returned as is.
  - `settle_epoch_end` keeps its signature. Its live branch is `apply_with_promotion_fallback` over `settle_live_epoch_end`.
- Produces, in the test file, helpers reused by Tasks 2 to 4:
  - `fixture() -> (Fixture, Arc<InMemoryMetricsRecorder>)`, `create_root(fx)`, `admit(fx, binding)`, `root(fx) -> AgentTask`, `state_at`, `controller(fx)`, `owes_a_creation(fx)`, `history_entries(fx)`, `squat(fx, binding)`, `epoch_child(wake)`, `refused_count(metrics)` and `hand_release(binding)`: copied from `tests/refused_epoch_creation.rs`;
  - `epoch_result_for(binding)` and `hand_the_root(fx, envelope, metrics: Option<Arc<InMemoryMetricsRecorder>>) -> AgentExchangeReply`: copied from `tests/cancel_closes_the_wake_gate.rs:833-889`;
  - `const LINE: usize = AGENT_TASK_MATERIALIZED_MAX_BYTES - AGENT_TASK_STATE_GROWTH_RESERVE_BYTES;`
  - `async fn decided_over_the_line(fx, refuse_creation: bool) -> AgentWakeBinding`:
    - creates the governed root (`continuous_goal_control_creation_command(continuous_goal_mode(wake_policy()), goal_spec_draft(goal_spec(), true))`);
    - admits `scheduled_wake_binding(5, INITIAL)` by command. With `refuse_creation`, it first injects `ExchangeFault::LoseEnvelope` and squats the epoch's scope after the admission, so the creation's refusal settles only on a later pass;
    - records `RecordGoalDecision` with `CriteriaSatisfied`, `provenance(35)`, the goal's current `status_revision()`, and `goal_evaluation()` whose `evidence` is the `ArtifactRef` of `goal_contract.rs:299-312` with `uri: format!("s3://evidence/{}", "x".repeat(21_000))`;
    - asserts `LINE < root.materialized_size_bytes() < AGENT_TASK_MATERIALIZED_MAX_BYTES`, and returns the admitted binding.
  - `async fn live_world(fx) -> (AgentWakeBinding, AgentWakeBinding)`: creates the plain root (`create_root`), admits `a` (due 5) and delivers `b` (due 2_005), both by command. It asserts `active()` holds `a` and `pending()` is `[b]`.
  - `async fn pad_root_to(fx, target: usize)`:
    - by record surgery on `fx.tasks` at `task_scope().persistence_id()` (the `forget_operations` precedent, `tests/common/mod.rs:4036`), sets `task.input` to `{"inline": "<n x's>"}`;
    - measures with an empty pad first, then sets `n = target - that size`;
    - asserts `root.materialized_size_bytes() == target`.
    - The root's input is never read after creation; an epoch's input is derived (`task.rs:8514`).

- [ ] **Step 1: Write the failing tests**
  - `an_epoch_result_over_the_line_is_accepted`: `decided_over_the_line(fx, false)`, then `hand_the_root(fx, &epoch_result_for(&a), None)`. Assert:
    - the reply `is_accepted()`;
    - `controller.active()` is empty;
    - the root's escrow has no outstanding child for `a`;
    - `root.escrow.consumed().get(LoopIterations) == 1`.
  - `the_decided_root_ends_once_the_result_is_taken`: as above, then `fx.settle_task_at(&task_scope())`. Assert `root.status.is_terminal()` and `escrow.outstanding().count() == 0`.
  - `a_refused_creation_over_the_line_settles`: `decided_over_the_line(fx, true)`, then `fx.settle_task_at(&task_scope())`. Assert:
    - the pass is `Ok`;
    - no outstanding child for `a`;
    - `refused_count == 1`.
  - `a_settlement_that_promotes_still_promotes`: `live_world`, then hand the result for `a`. Assert:
    - accepted;
    - `controller.active()` holds `b`, and `pending()` is empty;
    - `owes_a_creation(fx)`.
  - `an_epoch_result_whose_promotion_does_not_fit_frees_the_place`:
    - measure `delta` in a twin fixture: the signed size change across `a`'s result in `live_world`;
    - in the test's fixture, `live_world`, record `admitted = controller.counters().admitted`, then `pad_root_to(LINE + 64 - delta)`;
    - hand `a`'s result. Assert:
      - accepted;
      - `active()` is empty, and `pending()` is `[b]`;
      - `!owes_a_creation(fx)`;
      - `counters().admitted == admitted`;
      - no outstanding child for `b`;
      - the history holds the `completed <a>` `epoch-settled` entry (read after a second settle pass flushes it);
      - the size is `<= AGENT_TASK_MATERIALIZED_MAX_BYTES`.

- [ ] **Step 2: Run them**

Run: `cargo test -p rakka-agent --all-features --test stranded_epoch_result`
Expected:
- `an_epoch_result_over_the_line_is_accepted`, `the_decided_root_ends_once_the_result_is_taken` and `an_epoch_result_whose_promotion_does_not_fit_frees_the_place` FAIL: the reply is refused `task-state-too-large`.
- `a_refused_creation_over_the_line_settles` FAILS: the settle pass returns `task-state-too-large`.
- `a_settlement_that_promotes_still_promotes` PASSES. It pins existing behaviour.

- [ ] **Step 3: Implement the three items in Interfaces**

Add a comment where the check now sits: the reserve guards an occurrence the settlement added; a settlement that adds none checks the full bound.

- [ ] **Step 4: Run the file, then the crate**

Run: `cargo test -p rakka-agent --all-features --test stranded_epoch_result`, then `cargo test -p rakka-agent --all-features > <ws>/t1.txt 2>&1; echo $?`
Expected: all pass; exit 0. The #246 suite (`refused_epoch_creation`) passes unchanged.

- [ ] **Step 5: Falsify**

Revert each of these in turn, run the file, and record which test fails in the ledger:
- keep `check_bounds(RESERVE)` for a non-promoting settlement;
- drop the fallback (return the promoting attempt's error).

Restore after each.

- [ ] **Step 6: Commit**: `Settle an epoch's end against the full bound unless it promotes (issue #248)`

### Task 2: A hand release checks the full bound and drops a promotion that doesn't fit

**Files:**
- Modify: `crates/rakka-agent/src/task.rs` (`complete_wake_occurrence`, `:8760-8822`)
- Test: `crates/rakka-agent/tests/stranded_epoch_result.rs`

**Interfaces:**
- Consumes: `apply_with_promotion_fallback` (Task 1).
- Produces: `fn release_wake_occurrence(state: &mut AgentTaskState, operation_id: &AgentOperationId, wake: &AgentWakeId, now: AgentTimestampMillis, promote: bool) -> AgentTaskResult<((AgentWakeOutcome, Vec<AgentExchangeEnvelope>), bool)>`.
  - It is today's body with the check removed and `promotes = promote && human_owned_epoch(task).is_none()`.
  - It returns `release.admitted_next.is_some()` as the flag.
  - `complete_wake_occurrence` keeps its signature and wraps it.

- [ ] **Step 1: Write the failing tests**
  - `a_hand_release_over_the_line_applies`: `decided_over_the_line(fx, false)`, then `fx.apply_task_command(hand_release(&a))`. Assert `Ok`, and that `controller.active()` is empty.
  - `a_promoting_hand_release_that_fits_still_promotes`: `live_world`, then the hand release of `a`. Assert:
    - `active()` holds `b`;
    - `owes_a_creation`;
    - `a`'s child is still outstanding (a hand release frees the place, not the budget).
  - `a_hand_release_whose_promotion_does_not_fit_frees_the_place`: the twin-measured `delta` of the promoting hand release, then `pad_root_to(LINE + 64 - delta)`, then the hand release. Assert:
    - `Ok`;
    - `active()` is empty, and `pending()` is `[b]`;
    - `!owes_a_creation`;
    - `counters().admitted` unchanged;
    - no outstanding child for `b`.

- [ ] **Step 2: Run them**

Run: `cargo test -p rakka-agent --all-features --test stranded_epoch_result hand_release`
Expected:
- `a_hand_release_over_the_line_applies` and `a_hand_release_whose_promotion_does_not_fit_frees_the_place` FAIL with `task-state-too-large`;
- the "fits" test PASSES.

- [ ] **Step 3: Implement `release_wake_occurrence` and the wrapper.** Move the check after `project_gate_onto_goal` and the history entries.

- [ ] **Step 4: Run the file, then the crate** (as Task 1, `<ws>/t2.txt`). Expected: all pass; exit 0.

- [ ] **Step 5: Falsify** the reserve for a non-promoting hand release, and the hand release's fallback. Record in the ledger which test fails.

- [ ] **Step 6: Commit**: `Release a wake by hand against the full bound unless it promotes (issue #248)`

### Task 3: A wake delivery keeps the reserve only when it adds an occurrence

**Files:**
- Modify: `crates/rakka-agent/src/task.rs` (`admit_wake`, `:8637-8750`)
- Test: `crates/rakka-agent/tests/stranded_epoch_result.rs`

**Interfaces:**
- Produces: inside `admit_wake`, `added = !admitted_wakes.is_empty() || pending_after > pending_before`.
  - `pending_before` is the controller's `pending().len()` read after the pre-admission promotion and before `admit_within`; `pending_after` is read after `admit_within`.
  - The check `check_bounds(if added { RESERVE } else { 0 })` moves after `settle_epoch_ledger_gate`.
- Produces, in the test file: `deliver(fx, due_at) -> Occurrence`, copied from `tests/cancel_closes_the_wake_gate.rs:80-118` (scanner delivery, with `marked_terminal`).

- [ ] **Step 1: Write the tests**
  - `a_wake_delivery_to_the_decided_root_is_marked_terminal`: `decided_over_the_line(fx, false)`, then `deliver(fx, 2_005)`. Assert the disposition is `Barred { .. }` and `marked_terminal`.
  - `a_coalesce_that_replaces_a_parked_occurrence_over_the_line_is_answered`: `live_world`, then `pad_root_to(LINE + 200)`, then deliver `c` (due 4_005) by command. Assert `Ok`, and that `pending()` is now `[c]` (`b` was replaced).
  - `an_admission_past_the_reserve_line_is_still_refused`: `create_root`, then `pad_root_to(LINE - 100)`, then admit `a`. Assert the refusal code is `task-state-too-large` (read it as `refused_code` does in `goal_contract.rs`).
  - `a_park_past_the_reserve_line_is_still_refused`: `create_root`, admit `a`, then `pad_root_to(LINE - 50)`, then deliver `b`. Assert `task-state-too-large`, and that `pending()` is still empty.

- [ ] **Step 2: Run them**

Run: `cargo test -p rakka-agent --all-features --test stranded_epoch_result -- delivery coalesce reserve_line`
Expected:
- the first two FAIL. The scanner outcome is `Rejected`, so `deliver` panics "the controller dispositions the occurrence"; the coalesce is refused `task-state-too-large`.
- the last two PASS. They pin existing behaviour and are the falsifiers for "admission and parking keep the reserve".

- [ ] **Step 3: Implement** the `added` rule and move the check.

- [ ] **Step 4: Run the file, then the crate** (`<ws>/t3.txt`). Expected: all pass; exit 0.

- [ ] **Step 5: Falsify**: check `0` for a park (`a_park_past_the_reserve_line_is_still_refused` fails), and `RESERVE` whatever was added (the first two fail). Record both in the ledger.

- [ ] **Step 6: Commit**: `Keep the reserve for wake deliveries that add an occurrence (issue #248)`

### Task 4: The settle pass repairs a stranded epoch result

**Files:**
- Modify: `crates/rakka-agent/src/task.rs`, items `:8092-8215` and the async step `:14629-14680` plus its call at `:14604`.
  - Rename `RefusedEpochCreation` → `OwedEpochEnd`, `refused_epoch_creations` → `owed_epoch_ends`, `settle_refused_epoch_creations_in` → `settle_owed_epoch_ends_in`, and the async `settle_refused_epoch_creations` → `settle_owed_epoch_ends`.
  - Update their docs to cover both kinds.
- Modify: `crates/rakka-agent/src/observability.rs`: the `METRIC_AGENT_EPOCHS` rustdoc lists `admitted` / `completed` / `failed` / `cancelled` / `refused` / `stranded`.
- Test: `crates/rakka-agent/tests/stranded_epoch_result.rs`

**Interfaces:**
- Produces:
  - `const TASK_STATE_TOO_LARGE_CODE: &str = "task-state-too-large";`, also used by `AgentTaskError::code` (`:16401`).
  - `enum OwedEpochEndCause { CreationRefused, ResultRefused { charge: AgentBudgetConsumption } }`, with:
    - `fn outcome(&self) -> AgentEpochOutcomeClass`: `Failed` / `Cancelled`;
    - `fn consumed(&self) -> AgentBudgetConsumption`: zero / `charge`;
    - `fn detail(&self, wake: &AgentWakeId, code: &str) -> String`: `creation-refused <wake> <code>` / `result-refused <wake> <code>`, passed through `bounded_detail`;
    - `fn metric_label(&self) -> &'static str`: `"refused"` / `"stranded"`;
    - `fn warning(&self) -> &'static str`: today's creation text, and "an epoch result was refused for the root's size; the epoch is settled as cancelled with its whole allocation charged".
  - `struct OwedEpochEnd { wake, operation_id, code: String, cause: OwedEpochEndCause }`.
    - For a stranded result, `operation_id` is the result's own operation id and `code` is `TASK_STATE_TOO_LARGE_CODE`.
  - `fn allocation_as_charge(allocated: &AgentBudgetAllocation) -> AgentBudgetConsumption`: for each dimension in `AgentBudgetDimension::CONSERVED`, add `allocated.get(d).unwrap_or(0)`.
  - `owed_epoch_ends(state)`, per open epoch child:
    - the creation check of today;
    - otherwise `journal.applied_result(&epoch_result_operation_id(tenant, goal, &wake)?, AgentExchangeKind::EpochResult)` rejected with exactly `TASK_STATE_TOO_LARGE_CODE` gives `ResultRefused { charge: allocation_as_charge(escrow.allocated()) }`;
    - anything else gives nothing.
  - `settle_owed_epoch_ends_in(...) -> AgentTaskResult<(Vec<(&'static str, &'static str, String)>, Vec<AgentExchangeEnvelope>)>` returns `(metric_label, warning, code)` per settled end. Its isolation and history cap are unchanged.
- Produces, in the test file:
  - `async fn strand_the_result(fx, binding, result: AgentExchangeResult)`:
    - load the root record from `fx.tasks`;
    - `state.exchange_journal_mut().record_applied(epoch_result_operation_id(&tenant(), &goal_id(), wake), AgentExchangeKind::EpochResult, result, fx.now())`;
    - `compare_and_set` at the loaded revision.
    - A refusal uses `AgentExchangeResult::rejected("task-state-too-large", "the record is too large", <the payload `refuse` records, task.rs>)`.
  - `fn stranded_count(metrics) -> usize`: as `refused_count` with `"stranded"`.

- [ ] **Step 1: Write the failing tests** (the live world is `create_root` + admit `a`, the epoch running with its child open)
  - `a_stranded_result_is_settled_as_cancelled_with_its_allocation_charged`:
    - read `a`'s child allocation, and assert some conserved dimension is `> 0`;
    - strand, then settle. Assert:
      - no outstanding child for `a`;
      - for every conserved dimension, the consumed delta equals `allocated.get(d).unwrap_or(0)`;
      - `active()` is empty;
      - `consecutive_failures() == 0`;
      - `stranded_count == 1`;
    - after a second pass: exactly one `epoch-settled` entry `result-refused <a> task-state-too-large`;
    - a third pass leaves the root's revision unchanged.
  - `the_genuine_result_after_the_repair_is_answered_from_the_journal`: repaired as above, then `hand_the_root(epoch_result_for(a), Some(metrics))`. Assert:
    - the rejection code is `task-state-too-large`;
    - consumption, history and `stranded_count` are unchanged;
    - no `completed` count.
  - `a_result_refused_for_another_reason_is_not_repaired`: hand the root `epoch_result_for(a)` re-addressed from an impostor task scope, which is refused `task-epoch-forged` for real. Settle. Assert `a`'s child is still outstanding and `stranded_count == 0`.
  - `an_accepted_result_with_the_child_open_is_not_repaired`: `strand_the_result` with `AgentExchangeResult::accepted(..)`. Settle; same assertions.
  - `a_running_epoch_is_not_repaired`: settle twice. Assert the revision is unchanged by the second pass and `stranded_count == 0`.
  - `a_refused_creation_and_a_stranded_result_settle_together` (Review Focus 1):
    - `parallel_policy()`, copied from `refused_epoch_creation.rs:652`;
    - admit `a`;
    - squat `b`'s scope, and lose `b`'s creation envelope on its admission (`ExchangeFault::LoseEnvelope`);
    - strand `a`, then one settle pass. Assert both children returned, `refused_count == 1` and `stranded_count == 1`.
  - `a_cancelling_root_with_a_stranded_result_finalizes` (Review Focus 4): strand, then the cancel command of `refused_epoch_creation.rs:949`, then settle passes until the root is terminal (at most 3). Assert it ends terminal with no outstanding child.
  - `an_ended_root_takes_the_repair_as_a_settlement_alone`: the `SubmitHumanResult` world of `refused_epoch_creation.rs:1272`, then strand and settle. Assert:
    - the child is returned;
    - the status is still the same terminal status;
    - `stranded_count == 1`;
    - nothing is promoted.
  - `the_sharded_actor_repairs_a_stranded_result`: the actor world of `refused_epoch_creation.rs:1097` with a stranded result. Assert the child is returned after the actor's settle pass.
  - `a_live_goal_whose_ledger_the_charge_spends_applies_its_exhaustion_policy`: write this only if the fixture can set a goal budget equal to one epoch's allocation, with an occurrence parked. If it can't, ledger a ruling and leave the property to the docs.

- [ ] **Step 2: Run them**

Run: `cargo test -p rakka-agent --all-features --test stranded_epoch_result`
Expected:
- the repair tests FAIL (child still outstanding, `stranded_count == 0`);
- `a_result_refused_for_another_reason_is_not_repaired`, `an_accepted_result_with_the_child_open_is_not_repaired` and `a_running_epoch_is_not_repaired` PASS. They are guards, falsified in Step 5.

- [ ] **Step 3: Implement** the Interfaces items. The async step emits `metric_label` and `warning` per settled end after the write commits, and keeps the lifecycle/goal-status counting and the second `park_owed_rewakes`.

- [ ] **Step 4: Run the file, `refused_epoch_creation`, then the crate** (`<ws>/t4.txt`). Expected: all pass; exit 0.

- [ ] **Step 5: Falsify** each of these and record in the ledger which test fails:
  - drop the `ResultRefused` source;
  - accept any rejection code;
  - charge zero;
  - settle as `Failed`;
  - check `ResultRefused` before `CreationRefused`.

- [ ] **Step 6: Commit**: `Repair an epoch result an older build refused for the root's size (issue #248)`

### Task 5: Docs, as-built record, validation

**Files:**
- Modify:
  - `docs/rakka-agents.md`: the continuous-goal bound rule, near the reserve's mention, and the stranded-result repair with its window and the exhaustion caveat, after "A refused epoch creation";
  - `docs/rakka-agent-observability-catalogue.md:60`: add `stranded` and the `result-refused` detail;
  - `crates/rakka-agent/src/observability.rs:1715`: the instrument description becomes "Continuous-goal epoch admissions, results, refused creations and stranded results.";
  - `docs/rakka-compatibility.md`: an Issue #248 entry with the new label, what a deployment sees, mixed builds and rollback (spec 5.6-5.7);
  - `CHANGELOG.md`: Unreleased / Fixed;
  - `crates/rakka-agent/src/task.rs:186-206`: the reserve's doc says it guards wake-path growth that adds an occurrence, and that settlements check the full bound;
  - the spec: a new `## 11. As built`.

- [ ] **Step 1: Write the docs.** Every number they state comes from the code: 32 KiB, 6 KiB, 64, 16.

- [ ] **Step 2: Falsify the check's position.** Move the `settle_epoch_end` check back before `project_gate_onto_goal`, run the file, and restore. If nothing fails, record the survival in §11 with spec 7's reasoning.

- [ ] **Step 3: Write §11.** Cover:
  - each falsification and the test that caught it;
  - every ledger ruling;
  - the twin-measured `delta` values;
  - whether the exhaustion test was reachable.

- [ ] **Step 4: Validate**

Run:
- the stable clippy command in Global Constraints;
- `cargo fmt --all -- --check`;
- `scripts/validate.sh > <ws>/validate.txt 2>&1; echo $? > <ws>/validate.rc`;
- `scripts/package-check.sh > <ws>/pkg.txt 2>&1; echo $?`.

Expected: clippy and fmt clean; `validate.rc` is `0`; package-check `0`.

- [ ] **Step 5: Commit**: `Document the full-bound settlement and the stranded result repair (issue #248)`
