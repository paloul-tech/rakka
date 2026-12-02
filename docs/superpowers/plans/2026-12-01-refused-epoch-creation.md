# Refused Epoch Creation Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A refused epoch creation ends the epoch it would have started. The slot and the budget come back, the refusal is recorded and counted as a failed epoch, and goals already stuck recover (issue #246).

**Architecture:** The target answers `accepted` when the task already at the epoch's scope is this root's epoch for this wake. The root gains one settle-pass step after the reply drive. It gathers refused creations from three sources: refused by this drive, still active, and released by hand with the escrow child open. It settles each through the body of `apply_epoch_result`, extracted and shared, as a `Failed` epoch that consumed nothing. Backoff then holds the next occurrence until its re-wake, which the step parks.

**Tech Stack:** Rust 1.88 workspace; `rakka-agent` only (`task.rs`, tests, docs).

**Spec:** `docs/superpowers/specs/2026-12-01-refused-epoch-creation-design.md`

## Global Constraints

- No new durable field, history kind, error code, metric name or schema version. History reuses `AgentTaskHistoryKind::EpochSettled`.
- Refusal history detail, exactly: `creation-refused <wake> <code>`, with `<code>` the reply's `rejection_code()`. The refusal message is never persisted.
- Metric: `rakka.agent.epochs` (`METRIC_AGENT_EPOCHS`) with `outcome="refused"`, one per settled refusal, emitted after the step's write commits.
- The warning carries the refusal code and no tenant, task, goal or wake id (the crate's rule, `task.rs:14140-14142`).
- A refusal is accounted `AgentEpochOutcomeClass::Failed` with zero consumption and no digest. Backoff is not bypassed.
- `check_settle` gains no `Creation` arm: every refusal stays final.
- The adopt check compares exactly `parent`, `goal` and `wake` (all `Some` on the creation), and answers with `state.outcome()`.
- Workspace lints: every public item has a doc comment, and `clippy -D warnings` must pass. The new functions are private.
- Run `cargo clean` between tasks (disk pressure), never while a subagent's cargo run may be live.
- Use per-crate test runs, not the one-shot workspace run. Capture `scripts/validate.sh`'s exit code from a file, not through `tail`.

## Review Focus

1. **Two refusals settled in one step** (`Parallel`, both epoch scopes squatted). Expected: one write, both escrow children returned, `consecutive_failures` 2, two `refused` counts and two history entries. Test in Task 3.
2. **A cancelling root holding a refused epoch's escrow.** Expected: the step returns the budget and admits nothing, and the next settle pass finalizes the cancellation. Test in Task 3.
3. **The drive fails part-way after settling the refusal.** Expected: the step doesn't run in that pass, and the next pass settles it through the active source. Test in Task 2.
4. **The adopt check on an epoch that has already ended.** Expected: the re-delivered creation is answered `accepted` with the terminal outcome, and the root is unchanged. Test in Task 1.
5. **A refusal that escalates at threshold 1.** Expected: the goal is suspended, no backoff re-wake is parked (escalation clears re-wakes), and the parked occurrence waits for a resume. Test in Task 3.

---

### Task 1: The target adopts its own epoch

**Files:**
- Modify: `crates/rakka-agent/src/task.rs` (`apply_creation_exchange`, ~line 12190)
- Test: `crates/rakka-agent/tests/refused_epoch_creation.rs` (new; `mod common;` like its siblings)

**Interfaces:**
- Produces: in the test file, these helpers, reused by Tasks 2 and 3:
  - `fn fixture() -> Fixture`, with `InMemoryMetricsRecorder`;
  - `async fn root(fx) -> AgentTask`, the loaded root task;
  - `async fn squat(fx, &AgentWakeBinding)`, which creates a task at `epoch_scopes_for(wake).0` with `continuous_control_creation_command(AgentGoalMode::Finite)` through `apply_task_command_at`;
  - `async fn history_entries(fx) -> Vec<(AgentTaskHistoryKind, String)>`, copied from `goal_lifecycle.rs:700`;
  - `fn epoch_child(&AgentWakeId) -> AgentEscrowChildId`, which is `for_run(run_id_for_assignment(epoch_task_id_for_wake(w), gen 1))`;
  - `async fn outstanding_creation(fx) -> AgentExchangeEnvelope`. It calls `fx.task_transport.inject(ExchangeFault::LoseEnvelope)`, admits the wake due at 5 (the admission's own settle pass loses the delivery), then reads the root's `exchange_journal().outstanding()`. Note that `AgentTaskEntityStore::apply` always runs the settle pass, drive included.

- [ ] **Step 1: Write the failing tests**
  - `a_redelivered_creation_of_an_existing_epoch_is_accepted`:
    - capture the creation with `outstanding_creation`, then settle the root, so the epoch exists;
    - call `AgentTaskParticipant.apply(&mut epoch_state, &envelope, now)` directly. That is what a delivery whose journal entry has aged out reaches.
    - Assert the result `is_accepted()`, and that the epoch's revision and record are unchanged.
  - `a_redelivered_creation_of_an_ended_epoch_is_accepted`: the epoch is driven to `Completed` first (`fx.pump_epoch`). Assert the result is accepted, and its outcome payload decodes to status `Completed`.
  - `a_squatter_at_the_epoch_scope_is_still_refused`: `squat` first, then `AgentTaskParticipant.apply` with the captured envelope. Assert `rejection_code() == Some("task-already-created")`.
  - `a_task_with_another_parent_at_the_epoch_scope_is_still_refused`: the epoch state's `task.parent` is rewritten in the loaded state before `apply`. Assert `task-already-created`.

- [ ] **Step 2: Run them to verify the first two fail**

  Run: `cargo test -p rakka-agent --all-features --test refused_epoch_creation`

  Expected:
  - the first two FAIL with `task-already-created`;
  - the squatter and other-parent tests PASS (today's behaviour, kept).

- [ ] **Step 3: Implement the adopt check in `apply_creation_exchange`**

  After decoding, before `create_task`, accept when all of these hold:
  - `state.task` is `Some`;
  - `creation.wake.is_some()`;
  - the existing task's `parent`, `goal` and `wake` equal the creation's.

  Answer `AgentExchangeResult::accepted(encode(AGENT_TASK_CREATION_OUTCOME_PAYLOAD_TYPE, &state.outcome()))`, mutating nothing. Add a comment citing #246 and `create_task`'s aged-out-replay note.

- [ ] **Step 4: Run them to verify all pass**

  Run: `cargo test -p rakka-agent --all-features --test refused_epoch_creation`

  Expected: 4 passed.

- [ ] **Step 5: Commit**

```bash
git add crates/rakka-agent/src/task.rs crates/rakka-agent/tests/refused_epoch_creation.rs
git commit -m "Accept a re-delivered creation of the root's own epoch (issue #246)"
```

### Task 2: The settle-pass step (refused by this drive, and still active)

**Files:**
- Modify: `crates/rakka-agent/src/task.rs`:
  - `apply_epoch_result`, whose closure body is extracted;
  - `AgentTaskEntityStore::settle_side_effects`, around `drive_pending_exchanges`;
  - new private helpers beside `park_owed_rewakes`.
- Modify: `crates/rakka-agent/tests/wake_wait_segments.rs`: rewrite `an_epoch_creation_refused_by_its_target_leaves_the_root_holding_its_slot`.
- Test: `crates/rakka-agent/tests/refused_epoch_creation.rs`

**Interfaces:**
- Consumes: Task 1's test helpers.
- Produces (all private to `task.rs`, used by Task 3):
  - `struct EpochEnd<'a> { wake: &'a AgentWakeId, outcome: AgentEpochOutcomeClass, consumed: &'a AgentBudgetConsumption, digest: Option<AgentContentDigest>, detail: String, operation_id: &'a AgentOperationId }`
  - `fn settle_epoch_end(state: &mut AgentTaskState, end: EpochEnd<'_>, now: AgentTimestampMillis) -> AgentTaskResult<(Option<AgentWakeRelease>, Vec<AgentExchangeEnvelope>)>`. This is the closure body of `apply_epoch_result`, unchanged in behaviour. `apply_epoch_result` keeps its decode and forgery checks and its scratch-clone commit, and calls it with `detail = format!("{} {}", outcome.as_label(), wake)`.
  - `fn epoch_escrow_child(wake: &AgentWakeId) -> AgentTaskResult<AgentEscrowChildId>`: the derivation `apply_epoch_result` does inline today (`epoch_task_id_for_wake`, then `run_id_for_assignment` at generation 1, then `AgentEscrowChildId::for_run`). `settle_epoch_end` uses it.
  - `struct RefusedEpochCreation { wake: AgentWakeId, operation_id: AgentOperationId, code: String }`
  - `fn outstanding_epoch_creations(state: &AgentTaskState) -> Vec<(AgentOperationId, AgentWakeId)>`: pending `Creation` envelopes whose payload decodes to an `AgentTaskCreation` with a wake. An undecodable one is skipped.
  - `fn refused_epoch_creations(state: &AgentTaskState, before_drive: &[(AgentOperationId, AgentWakeId)]) -> Vec<RefusedEpochCreation>`. It covers sources 1 and 2, deduplicated by wake. A result counts only when `settled_result(op, Creation)` is `Some` and not accepted.
  - `fn settle_refused_epoch_creations_in(state: &mut AgentTaskState, refused: &[RefusedEpochCreation], now) -> AgentTaskResult<(usize, Vec<AgentExchangeEnvelope>)>`. For each candidate, while its wake is active or `epoch_escrow_child(wake)` is open, it calls `settle_epoch_end` with `Failed`, zero consumption, no digest, and detail `creation-refused <wake> <code>`, all on one scratch clone committed whole. It returns how many it settled.
  - `async fn settle_refused_epoch_creations(&mut self, before_drive: &[(AgentOperationId, AgentWakeId)], now) -> AgentTaskResult<usize>`, which runs in this order:
    1. pre-check with `refused_epoch_creations`; with none, return 0 and write nothing;
    2. `initiate_observing_wait`;
    3. per settled refusal, one `METRIC_AGENT_EPOCHS{outcome="refused"}` count and one `tracing::warn!(code = …)`;
    4. when settled > 0, `park_owed_rewakes`.
  - In `settle_side_effects`: read `outstanding_epoch_creations` before the drive. After `let report = report?;`, call the step.

- [ ] **Step 1: Write the failing tests** (in `refused_epoch_creation.rs` unless named)
  - `a_refused_creation_frees_the_slot_and_returns_the_budget`: `squat`, admit the wake due at 5, settle. Assert:
    - `active()` is empty;
    - `epoch_child` is absent, and `escrow.available_allocation()` equals its value before the admission;
    - `consecutive_failures() == 1`;
    - `history_entries` holds `(EpochSettled, "creation-refused <wake> task-already-created")`;
    - the metric snapshot has one `rakka.agent.epochs` with `outcome="refused"`.
  - `the_parked_occurrence_follows_after_the_backoff`, the `goal_lifecycle.rs:225-290` recipe:
    - a second wake (due 65_000) parks;
    - after the settle pass, the backoff re-wake slot is `parked` and the second wake is still pending;
    - with the clock past `backoff_until`, `wake_scanner().scan_due()` retries it;
    - the second wake is active and its epoch exists. Squat only the first wake's scope.
  - `a_hand_release_before_the_refusal_still_returns_the_budget` (source 1, inactive):
    - `fx.task_transport.inject(ExchangeFault::LoseEnvelope)`, admit, squat: the creation stays outstanding;
    - apply `CompleteWakeOccurrence`, whose settle pass delivers the creation and is refused;
    - assert the child is absent and `consecutive_failures() == 1`.
  - `a_crash_after_the_drive_is_repaired_on_the_next_pass` (source 2):
    - `fx.tasks.crash_at(n, CrashPoint::BeforeWrite)` on the step's write, with `n` found by counting writes in the test;
    - the first settle pass errors, with the slot held and the refusal settled;
    - the second pass frees it;
    - one history entry and one metric count across both.
  - `a_drive_that_fails_after_settling_the_refusal_leaves_it_for_the_next_pass` (Review Focus 3):
    - the drive's write after the refusal's settlement conflicts (`ConflictBeforeWrite`);
    - the next pass settles it.
  - `a_settled_refusal_is_settled_once`: a third settle pass after a successful one leaves the revision unchanged and the counts at 1.
  - `a_healthy_root_writes_nothing_on_its_settle_pass`: an idle root, and one with a running epoch (no squatter). The revision is unchanged across `settle_task_at`.
  - `an_accepted_creation_is_never_settled`: no squatter. The epoch runs, the slot stays held, and the metric has no `refused`.
  - In `wake_wait_segments.rs`, rename the pinned test to `an_epoch_creation_refused_by_its_target_frees_its_slot`. Assert `active().len() == 0` and `parks(&sink).len() == 2`.

- [ ] **Step 2: Run them to verify they fail**

  Run:
  - `cargo test -p rakka-agent --all-features --test refused_epoch_creation`
  - `cargo test -p rakka-agent --all-features --test wake_wait_segments an_epoch_creation_refused`

  Expected:
  - the healthy-root and accepted tests PASS;
  - the others FAIL with the slot held or the child open.

- [ ] **Step 3: Extract `settle_epoch_end`, and run the existing epoch tests**

  Run: `cargo test -p rakka-agent --all-features --test goal_lifecycle --test epoch_admission_ledger --test cancel_closes_the_wake_gate --test goal_stagnation`

  Expected: all pass. This is the extraction's guard: no behaviour change.

- [ ] **Step 4: Implement the helpers and the step, and wire it into `settle_side_effects`** (signatures above)

- [ ] **Step 5: Run them to verify they pass**

  Run: the two commands of Step 2.

  Expected: all pass.

- [ ] **Step 6: Commit**

```bash
git add crates/rakka-agent/src/task.rs crates/rakka-agent/tests/refused_epoch_creation.rs crates/rakka-agent/tests/wake_wait_segments.rs
git commit -m "Settle a refused epoch creation as a failed epoch on the settle pass (issue #246)"
```

### Task 3: The hand-released source, and every branch

**Files:**
- Modify: `crates/rakka-agent/src/task.rs` (`refused_epoch_creations` gains source 3; new parser; inline unit tests)
- Test: `crates/rakka-agent/tests/refused_epoch_creation.rs`

**Interfaces:**
- Consumes: Task 2's helpers.
- Produces: `fn epoch_wake_for_escrow_child(child: &AgentEscrowChildId) -> Option<AgentWakeId>`. It strips the `-gen-1` suffix and the `epoch-` prefix, then builds `AgentWakeId::new(format!("wake-{digest}"))`. It returns `Some` only when `epoch_escrow_child(&wake)` equals `child` (the round trip).

- [ ] **Step 1: Write the failing tests**
  - Inline `#[cfg(test)]` unit tests in `task.rs`:
    - `an_epoch_child_maps_back_to_its_wake`: a derived child gives back its wake;
    - `a_non_epoch_child_maps_to_no_wake`: `task-1-gen-1`, `epoch-x-gen-2` and `epoch--gen-1` all give `None`.
  - `the_stuck_state_an_older_build_left_is_repaired_after_a_hand_release` (#246's probe):
    - the stuck state is built with Task 2's crash recipe;
    - apply `CompleteWakeOccurrence`;
    - the next settle pass leaves the child absent, `consecutive_failures() == 1`, and the backoff re-wake parked;
    - after the re-wake, a parked second wake is admitted.
  - `a_running_epoch_released_by_hand_keeps_its_budget`: no squatter, the epoch runs, then `CompleteWakeOccurrence`. A settle pass leaves the child open and the metric without `refused`.
  - `an_ended_goal_returns_the_budget_and_promotes_nothing`: inject `LoseEnvelope`, admit, squat. Then retire the goal, whose settle pass delivers the creation and is refused. Assert the child is absent and nothing is active or promoted.
  - `a_cancelling_root_admits_nothing_and_then_finalizes` (Review Focus 2): inject `LoseEnvelope`, admit, squat. Then cancel the root, whose settle pass delivers the creation and is refused. Assert the child is absent and nothing is admitted. After one more `settle_task_at`, the root's status is `Cancelled`.
  - `two_refusals_settle_in_one_write` (Review Focus 1):
    - `unbounded_task_definition()` with `Parallel` and two wakes, both scopes squatted;
    - both children absent, `consecutive_failures() == 2`, two history entries, two `refused` counts;
    - the revision moved by the drive's writes plus exactly one step write.
  - `refusals_escalate_into_suspension`: `escalate_after_failures: Some(2)`, both scopes squatted. The first refusal, then the re-wake's admission of the second, also refused, leave the goal `Suspended`.
  - `a_refusal_that_escalates_at_once_parks_no_rewake` (Review Focus 5): `escalate_after_failures: Some(1)`. The goal is `Suspended`, `rewakes().backoff` is `None`, and the second wake stays pending.
  - `the_sharded_actor_settles_a_refused_creation`: the `wake_wait_segments.rs` sharded recipe (`AgentTaskEntityShardingSettings` with `with_wake_timers`). Squat, create, admit through the entity ref, then send `Describe`. The controller shows no active occurrence.

- [ ] **Step 2: Run them to verify they fail**

  Run:
  - `cargo test -p rakka-agent --all-features --lib epoch_child`
  - `cargo test -p rakka-agent --all-features --test refused_epoch_creation`

  Expected:
  - the unit tests fail to compile (no parser);
  - the probe test FAILS with the child open;
  - the branch tests pass or fail per Task 2. Record which in the ledger: a branch test that passes on arrival is a guard on code Task 2 already wrote.

- [ ] **Step 3: Implement `epoch_wake_for_escrow_child`, and add source 3 to `refused_epoch_creations`**

  For each open child of `task.escrow.outstanding()` whose wake maps back and is not active: it is a candidate when `settled_result(epoch_admission_operation_id(tenant, goal, wake), Creation)` is refused.

- [ ] **Step 4: Run them to verify they pass**

  Run: the two commands of Step 2.

  Expected: all pass.

- [ ] **Step 5: Commit**

```bash
git add crates/rakka-agent/src/task.rs crates/rakka-agent/tests/refused_epoch_creation.rs
git commit -m "Repair a refused epoch whose occurrence was released by hand (issue #246)"
```

### Task 4: Falsify, document, validate

**Files:**
- Modify: `docs/rakka-agents.md`: after the continuous-goal passage ending near line 790, add a "**A refused epoch creation**" passage covering what settles it, the failed-epoch accounting and backoff, the adopt answer, the three sources and the 64-entry limit.
- Modify: `docs/rakka-agent-observability-catalogue.md`: the `rakka.agent.epochs` row adds `refused` to its outcomes, and the `epoch-settled` detail is documented.
- Modify: `docs/rakka-compatibility.md`: a new "Issue #246" entry before "Run the default compatibility matrix:", covering what is new, what a deployment sees, mixed builds (spec 5.7, both variants) and rollback.
- Modify: `CHANGELOG.md`: a first entry under Unreleased/Fixed (or Added if no Fixed heading exists).
- Modify: the spec, adding "## 11. As built".

- [ ] **Step 1: Falsify**

  Break each guard in turn, run `cargo test -p rakka-agent --all-features --test refused_epoch_creation --test wake_wait_segments --lib`, record the failing tests, and restore with `git checkout`. The breaks are spec §7's list:
  1. drop the step;
  2. drop each adopt comparison (3 breaks);
  3. settle an accepted result;
  4. skip the escrow return;
  5. drop source 1;
  6. drop source 3;
  7. drop the child-id round trip;
  8. drop the "active or child open" guard;
  9. skip the second `park_owed_rewakes`;
  10. count `Cancelled`;
  11. skip the pre-check, then assert the healthy-root test fails.

  Expected: every break fails at least one test. A surviving break gets a test, ledgered as a ruling.

- [ ] **Step 2: Write the docs and spec section 11**

  Section 11 holds:
  - what was built;
  - the falsification table;
  - which branch tests passed on arrival;
  - any rulings.

- [ ] **Step 3: Run the doc and hygiene tests**

  Run: `cargo test -p rakka-agent --all-features --test compatibility_currency --test product_doc_currency && cargo test -p rakka-testkit --test repository_hygiene`

  Expected: pass.

- [ ] **Step 4: Validate**

  Run, with `$SCRATCH` the session scratchpad:
  - `cargo fmt --all`
  - `scripts/validate.sh > "$SCRATCH/validate.log" 2>&1; echo $? > "$SCRATCH/validate.exit"`
  - `scripts/package-check.sh` the same way.

  Expected: both exit files read `0`.

- [ ] **Step 5: Commit**

```bash
git add CHANGELOG.md docs/rakka-agents.md docs/rakka-agent-observability-catalogue.md docs/rakka-compatibility.md docs/superpowers/specs/2026-12-01-refused-epoch-creation-design.md crates/rakka-agent/tests/refused_epoch_creation.rs
git commit -m "Document the refused epoch creation settlement (issue #246)"
```
