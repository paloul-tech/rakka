# The Run's Two Time Limits Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A run has two time limits that both end it: the existing elapsed limit, and a new active-time limit that doesn't count the time the run rests on a wait for a person (issue #257, part 3).

**Architecture:**
- `max_wall_clock_millis` keeps its meaning. A new `max_active_millis` sits beside it on the ceilings and the grant's limits.
- A run with the new limit carries an active clock on its `AgentRunBudget`. The clock is counted in the run participant's `seal`, which runs once per write on every write path. One check, `check_time`, replaces `check_deadline` everywhere.
- `FireCheckpointTimers` ends a run past either limit. `next_wake` and a new `time_limit_at` report when, through one predicate shared with the fire.
- No call a turn committed leaves past either limit.
- Records that carry the new limit get a newer schema version, which older builds refuse.

**Tech Stack:** Rust 1.88 workspace; `rakka-agent` only, plus docs.

**Spec:** `docs/superpowers/specs/2026-12-12-run-time-limits-design.md`

## Global Constraints

**The limit**
- **New field:** `max_active_millis: Option<u64>` on `AgentBudgetCeilings` and `AgentBudgetLimits`, `#[serde(default, skip_serializing_if = "Option::is_none")]`.
- **New dimension:** `AgentBudgetDimension::ActiveTime`, label `active-time`. It is not conserved, so it is not in `CONSERVED` or `WORK`. `park_or_terminate` ends the run on it.
- **`max_wall_clock_millis` keeps its meaning.** `deadline() = started_at + max_wall_clock_millis`, unchanged. `WallClock`'s doc says "elapsed since the run accepted its assignment".
- **The waits that stop the active clock:** exactly `WaitingForApproval`, `WaitingForAuthorization` and `WaitingForReconciliation`, read from the run's status (owner's option A). It also stops for good once the run is winding down (`AgentRun::winding_down`) or has ended.
- **Admission's `BoundedBudgets` requirement does not change.**

**The clock**
- **Where it is counted:** in the run participant's `seal` (`run.rs`, `impl … AgentExchangeParticipant … fn seal`).
  - Count before the decision-sink branch.
  - Count only when the write changes something (`*before != *after`, compared before counting), so a no-op accept still writes nothing.
- **The fire never counts the clock.** It only reads it, so `unchanged_by` stays true for a fire with nothing due.
- **Time arithmetic saturates.** A clock that reads earlier on another pod adds nothing and never goes negative.

**Records**
- **A run without `max_active_millis` stays as it was.** Its record, budget, grant, definition and escrow ledger encode byte for byte as at `ee47f7b3`. It stays at run schema 2 and escrow ledger schema 1.
- **The run record:**
  - `CURRENT_AGENT_RUN_STATE_SCHEMA_VERSION` = 3.
  - New `INITIAL_AGENT_RUN_STATE_SCHEMA_VERSION` = 2, stamped on every new run.
  - The stamp is raised to 3 at acceptance only when the grant carries `max_active_millis`.
  - No write lowers a stamp.
  - The default policy's `RunState` window is minimum 1 to current 3.
- **The escrow ledger:**
  - `CURRENT_AGENT_ESCROW_LEDGER_SCHEMA_VERSION` = 2.
  - New `INITIAL_AGENT_ESCROW_LEDGER_SCHEMA_VERSION` = 1.
  - A ledger is stamped 2 only when its limits carry `max_active_millis`.
  - Its window stays N/N+1, which is 1 to 2.
- **The task state version doesn't change.**

**Behaviour**
- **The fire and `next_wake` share one predicate,** `AgentRun::time_limit_acts`. It holds when the run is not ended, not winding down and not resting on its result proposal (`loop_state.proposal().is_some()`).
- **The re-send after "not executed"** keeps the code `run-redispatch-past-deadline` for both limits.

**Process**
- `examples/coordination-capability-acceptance/tests/stack_margin.rs` must stay green. So must the run record's growth-reserve test, with every new value at its widest. There are 400 bytes to spare. If they don't fit, shorten the serde names.
- **Doc comments and lint:**
  - Every public item has a doc comment, and `clippy -D warnings` passes.
  - Don't add `-D warnings` to the doc build. Do check your own doc comments with `RUSTDOCFLAGS="-D warnings" cargo doc -p rakka-agent --all-features --no-deps`.
- **Clippy** runs under rustup stable: `T=$(rustup run stable rustc --print sysroot); env PATH="$T/bin:$PATH" cargo clippy -p rakka-agent --all-targets --all-features -- -D warnings`.
- **Cargo runs:**
  - Run `cargo clean` between tasks, never while another cargo run may be live.
  - Write long runs to a file and read `$?` directly, never through `tail`.
  - The shell is zsh.
- **Public repository:** no host, customer or personal names in code, tests, docs or commits.
- **Commits:** don't push, open a PR, post or publish anything. Commits end with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.

## Review Focus

1. **An accepted exchange that changes nothing,** such as a duplicate delivery to a run with an active limit, still writes nothing. The count must not burn a revision. Test in Task 4.
2. **A run that ended, then takes a post-terminal memory write,** adds no active time. Its clock stays frozen where it ended. Test in Task 4.
3. **A run past its elapsed limit while it waits on its children** is ended by the fire through the ordinary end path. Test in Task 6.
4. **A fire delivered to a run that is past a limit but already winding down for a cancel** changes nothing and keeps the cancel's reason. Test in Task 6.
5. **A grant narrowed from a definition with `max_active_millis` and a task without it** keeps the definition's limit, because unbounded is the identity. Unit test in Task 2.

## File Structure

| File | Responsibility |
|---|---|
| `src/loop_runtime.rs` | the three reserving methods (Task 1); `send_plan` checks time in every run (Task 5) |
| `src/budget.rs` | the field, the dimension and narrowing (Task 2); the escrow ledger stamp (Task 3); the clock, `check_time`, `active_end`, `time_limit_at` (Task 4) |
| `src/definition.rs` | the ceiling and `narrowing_violations` (Task 2) |
| `src/schema.rs`, `src/lib.rs` | the version constants and the run-state window (Task 3) |
| `src/run.rs` | the reservation sites (Task 1); stamps (Task 3); `seal` counts (Task 4); the re-send check (Task 4); `time_limit_acts`, `time_limit_at` and the fire (Task 6) |
| `src/query.rs` | `next_wake` and `time_limit_at` on `AgentOperationalSnapshot` (Task 6) |
| `tests/run_time_limits.rs` (new) | Tasks 4-6 |
| `tests/schema_compatibility.rs` | Task 3 |
| `tests/calls_at_once_deadline.rs` | two tests that flip (Task 5) |
| `docs/…`, `CHANGELOG.md` | Task 7 |

Paths are under `crates/rakka-agent/` unless they start with `docs/`, `examples/` or `CHANGELOG.md`.

**Test templates to borrow from, not import** (all in `tests/`):
- **A time-limited world** with a clock the test moves (`fx.clock`, `fx.now()`): `bounded`, `world`, `settle`, `apply`, `pass_the_deadline`, `commit_the_turn` and `approve` in `calls_at_once_deadline.rs`. It also has `assert_ended_for_time` and `assert_never_sent`.
- **An unknown outcome and its park:** `resend_past_deadline.rs`.
- **A cancel and a wind-down:** `run_end_waits.rs` and `wind_down_fence.rs`.
- **The snapshot at the clock:** `snapshot_now` and `park_on_approval` in `operational_query.rs`.
- **A fan-in wait:** `fan_in_*.rs`.
- **A post-terminal memory write:** `ended_world_configured` in `private_memory_promotion.rs`.
- **A schema gate:** `schema_compatibility.rs`.
- **Golden bytes from an older commit:** generate them with a `git worktree` at `ee47f7b3`, in the scratchpad, and remove the worktree after.

---

### Task 1: The held figure behind one method

Part 2's final review, deferred to this part. This is a refactor and changes no behaviour.

**Files:**
- Modify: `src/loop_runtime.rs` (near `attempts_held_uncounted`, ~930, and `budget_mut`, ~1762)
- Modify: `src/run.rs:3628`, `:4727`, `:6596` and `:7804`

**Interfaces:**
- Produces three `AgentLoopState` methods. Each reads `self.attempts_held_uncounted()` and calls the budget method of the same name:
  - `pub(crate) fn reserve_model_turn(&mut self, max_attempts: u32, now: AgentTimestampMillis) -> Result<(), AgentBudgetExhaustion>`
  - `pub(crate) fn reserve_tool_turn(&mut self, count: u64, total_attempts: u64, now: AgentTimestampMillis) -> Result<(), AgentBudgetExhaustion>`
  - `pub(crate) fn reserve_attempts(&mut self, max_attempts: u32) -> Result<(), AgentBudgetExhaustion>`
- No other site in the crate calls `attempts_held_uncounted()` to pass it to a reservation. The method stays for the test at `run.rs:14674` and for readers.

- [ ] **Step 1:** Add the three methods. Their docs say why: the held figure is read in the same place it is used, so a stale or wrong figure can't be passed.
- [ ] **Step 2:** Replace the four call sites. Each becomes one call on `run.loop_state`.
- [ ] **Step 3:** Run `cargo test -p rakka-agent --all-features`. Expected: everything passes as before (2,445 or more).
- [ ] **Step 4:** Check with `grep -n 'attempts_held_uncounted()' src/run.rs`. Expected: only the test at ~14674.
- [ ] **Step 5:** Commit: "Reserve with the held figure read in one place (issue #257)".

### Task 2: The new limit and its dimension

**Files:**
- Modify: `src/budget.rs`: `AgentBudgetDimension` (~180), `is_conserved`, `as_label`, the exhaustive matches (~418, ~435, ~668, ~695), `AgentBudgetLimits` (~505-560)
- Modify: `src/definition.rs:415-520`
- Test: unit tests in `src/budget.rs` and `src/definition.rs`

**Interfaces:**
- Produces:
  - `AgentBudgetCeilings::max_active_millis: Option<u64>`
  - `AgentBudgetLimits::max_active_millis: Option<u64>`
  - `AgentBudgetDimension::ActiveTime`
  - `unbounded()` sets the field `None`, `from_ceilings` copies it, and `narrowed_to` takes the tighter value, as for `max_wall_clock_millis`.
- `narrowing_violations` checks 10 dimensions.

- [ ] **Step 1: Write the failing tests**
  - `active_time_is_a_limit_not_a_quantity`:
    - `!AgentBudgetDimension::ActiveTime.is_conserved()`;
    - `as_label() == "active-time"`;
    - it appears in neither `CONSERVED` nor `WORK`.
  - `limits_without_an_active_limit_serialize_as_before`:
    - `serde_json::to_string(&AgentBudgetLimits::unbounded())` equals the string `ee47f7b3` produced;
    - the same for `AgentBudgetCeilings::unbounded()` and for a ceilings value with every other field set. Produce the strings with a worktree at that commit.
  - `an_active_limit_round_trips`: `Some(1_000)` survives a JSON round trip on both types.
  - `narrowing_keeps_the_tighter_active_limit` (Review Focus 5):
    - `Some(1_000)` narrowed to `None` gives `Some(1_000)`;
    - `None` narrowed to `Some(500)` gives `Some(500)`;
    - `Some(1_000)` narrowed to `Some(500)` gives `Some(500)`.
  - In `definition.rs`, `a_narrowed_envelope_cannot_widen_or_unbound_the_active_limit`. The ceiling is `Some(1_000)`. A candidate of `None` gives one `Budget` violation naming `max_active_millis` "unbounded". A candidate of `Some(2_000)` gives one that "exceeds the ceiling 1000".
- [ ] **Step 2:** Run `cargo test -p rakka-agent --lib -- active_limit active_time narrowing`. Expected: these fail to compile.
- [ ] **Step 3: Implement** the field, the dimension and the narrowing.
  - Give `max_active_millis` a doc on both types: "Maximum active time, in milliseconds: the run's time less the time it rests on a wait for a person (`WaitingForApproval`, `WaitingForAuthorization`, `WaitingForReconciliation`)."
  - Correct `WallClock`'s doc.
  - For each exhaustive `match`, `ActiveTime` goes where `WallClock` goes.
- [ ] **Step 4:** Run `cargo test -p rakka-agent --all-features`. Expected: everything passes.
- [ ] **Step 5:** Run `grep -rln 'concurrent-effects' docs/ crates/`. Every list of every dimension label it finds outside `CHANGELOG.md` gains `active-time`, or the list goes to Task 7 if it is in `docs/`.
- [ ] **Step 6:** Commit: "Add the active-time limit and its dimension (issue #257)".

### Task 3: Record versions

**Files:**
- Modify: `src/schema.rs` (~84 and ~128; `AgentSchemaPolicy::n_plus_one`, ~591)
- Modify: `src/lib.rs:506`
- Modify: `src/run.rs`:
  - `unassigned` (~1418);
  - `backfill_terminal_at` (~1623);
  - the terminal stamp (~1964);
  - `accept_assignment`.
- Modify: `src/budget.rs`, where `AgentEscrowLedger` is created (~797).
- Test: `tests/schema_compatibility.rs`

**Interfaces:**
- Consumes: Task 2's `max_active_millis`.
- Produces: `pub const INITIAL_AGENT_RUN_STATE_SCHEMA_VERSION: StateSchemaVersion` = 2 and `pub const INITIAL_AGENT_ESCROW_LEDGER_SCHEMA_VERSION: StateSchemaVersion` = 1, both exported from `lib.rs`. The two `CURRENT_…` constants become 3 and 2.

- [ ] **Step 1: Write the failing tests** in `tests/schema_compatibility.rs`:
  - `a_run_without_the_active_limit_stays_at_version_2`: a run created and assigned with a grant that has no `max_active_millis` is stamped 2, and still 2 after it ends.
  - `a_run_with_the_active_limit_is_stamped_3_at_acceptance`: it is stamped 3 after acceptance, and still 3 after it ends.
  - `a_version_2_reader_refuses_a_version_3_run`: `AgentSchemaPolicy::default().with_compatibility(RunState, AgentSchemaCompatibility::n_plus_one(StateSchemaVersion::new(2)))` refuses the version 3 record with `schema-version-too-new`.
  - `the_default_policy_still_reads_a_version_1_run`:
    - `compatibility(RunState)` has minimum 1 and current 3;
    - a version 1 record loads;
    - `AgentRunTerminalStampBackfill` repairs a terminal version 1 record and raises it to 2, not 3.
  - `an_escrow_ledger_is_stamped_2_only_with_the_active_limit`: a ledger with the limit is stamped 2, one without is stamped 1, and a reader whose escrow window is `n_plus_one(1)` refuses the version 2 ledger.
- [ ] **Step 2:** Run `cargo test -p rakka-agent --test schema_compatibility`. Expected: the new tests fail.
- [ ] **Step 3: Implement.**
  - `unassigned` stamps `INITIAL_…`.
  - The terminal stamp and the backfill raise the stamp to at least `INITIAL_…`, and never lower it.
  - `accept_assignment` raises it to `CURRENT_…` when the grant's limits carry `max_active_millis`.
  - The ledger's constructor stamps 2 when its limits carry it, else 1.
  - `n_plus_one()` then widens `RunState` to minimum 1 with `with_compatibility`. Its doc says why: version 3 changes nothing about how a version 1 record decodes, and the terminal stamp backfill must keep reading the records it repairs.
  - Update the version constants' docs.
- [ ] **Step 4:** Run `cargo test -p rakka-agent --all-features`. Expected: everything passes. Any test that pinned version 2 as current for a new run now pins `INITIAL_…`.
- [ ] **Step 5:** Commit: "Stamp records that carry the active limit with a newer version (issue #257)".

### Task 4: The active clock and the checks

**Files:**
- Modify: `src/budget.rs`: `AgentRunBudget` (~1185), `allocate`, `check_deadline` (~1685), every caller in the file (~1313-1601)
- Modify: `src/loop_runtime.rs:1042` (only the method name changes in this task)
- Modify: `src/run.rs`:
  - the participant's `seal` (~8554);
  - the re-send check (~6599);
  - the growth-reserve tests.
- Test: unit tests in `src/budget.rs`; create `tests/run_time_limits.rs`.

**Interfaces:**
- Consumes: Task 2's field and dimension.
- Produces on `AgentRunBudget`:
  - A private field `active: Option<AgentActiveClock>`, `#[serde(default, skip_serializing_if = "Option::is_none")]`. It is `Some` exactly when `limits.max_active_millis` is `Some`.
  - A private serde struct `AgentActiveClock { used_millis: u64, counted_at: AgentTimestampMillis, stopped: bool }`.
  - `allocate` sets `Some(AgentActiveClock { used_millis: 0, counted_at: started_at, stopped: false })` when the limit is set.
  - `pub fn active_millis(&self, now: AgentTimestampMillis) -> Option<u64>`: the used time, plus `now − counted_at` (saturating) unless stopped. `None` without the limit.
  - `pub fn active_clock_stopped(&self) -> bool`: `false` without the limit.
  - `pub(crate) fn count_active(&mut self, now: AgentTimestampMillis, stop: bool)`: adds the stretch unless stopped, sets `counted_at = now` and sets `stopped = stop`. It does nothing without the limit.
  - `pub fn active_end(&self) -> Option<AgentTimestampMillis>`:
    - if `used ≥ limit`, `counted_at − (used − limit)`;
    - else if the clock is running, `counted_at + (limit − used)`;
    - else `None`. All arithmetic saturates.
  - `pub fn time_limit_at(&self) -> Option<AgentTimestampMillis>`: the earlier of `deadline()` and `active_end()`.
  - `pub(crate) fn check_time(&self, now: AgentTimestampMillis) -> Result<(), AgentBudgetExhaustion>` replaces `check_deadline`.
    - The elapsed deadline is checked first, exactly as today.
    - Then active time: `active_millis(now) ≥ limit` gives `AgentBudgetExhaustion::new(ActiveTime, limit, active_millis(now))`.
    - Every former `check_deadline` caller calls it.
  - **Invariant:** for every `now` at or after the clock's `counted_at`, `check_time(now)` is `Err` exactly when `time_limit_at()` is `Some(t)` with `t ≤ now`. Before `counted_at`, which only a clock that steps back can give, a run already over its limit is `Err` while its end instant reads later.
- In `run.rs`, `seal` calls `count_active(now, stop)` on `after`'s budget when `*before != *after`, before the decision-sink branch. `stop` is true when `after`'s status is one of the three person waits, or `after.run` is winding down or terminal.

- [ ] **Step 1: Write the failing unit tests** in `budget.rs`:
  - `a_running_clock_counts_and_a_stopped_one_does_not`:
    - limit 1,000, allocated at 0;
    - `count_active(400, true)` gives `active_millis(5_000) == Some(400)`;
    - `count_active(5_000, false)` then `active_millis(5_600) == Some(1_000)`.
  - `a_clock_that_steps_back_adds_nothing`: counted at 1,000, then `count_active(900, false)` leaves the used time unchanged, and `active_millis(800)` equals the used time.
  - `the_active_end_while_running_stopped_and_over`:
    - running, used 400 at 400: `Some(1_000)`;
    - stopped and under: `None`;
    - stopped with used 1,100 counted at 2,000: `Some(1_900)`.
  - `check_time_and_time_limit_at_agree`: for each state above, and each `now` among {its end − 1, its end, its end + 1, its `counted_at`} that is at or after its `counted_at`, `check_time(now).is_err() == time_limit_at().is_some_and(|t| t <= now)`.
  - `the_elapsed_limit_is_checked_before_the_active_one`: both crossed gives `WallClock`.
  - `active_exhaustion_reports_the_limit_and_the_time_used`: `ActiveTime`, limit 1,000, consumed 1,000 at the instant it crosses.
  - `a_budget_without_the_active_limit_serializes_as_before`: the JSON of an allocated, charged budget equals `ee47f7b3`'s.
- [ ] **Step 2: Write the failing integration tests** in `tests/run_time_limits.rs`, with an active limit and no elapsed limit unless stated:
  - `waiting_for_an_approval_stops_the_active_clock`: the run's call parks behind a gate. Move the clock on 1,000,000. `active_millis(now)` is unchanged, and `active_clock_stopped()` holds. Approve: the clock runs again from the approval.
  - `the_status_stops_it_even_while_other_calls_run` (option A): a turn of three calls, one gated, and two sent. `WaitingForApproval` holds while the two run, and the clock is stopped over that stretch.
  - `waiting_for_reconciliation_stops_it`: an unknown outcome parks the run, and no active time is added until the answer.
  - `the_next_turn_ends_a_run_out_of_active_time`:
    - active limit 1,000;
    - the clock passes 1,000 of active time while a call is out;
    - its result's settle pass charges the next turn and ends the run `BudgetExhausted { ActiveTime, limit: 1000 }`;
    - a run that spent the same time waiting for a person does not end.
  - `each_kind_of_write_counts`: a command transition, a settle-pass write and an accepted exchange each move `counted_at` to their `now`, and add the stretch.
  - `a_write_that_changes_nothing_is_not_made` (Review Focus 1): a duplicate delivery of an already accepted exchange leaves the record's revision unchanged.
  - `an_ended_run_adds_no_active_time` (Review Focus 2): after the end, a post-terminal memory promotion and its result leave `active_millis` where the end left it, at any later `now`.
  - `a_re_send_past_the_active_limit_is_refused`: "not executed" after the active limit is refused `run-redispatch-past-deadline`, with an exhaustion on `ActiveTime`.
- [ ] **Step 3:** Run `cargo test -p rakka-agent --lib budget` and `cargo test -p rakka-agent --test run_time_limits`. Expected: the tests fail to compile or fail.
- [ ] **Step 4: Implement** as in Interfaces.
  - Set the growth-reserve tests' new values to their widest: `used_millis` and `counted_at` at `u64::MAX`, and `max_active_millis: Some(u64::MAX)`.
- [ ] **Step 5:** Run `cargo test -p rakka-agent --all-features` and `cargo test -p rakka-example-coordination-capability-acceptance --test stack_margin`. Expected: everything passes.
- [ ] **Step 6:** Commit: "Count a run's active time at every write and check both limits (issue #257)".

### Task 5: No call leaves past either limit

**Files:**
- Modify: `src/loop_runtime.rs:960-1060` (`send_plan` and its doc)
- Modify: `tests/calls_at_once_deadline.rs:587` and `:863`
- Test: `tests/run_time_limits.rs`

**Interfaces:**
- Consumes: Task 4's `check_time`.
- `send_plan` checks `self.budget.check_time(now)` whenever step 3 took a call, in every run.
  - The `limit.is_some()` condition goes.
  - So does the exemption for a grant issued at or after the deadline.
  - What `past_deadline` carries is now either limit's exhaustion.

- [ ] **Step 1: Write the failing tests** in `run_time_limits.rs`:
  - `a_call_approved_after_the_elapsed_limit_is_not_sent`:
    - an elapsed limit and no limit on calls at once;
    - the gate is approved after the deadline, before any fire;
    - the call is never sent, and the run ends `BudgetExhausted { WallClock }`.
  - `an_unlimited_run_past_its_active_limit_does_not_send_a_committed_call`:
    - an active limit, no limit on calls at once;
    - a committed call is left unsent (use `store_a_result_alone`'s trick or the recovered-after-the-deadline shape at `calls_at_once_deadline.rs:819`);
    - the next pass is past the active limit;
    - the call is not sent, and the run ends `BudgetExhausted { ActiveTime }`.
- [ ] **Step 2: Flip two tests in `calls_at_once_deadline.rs`.**
  - `a_call_approved_after_the_deadline_is_still_sent` becomes `a_call_approved_after_the_deadline_is_not_sent`. It asserts `assert_never_sent` and `assert_ended_for_time`.
  - `an_unlimited_run_that_recovers_after_its_deadline_still_sends` becomes `an_unlimited_run_that_recovers_after_its_deadline_ends_instead_of_sending`.
  - Correct the module doc's statements about the exemption.
- [ ] **Step 3:** Run `cargo test -p rakka-agent --test run_time_limits --test calls_at_once_deadline`. Expected: the four fail.
- [ ] **Step 4: Implement.** Correct `send_plan`'s doc: drop "until part 3 of issue #257" and the late-grant paragraph, and say both limits.
- [ ] **Step 5:** Run `cargo test -p rakka-agent --all-features`. Expected: everything passes. Any other test that pinned sending past the deadline is corrected the same way, and named in the report.
- [ ] **Step 6:** Commit: "Send no call past either time limit (issue #257)".

### Task 6: The fire, `next_wake` and `time_limit_at`

**Files:**
- Modify: `src/run.rs`:
  - `AgentRun` (near `winding_down`, ~764);
  - `fire_checkpoint_timers` (~7864) and its doc;
  - `FireCheckpointTimers`' doc (~11160).
- Modify: `src/query.rs`: `AgentOperationalSnapshot` (~783-822) and its derivation (~925)
- Test: `tests/run_time_limits.rs`

**Interfaces:**
- Consumes: Task 4's `time_limit_at`, `check_time` and `active_millis`.
- Produces on `AgentRun`:
  - `pub(crate) fn time_limit_acts(&self) -> bool`: true when the run is not terminal, not `winding_down()`, and `loop_state.proposal().is_none()`.
  - `pub(crate) fn time_limit_at(&self) -> Option<AgentTimestampMillis>`: `time_limit_acts()` and then the budget's `time_limit_at()`.
- `fire_checkpoint_timers` ends the run after its sweep, through `end_when_settled(state, AgentRunTerminalReason::BudgetExhausted { exhaustion }, now)`, when `time_limit_acts()` holds and `check_time(now)` is `Err`.
- `AgentOperationalSnapshot`:
  - `next_wake` becomes the minimum of today's checkpoint wakes and `run.time_limit_at()`.
  - New field `pub time_limit_at: Option<AgentTimestampMillis>`, `#[serde(default)]`, equal to `run.time_limit_at()`.

- [ ] **Step 1: Write the failing tests** in `run_time_limits.rs`. Each asserts the snapshot, through `snapshot_now`, where it says so.
  - `the_fire_ends_a_run_parked_past_its_elapsed_limit` (design case 1):
    - elapsed limit, parked on an approval with no SLA;
    - `next_wake` and `time_limit_at` equal `deadline()`;
    - a fire one millisecond before changes nothing (`Unchanged`);
    - a fire at the deadline ends it `BudgetExhausted { WallClock }`, and the approval is closed.
  - `while_a_person_decides_no_active_end_is_reported` (case 2):
    - active limit only, parked on an approval;
    - `time_limit_at` and `next_wake` are `None`;
    - a fire far in the future changes nothing.
    - After the approval, `time_limit_at` is `active_end()` and the fire ends the run there `ActiveTime`.
  - `a_run_resting_on_its_proposal_is_not_ended_by_the_fire` (case 6):
    - past both limits while it rests on its proposal;
    - `time_limit_at` and `next_wake` are `None`, and the fire answers `Unchanged`;
    - the task's feedback then makes its next turn charge end it.
  - `the_end_waits_for_a_call_out` (case 7): the fire ends the run while a tool call is out. The run rests `Cancelling` with the reason recorded, and ends under `ActiveTime` when the result lands.
  - `two_fires_end_the_run_once` (case 14): the second fire answers `Unchanged`.
  - `a_run_stopped_and_already_over_is_ended_by_the_next_fire` (case 15):
    - the clock crosses the limit, and then an unknown outcome parks the run before any fire;
    - `time_limit_at` equals `active_end()`, which is at or before `now`;
    - the fire ends it, and it waits `WaitingForReconciliation` for the answer.
  - `a_run_waiting_on_its_children_is_ended_at_its_elapsed_limit` (Review Focus 3): a closed fan-in is awaited and the fire passes the deadline. The run ends `WallClock` through the ordinary end path, and what happens to its children is what happens on any end.
  - `a_fire_finds_a_cancelling_run_as_it_is` (Review Focus 4): a cancel is requested and a call is out. A fire past the limit changes nothing, and the run's reason stays the cancel's.
- [ ] **Step 2:** Run `cargo test -p rakka-agent --test run_time_limits`. Expected: the new tests fail.
- [ ] **Step 3: Implement.**
  - `next_wake`'s doc says it now includes the instant a time limit will end the run, from the predicate the fire reads.
  - `time_limit_at`'s doc says what the person being asked should see: while the run waits for a person, the instant its elapsed limit ends it.
- [ ] **Step 4:** Run `cargo test -p rakka-agent --all-features`. Expected: everything passes.
  - Tests in `operational_query.rs` and elsewhere whose fixture has an elapsed limit may now report it in `next_wake`. Correct each only where the new value is the right one, and name each in the report.
- [ ] **Step 5:** Commit: "Fire a run's time limits and report when they end it (issue #257)".

### Task 7: Documents

**Files:**
- Modify: `docs/rakka-agents.md` (Budgets; part 1's text about the deadline at the send step, ~425-445)
- Modify: `docs/rakka-compatibility.md`:
  - a new entry after #257 part 2's;
  - amend part 1's entry (~1762, ~1764) and #253's (~1670);
  - the run-state version paragraph (~208).
- Modify: `docs/plans/rakka-agent/spec.md` 9.7 (~995-1040)
- Modify: `CHANGELOG.md`, Unreleased

- [ ] **Step 1: `docs/rakka-agents.md`.** Cover:
  - the two limits;
  - the three waits that stop the active clock, even while other calls run;
  - that the clock is counted at each write and frozen at the end;
  - the fire, `next_wake` and `time_limit_at`;
  - the proposal exception;
  - that no call leaves past either limit.
  Remove "until part 3 of issue #257".
- [ ] **Step 2: `docs/rakka-compatibility.md`.**
  - The new entry has: what was wrong, what changes, what a host meets, and mixed builds and rollback.
  - **Compile:** the new field and dimension, and `check_time` (crate-private).
  - **Behaviour for runs without the new limit:**
    - the elapsed limit fires;
    - every run checks time at the send step;
    - a late approval is no longer sent;
    - a crashed unlimited run ends instead of sending.
  - **Records:**
    - run 3 and escrow 2, stamped only with the limit;
    - the run-state window reads 1 to 3;
    - the task state is unchanged.
  - **Rollout rule:** deploy to every replica before setting `max_active_millis`. Below this build, a rollback refuses the runs, tasks and goals that carry it, and never drops it.
  - **The run-ended report:** an older task replica that can't read `active-time` ends its task `unreported`.
  - **Amend the older entries** this makes untrue, in part 1's parenthetical style. The 0.2.0 section stays as it is.
- [ ] **Step 3: `spec.md` 9.7.** Both time dimensions are realized:
  - elapsed from acceptance;
  - active less the three person waits.
  The runtime MUST end a live run past either one when its timers fire, and a run resting on its result proposal is not ended by them.
- [ ] **Step 4: `CHANGELOG.md`.** One Unreleased entry.
- [ ] **Step 5:** Run `cargo test -p rakka-agent --features otel --test compatibility_currency --test product_doc_currency` and the rustdoc check. Expected: exit 0.
- [ ] **Step 6:** Run `scripts/validate.sh > <scratchpad>/validate-p3.log 2>&1; echo $?`. Expected: `0`.
- [ ] **Step 7:** Commit: "Document the run's two time limits (issue #257)".
