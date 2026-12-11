# Calls At Once Wait Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A turn over a run's limit on calls at once commits all its calls and sends them as slots free up. Memory writes no longer count. A turn that doesn't fit under the cap of eight waits for room (issue #257, part 1).

**Architecture:**
- The two turn reservations stop comparing a level. Only a limit of zero still ends the run.
- `dispatch_effects` decides inside its one transition what to make `Ready`: first the kinds that don't wait, then the waiting turn calls up to the free slots, approved ones first. In a limited run it checks the deadline before it sends a turn call, and ends the run there if the deadline has passed.
- `loop_would_step` and `has_resumed` share one "waits for room" check against `AGENT_RUN_MAX_PENDING_EFFECTS`.

**Tech Stack:** Rust 1.88 workspace; `rakka-agent` only, plus docs.

**Spec:** `docs/superpowers/specs/2026-12-11-calls-at-once-wait-design.md`

## Global Constraints

- No new durable field, status, error code, decision kind, exchange kind or metric. No record schema version changes, and every record encodes byte for byte as before.
- **Slots.** A `Ready` effect holds a slot unless `kind().outside_the_turn()` (memory promotion, claim append). Nothing else holds one. The count is written once, as `AgentLoopState::calls_at_once`, and the send step and every test read it there.
- **Waiting kinds.** Exactly `AgentRunEffectKind::committed_by_a_turn`: model call, tool call, A2A send, workflow start. Every other kind is made `Ready` as today.
- **Limit of zero.** It still ends the run at its first model call as `BudgetExhausted { ConcurrentEffects, limit: 0, consumed: 0 }`, checked after the deadline and before loop iterations.
- `AGENT_RUN_MAX_PENDING_EFFECTS` stays 8, and a command past it is still refused `effect-pending-overflow`.
- `reserve_model_turn` and `reserve_tool_turn` lose their `outstanding` parameter. Nothing else public changes signature.
- **Each run's record is changed only inside a `host.initiate` closure**, deciding from the closure's own state. Nothing is written when nothing changes.
- `examples/coordination-capability-acceptance/tests/stack_margin.rs` must stay green.
- Every public item has a doc comment, and `clippy -D warnings` passes. Don't add `-D warnings` to the doc build. Do check your own doc comments with `RUSTDOCFLAGS="-D warnings" cargo doc -p rakka-agent --all-features --no-deps`.
- Run clippy under rustup stable: `T=$(rustup run stable rustc --print sysroot); env PATH="$T/bin:$PATH" cargo clippy -p rakka-agent --all-targets --all-features -- -D warnings`.
- `cargo clean` between tasks, never while another cargo run may be live. Write long runs to a file and read `$?` directly, never through `tail`.
- Public repository: no host, customer or personal names in code, tests, docs or commits.
- Don't push, open a PR, post or publish anything. Commits end with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.

## Review Focus

1. **A limit above the cap**, such as 20. A turn of eight calls goes out at once, as with no limit. Test in Task 1.
2. **A delegation holds its slot only while it is handed over.** Under a limit of one, a turn with two delegations sends the second as soon as the first send settles, while the first child still works. Test in Task 1.
3. **A goal evaluation behind an open human-review gate holds no slot.** Under a limit of one, a turn's call goes out beside it. Test in Task 1.
4. **A run passivated with calls waiting, then settled from a fresh facade** with no new command, sends the next waiting call. Test in Task 2.
5. **Two facades run the send step on the same record.** The stale one's commit conflicts, and the record never holds more `Ready` turn calls than the limit allows. Test in Task 2.

## File Structure

| File | Responsibility |
|---|---|
| `src/budget.rs` | the reservations lose the level; the zero check |
| `src/loop_runtime.rs` | `calls_at_once`; `send_plan`, the pure decision of what the send step makes `Ready` and whether the deadline has passed |
| `src/run.rs` | the reservation call sites; `dispatch_effects` applies `send_plan` inside its transition and ends a run past its deadline; `waits_for_room` in `loop_would_step` and `has_resumed` |
| `tests/calls_at_once.rs` (new) | Tasks 1 and 2: what waits, what holds a slot, order, ends and recovery |
| `tests/calls_at_once_deadline.rs` (new) | Task 3 |
| `tests/room_under_the_cap.rs` (new) | Task 4 |
| `tests/run_end_waits.rs` | one test moves to the deadline (Task 1) |
| `docs/…`, `CHANGELOG.md` | Task 5 |

Paths are under `crates/rakka-agent/` unless they start with `docs/`, `examples/` or `CHANGELOG.md`.

**Test templates to borrow from, not import:** a deadline definition and a clock jump with `fx.clock.store(…, Ordering::SeqCst)` (`tests/resend_past_deadline.rs`); a goal evaluation and the `standing`/`settle`/`record` helpers (`tests/run_end_waits.rs`); promotion and claim-append commands (`tests/private_memory_promotion.rs`, `tests/communal_claim_append.rs`); a live straggler's workflow cancel (`tests/failed_straggler_cancel.rs`, `straggler_cancel`); delegations (`common::delegation_config`, `tests/fan_out_fan_in.rs`); real dispatch and approvals (`common::AuthorityFixture`); a store crash (`testkit::CrashingStateStore::crash_at`); segments (`InMemoryAgentSegmentSink`, as in `tests/checkpoint_reconciliation.rs`).

---

### Task 1: The limit moves from the turn to the send step

**Files:**
- Modify: `src/budget.rs` (`reserve_model_turn` `:1300`, `reserve_tool_turn` `:1334`, `check_concurrency` `:1358`, unit test `:1914`, the module doc `:106`)
- Modify: `src/loop_runtime.rs` (beside `outstanding_effects` `:895`)
- Modify: `src/run.rs` (`prepare_context` `:3491`, `evaluate_model_output` `:4589`, `dispatch_effects` `:10675`, the doc of `park_or_terminate` `:1955`)
- Modify: `tests/run_end_waits.rs:1041`
- Create: `tests/calls_at_once.rs`

**Interfaces — Produces:**

```rust
// budget.rs
impl AgentRunBudget {
    pub fn reserve_model_turn(&mut self, max_attempts: u32, now: AgentTimestampMillis)
        -> Result<(), AgentBudgetExhaustion>;
    pub fn reserve_tool_turn(&mut self, count: u64, total_attempts: u64, now: AgentTimestampMillis)
        -> Result<(), AgentBudgetExhaustion>;
    fn check_concurrency(&self) -> Result<(), AgentBudgetExhaustion>; // Err only for Some(0)
}

// loop_runtime.rs
impl AgentLoopState {
    /// `Ready` effects whose kind is not `outside_the_turn`.
    pub fn calls_at_once(&self) -> usize;
    pub(crate) fn send_plan(&self, winding_down: bool) -> AgentSendPlan;
}
pub(crate) struct AgentSendPlan {
    /// Effects to make `Ready`, in the order they are marked.
    pub(crate) ready: Vec<AgentEffectId>,
}
```

- [ ] **Step 1: Move the test that used this limit to end a run**

In `a_run_out_of_budget_waits_for_the_evaluation_it_sent`, replace `max_concurrent_effects: Some(1)` with `max_wall_clock_millis: Some(RUN_MS)`, where `const RUN_MS: u64 = 10_000_000`. Store `RUN_MS + 1_000` into `fx.clock` just before `settle(&fx)`. Keep every assertion, and add one: the snapshot's terminal reason is `BudgetExhausted` with `exhaustion.dimension == AgentBudgetDimension::WallClock`. Update the doc comment: the next turn starts past the run's deadline.

- [ ] **Step 2: Run it. It passes, because the deadline already ends a turn**

Run: `cargo test -p rakka-agent --test run_end_waits -- a_run_out_of_budget_waits_for_the_evaluation_it_sent`
Expected: PASS. Then break the clock jump, see it fail, and restore it.

- [ ] **Step 3: Write the failing tests in `tests/calls_at_once.rs`**

Give the file a helper `async fn assert_within(fx: &Fixture, limit: usize, at: &str)` that asserts `loop_state.calls_at_once() <= limit` and names `at`. Call it after every settle in each test where only turn calls are out. A test with a goal evaluation or a workflow cancel out asserts its counts directly, because those may pass the limit.

- `a_run_with_memory_writes_out_takes_its_next_turn_under_a_limit_of_one`: limit 1. While the model call is out, command one `PromoteMemory` and two `AppendClaim`, all `Ready`. The model calls one tool. After the settle the run is not terminal, the tool call is `Ready`, and `calls_at_once() == 1`. The run then completes.
- `three_tool_calls_go_out_in_order_under_a_limit`, for limits 1 and 2: the model calls `a`, `b`, `c`. After the settle the first `limit` calls are `Ready` and the rest are `Pending`. Answer the oldest `Ready` call each time. After each settle the next call in order goes `Ready`, and `assert_within` holds. All three results land in the turn, the next model call is committed, and the run completes.
- `a_turn_that_cannot_afford_its_tool_calls_parks_with_nothing_sent`: limit 1 and `max_tool_calls: Some(2)`, with the model calling three tools. The run parks with `pending_top_up()` set for `ToolCalls`. No tool-call effect is recorded, and `fx.dispatched_effects()` does not change.
- `a_model_call_waits_while_a_goal_evaluation_is_out`: limit 1. While a tool call is out, `EvaluateGoal` commits and goes `Ready` at once, so `calls_at_once() == 2`. The tool's result ends the turn, and the next model call is committed `Pending`. Once the evaluation's result is recorded and settled, the model call is `Ready`.
- `a_workflow_cancel_goes_out_with_the_level_full`: limit 1. A straggler's `WorkflowCancelCall` is made `Ready` while a turn call holds the slot. A turn call committed meanwhile stays `Pending` until `calls_at_once() < 1`.
- `a_limit_of_zero_ends_the_run_at_its_first_model_call`: the terminal reason is `BudgetExhausted` with `dimension == ConcurrentEffects`, `limit == 0` and `consumed == 0`, and nothing reached the sink.
- `a_limit_above_the_cap_sends_a_turn_of_eight_at_once` (Review Focus 1): limit 20, eight tool calls, all `Ready` after one settle.
- `a_delegation_frees_its_slot_once_it_is_handed_over` (Review Focus 2): limit 1, two delegations in one turn. The second send goes `Ready` once the first send's result is recorded, while the first child task is still open.
- `a_gated_goal_evaluation_holds_no_slot` (Review Focus 3): limit 1, an evaluation behind an open human-review gate (`Pending`), and a turn's tool call goes `Ready` beside it.

- [ ] **Step 4: Run them and see them fail**

Run: `cargo test -p rakka-agent --test calls_at_once`
Expected: they fail to compile on `calls_at_once`. Add the method first, as a stub returning `outstanding_effects().count()`. Then they fail on the run ending `budget-exhausted`, or on more calls `Ready` than the limit. The zero test and the parking test may already pass. Say so in the report.

- [ ] **Step 5: Change the reservations in `src/budget.rs`**

Drop `outstanding` from both. `check_concurrency(&self)` returns `AgentBudgetExhaustion::new(ConcurrentEffects, 0, 0)` when `limits.max_concurrent_effects == Some(0)`, and `Ok(())` otherwise. Both reservations keep calling it right after `check_deadline`. Update the two call sites in `run.rs`, which drop their `outstanding` local. Rewrite both docs and the module doc at `:106` to say the level is enforced when a call is sent, not here.

Replace `a_concurrency_limit_is_checked_as_a_level_and_never_debited` with `a_reservation_ignores_the_level_and_refuses_only_a_limit_of_zero`. Under `Some(2)` three `reserve_tool_turn(1, 1, now)` calls all succeed and charge three tool calls. Under `Some(0)` a `reserve_model_turn(1, now)` fails with `(ConcurrentEffects, limit 0, consumed 0)` and charges nothing. Fix the other `reserve_tool_turn(1, n, 0, now)` calls in that module.

- [ ] **Step 6: Implement `calls_at_once` and `send_plan` in `src/loop_runtime.rs`**

`send_plan(winding_down)`:
1. Take every `Pending` effect that `is_dispatchable` and whose kind is not `committed_by_a_turn`. If `winding_down`, take only `exempt_from_wind_down_fence` kinds, and stop there.
2. `free` = the limit less `calls_at_once()` less the step-1 effects that hold a slot, saturating at 0. With no limit, `free` is unbounded.
3. Append the dispatchable `Pending` effects that are `committed_by_a_turn`, in record order, up to `free`.

Document the order. Task 2 puts approved calls first.

- [ ] **Step 7: Make `dispatch_effects` decide inside its transition**

- Read `winding_down` and the plan from `self.state()?` first. If `plan.ready` is empty, write nothing.
- Otherwise, inside `host.initiate`, compute `winding_down` and `send_plan` again from the closure's `state`, and mark each effect in `ready` with `mark_ready(now)`.
- The second half (hand every `Ready` effect to the sink) is unchanged.
- The return value is the number of effects the transition marked.
- Keep `winding_down`'s definition in one private function, `fn sends_only_exempt_kinds(state: &AgentRunState) -> bool`, used both outside and inside the closure.
- Update the doc of `dispatch_effects`, and of `park_or_terminate`: a concurrency ceiling now ends a run only at zero.

- [ ] **Step 8: Run the tests and see them pass**

Run: `cargo test -p rakka-agent --test calls_at_once --test run_end_waits`, then `cargo test -p rakka-agent --all-features > /private/tmp/claude-501/s/769390293429/scratchpad/t1.log 2>&1; echo $?`, then `cargo test -p rakka-example-durable-agent-acceptance` (its flow sets `max_concurrent_effects: Some(2)`)
Expected: `0`. Any test that relied on a turn ending at this limit is reported by name, with what it now does.

- [ ] **Step 9: Commit**

```bash
git add crates/rakka-agent
git commit -m "Have a turn over the limit on calls at once wait for slots (issue #257)"
```

---

### Task 2: Approved calls first; gates, unknown outcomes, ends and recovery

**Files:**
- Modify: `src/loop_runtime.rs` (`send_plan`, step 3)
- Test: `tests/calls_at_once.rs`

**Interfaces — Consumes:** `calls_at_once`, `send_plan(winding_down)`, `AgentSendPlan` (Task 1). **Produces:** nothing new.

- [ ] **Step 1: Write the failing tests**

- `an_approved_call_goes_before_an_earlier_one_that_needs_none`: limit 1. Tool `a` is out, then a turn commits `b` (no gate) and `c` (gated). Approve `c` while `a` holds the slot: `c` stays `Pending` and holds no slot. Answer `a` and settle: `c` is `Ready` and `b` is `Pending`.
- `an_approval_that_runs_out_while_its_call_waits_ends_the_run_as_a_late_one_does`, with `AuthorityFixture`'s real dispatch. Limited run: approve `c` with a short `expires_at`, then move the clock past it before a slot frees. Control run, no limit: approve the same way, then move the clock past `expires_at` before its first settle. Both runs end with equal `terminal_reason`, and neither gate is reopened.
- `an_unknown_outcome_gives_its_slot_to_the_next_call`: limit 1, three tool calls. The first is recorded `Indeterminate`, and the second goes `Ready` on the next settle. Answer the first `ConfirmedNotExecuted` while the second holds the slot: the first's new generation stays `Pending`. Answer the second: the first's new generation is `Ready`, and the third is still `Pending`.
- `a_cancel_with_calls_waiting_sends_none_of_them`: limit 1, three calls with one out, then `Cancel`. The two waiting calls end `Cancelled`, the sink never sees them, and `reserved_attempts()` equals the attempts of the call that is out. Run it again with the waiting call being a delegation: its cell settles failed.
- `a_failed_call_with_calls_waiting_sends_none_of_them`: as above, ended by a failed tool result.
- `a_crash_between_a_result_and_the_next_send_sends_each_call_once`: `CrashingStateStore::crash_at` on the send step's transition after a result is stored, then recover and settle. Then the same with a crash after `Ready` but before the sink write. Each call reaches the sink once (the sink's dedup count is 1 per ticket), and `assert_within` holds at every step.
- `a_passivated_run_sends_its_next_waiting_call_on_a_bare_settle` (Review Focus 4): with calls waiting, record a result through one facade. Drop it and settle from a fresh `fx.run()` with no command. The next call is `Ready`.
- `two_facades_never_send_past_the_limit` (Review Focus 5): two recovered facades on one run. The first settles and marks the next call. The second, holding the older record, settles: its write conflicts and changes nothing. `calls_at_once() <= 1` throughout.

- [ ] **Step 2: Run them; the first fails and the rest may pass**

Run: `cargo test -p rakka-agent --test calls_at_once`
Expected: `an_approved_call_goes_before_an_earlier_one_that_needs_none` fails with `b` `Ready`. For each test that passes at once, break the rule it holds (in `send_plan`, or by counting `Indeterminate` as a slot), see it fail, and restore. Report each.

- [ ] **Step 3: Put approved calls first in step 3 of `send_plan`**

Effects with `grant_for(effect).is_some()` come first, then the rest, each group in record order. A stable sort by `grant_for(...).is_none()` keeps record order inside each group.

- [ ] **Step 4: Run the tests and see them pass**

Run: `cargo test -p rakka-agent --test calls_at_once`, then the crate as in Task 1, Step 8.
Expected: `0`.

- [ ] **Step 5: Commit**

```bash
git add crates/rakka-agent
git commit -m "Send approved calls first when a turn waits for slots (issue #257)"
```

---

### Task 3: A waiting call is not sent past the deadline

**Files:**
- Modify: `src/loop_runtime.rs` (`send_plan`, `AgentSendPlan`)
- Modify: `src/run.rs` (`dispatch_effects`)
- Create: `tests/calls_at_once_deadline.rs`

**Interfaces — Consumes:** Task 1's names. **Produces:**

```rust
pub(crate) fn send_plan(&self, winding_down: bool, now: AgentTimestampMillis) -> AgentSendPlan;
pub(crate) struct AgentSendPlan {
    pub(crate) ready: Vec<AgentEffectId>,
    /// Set when step 3 would take a call checked against a deadline that has passed.
    pub(crate) past_deadline: Option<AgentBudgetExhaustion>,
}
```

- [ ] **Step 1: Write the failing tests** (`RUN_MS` as in Task 1)

- `a_call_waiting_at_the_deadline_is_never_sent`: limit 1 and `RUN_MS`, with three tool calls and one out. Move the clock past the deadline, then answer the one out and settle. The two waiting calls end `Cancelled`, and the sink never sees them. The run is terminal on that settle, with `BudgetExhausted` and `dimension == WallClock`. A fourth call, behind a gate still open, is cancelled too, and its gate closes.
- `the_end_waits_for_a_call_still_out`: limit 2 and three calls, two out. Past the deadline, answer one: the third is cancelled and the run is `Cancelling` with `budget-exhausted`. Answer the other: the run ends `Failed`.
- `a_call_approved_in_time_that_waited_is_held_to_the_deadline`: the grant's `issued_at` is before the deadline, and the call never goes out.
- `a_call_approved_after_the_deadline_is_still_sent`: the call's gate is still open at the deadline. Approve after it, with a slot free: the call goes `Ready` and the run is not terminal.
- `a_late_and_an_in_time_call_taken_together_end_the_run`: limit 2, both taken in one step past the deadline. The run ends, and neither is sent.
- `a_limited_run_that_recovers_after_its_deadline_ends_instead_of_sending`: limit 8, one tool call. Make the store fail the send step's transition (`CrashingStateStore::crash_at`), move the clock past the deadline, then recover and settle. The run ends for time, and the call is never sent.
- `an_unlimited_run_that_recovers_after_its_deadline_still_sends`: the same with no limit. The call reaches the sink.

- [ ] **Step 2: Run them and see them fail**

Run: `cargo test -p rakka-agent --test calls_at_once_deadline`
Expected: every test that expects the run to end fails, because the waiting call is sent. The two "still sent" tests may pass. Break the exemption and see the in-time test fail.

- [ ] **Step 3: Add the deadline to `send_plan`**

- It applies only when `!winding_down`, `limits().max_concurrent_effects.is_some()`, step 3 takes at least one call, and `budget().check_deadline(now)` is `Err`.
- A taken call is checked unless `grant_for(effect)` has `issued_at >= deadline`.
- If any taken call is checked, `past_deadline` is that error, and `ready` holds step 1's effects only.

- [ ] **Step 4: End the run in `dispatch_effects`'s transition**

Inside the closure, when `plan.past_deadline` is `Some`:
1. Call `end_when_settled(state, AgentRunTerminalReason::BudgetExhausted { exhaustion }, now)` first.
2. Compute `send_plan(true, now)` again, and mark its `ready`. A goal evaluation made `Ready` before the end would never be sent, and the end would wait for it for good.
3. Return `owed_run_exchanges(state, now)` as the transition's envelopes.

- Carry an `AgentRunError` out of the closure as `advance_loop` does (`rejection`).
- Count the end in the return value (marked plus one), so the pass runs another round.
- The outer pre-check must also write when `past_deadline` is `Some` and `ready` is empty.

- [ ] **Step 5: Run the tests and see them pass**

Run: `cargo test -p rakka-agent --test calls_at_once_deadline --test calls_at_once --test resend_past_deadline`, then the crate as before.
Expected: `0`.

- [ ] **Step 6: Commit**

```bash
git add crates/rakka-agent
git commit -m "End a run whose waiting call meets its deadline (issue #257)"
```

---

### Task 4: A turn that doesn't fit under the cap of eight waits for room

**Files:**
- Modify: `src/run.rs` (`loop_would_step` `:821`, `has_resumed` `:796`, unit tests near `:15067`)
- Create: `tests/room_under_the_cap.rs`

**Interfaces — Produces:**

```rust
impl AgentRun {
    /// At `PreparingContext`: outstanding >= AGENT_RUN_MAX_PENDING_EFFECTS.
    /// At `EvaluatingModelOutput`: outstanding + the pending turn's
    /// `tool_calls.len()` > AGENT_RUN_MAX_PENDING_EFFECTS. False at every other phase.
    fn waits_for_room(&self) -> bool;
}
```

"Outstanding" is `loop_state.outstanding_effects().count()`, which covers every kind, `Pending` and `Ready`.

- [ ] **Step 1: Write the failing tests**

- `a_turn_that_does_not_fit_waits_for_a_memory_write`, under a limit of one and under no limit: three memory writes out (one promotion, two claim appends) and a model turn of six tool calls. The settle succeeds, and no tool-call effect is recorded. Record one write's result and settle: all six are committed. Under the limit, one of them is `Ready`. A fourth write commanded while the turn waits is accepted and sent.
- `a_model_call_waits_for_room`: eight memory writes out at `PreparingContext`. The settle succeeds and commits no model call. Once one write settles, the model call is committed and sent.
- `no_resume_segment_closes_while_a_turn_waits_for_room`: with `InMemoryAgentSegmentSink`, the first test's model result closes no `RunResume` segment. The settle that commits the turn closes none either, since the run went on to `AwaitingTools`.
- In `run.rs`'s unit tests beside `:15067`: `has_resumed(false)` is false for a `Running` run at `EvaluatingModelOutput` whose outstanding effects plus tool calls exceed eight. It is true for the same run with room.

- [ ] **Step 2: Run them and see them fail**

Run: `cargo test -p rakka-agent --test room_under_the_cap`
Expected: the settle fails with `effect-pending-overflow`.

- [ ] **Step 3: Implement `waits_for_room`**

Use it in `loop_would_step`: the arms for `PreparingContext` and `EvaluatingModelOutput` return `!self.waits_for_room()`. Use it in `has_resumed`: a run that waits for room has not resumed, beside the top-up hold. Extend both docs, citing issue #257.

- [ ] **Step 4: Run the tests and see them pass**

Run: `cargo test -p rakka-agent --test room_under_the_cap --test private_memory_promotion`, then the crate as before.
Expected: `0`. `a_gated_promotion_at_the_checkpoint_bound_is_refused_whole` still passes.

- [ ] **Step 5: Commit**

```bash
git add crates/rakka-agent
git commit -m "Have a turn wait for room under the cap of eight (issue #257)"
```

---

### Task 5: Documents and the whole check

**Files:**
- Modify: `docs/rakka-agents.md` (Budgets `:349`, the top-up line `:785`, `:1198`)
- Modify: `docs/rakka-compatibility.md` (a bullet after the issue #254 bullet, `:1718`)
- Modify: `docs/plans/rakka-agent/spec.md` (9.7, `:990`), `docs/plans/rakka-agent/implementation-plan.md:785`
- Modify: `CHANGELOG.md` (Unreleased: a **Behaviour change** under Changed, and the two signatures)
- Modify: doc comments still describing the old rule: `max_concurrent_effects` (`src/budget.rs:500`, `src/definition.rs:444`), `AgentRunEffectStatus::Pending`, `AGENT_RUN_MAX_PENDING_EFFECTS`

- [ ] **Step 1: Write the documents**

They say, in the design's terms:
- what holds a slot, what waits, and that an unknown outcome gives its slot up;
- approved calls first, and that an approval that runs out while its call waits ends the run;
- the deadline at the send step, the late-approval exemption, and the effect on a limited run that recovers late;
- a turn that waits for room under the cap of eight;
- a limit of zero.

`:785` becomes "a run that passes its wall-clock deadline, or has a limit of zero on calls at once, ends its root". The compatibility bullet carries the design's section 7 (upgrade, mixed builds, rollback) and the two signatures.

- [ ] **Step 2: Find every stale statement**

Run: `grep -rn "concurren\|calls at once\|max_concurrent_effects" docs crates/rakka-agent/src --include='*.md' --include='*.rs'`, then read each hit.
Expected: none still says a run ends at this limit, except at zero. Don't trust the first screen of output: read the whole list.

- [ ] **Step 3: Validate**

Run: `scripts/validate.sh > /private/tmp/claude-501/s/769390293429/scratchpad/validate.log 2>&1; echo $?`, then `cargo test -p rakka-agent --features otel --test compatibility_currency` and the rustdoc check from Global Constraints.
Expected: `0` each time, and the compatibility test runs more than 0 tests.

- [ ] **Step 4: Commit**

```bash
git add docs CHANGELOG.md crates/rakka-agent/src
git commit -m "Document calls at once that wait (issue #257)"
```
