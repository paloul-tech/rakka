# Attempts Outside the Limit Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A compensation, a workflow cancel, a memory promotion and a claim append are never refused for the run's attempts, and what they spend counts against no budget (issue #257, part 2).

**Architecture:**
- Every build reserves and settles these four kinds exactly as today, so `consumed` and `reserved_attempts` stay what an older replica expects. This build just never checks them.
- One new counter on `AgentRunBudget` says how many of `consumed.effect_attempts` these calls made. What they hold now is worked out from the calls still open, never stored.
- The agent's own figure (raw totals less both) is what the `EffectAttempts` check uses and what `consumption()` returns, so the settlement, the struggle signals and the goal view all follow.

**Tech Stack:** Rust 1.88 workspace; `rakka-agent` only, plus docs.

**Spec:** `docs/superpowers/specs/2026-12-11-attempts-outside-the-limit-design.md`

## Global Constraints

- **Uncounted kinds:** exactly `CompensationCall`, `WorkflowCancelCall`, `MemoryPromotionCall`, `ClaimAppendCall`. Goal evaluations stay counted.
- **Over-counting is safe; under-counting is not.** No build, at any point, may give the agent room it has already used.
- **One new durable field and nothing else:** `AgentRunBudget::uncounted_attempts`, `#[serde(default, skip_serializing_if = …)]`, left out when `0`. No schema version change, no new status, error code, decision kind, exchange kind or metric. A record that never settles an uncounted call with an attempt made encodes byte for byte as before.
- **The held figure is never stored**, only worked out from `Pending`/`Ready` calls of the uncounted kinds.
- The error codes `run-memory-promotion-unaffordable`, `run-claim-append-unaffordable` and the `AgentWorkflowCancelDisposition::Unaffordable` variant stay in the code. This build never produces them. `run-redispatch-unaffordable` is still returned for a counted kind.
- **Public signatures that change:** `reserve_model_turn`, `reserve_tool_turn` and `reserve_attempts` gain `held_uncounted: u64`; `consumption()` returns `AgentBudgetConsumption` by value. Nothing else public changes signature.
- **Each run's record is changed only inside a `host.initiate` closure**, deciding from the closure's own state.
- `examples/coordination-capability-acceptance/tests/stack_margin.rs` must stay green.
- Every public item has a doc comment, and `clippy -D warnings` passes. Don't add `-D warnings` to the doc build. Do check your own doc comments with `RUSTDOCFLAGS="-D warnings" cargo doc -p rakka-agent --all-features --no-deps`.
- Run clippy under rustup stable: `T=$(rustup run stable rustc --print sysroot); env PATH="$T/bin:$PATH" cargo clippy -p rakka-agent --all-targets --all-features -- -D warnings`.
- `cargo clean` between tasks, never while another cargo run may be live. Write long runs to a file and read `$?` directly, never through `tail`.
- Public repository: no host, customer or personal names in code, tests, docs or commits.
- Don't push, open a PR, post or publish anything. Commits end with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.

## Review Focus

1. **A run with no attempts limit** keeps the counter and reports its spend without the uncounted attempts, and nothing is refused differently. Test in Task 2.
2. **A late memory-promotion result on an ended run** changes neither `consumption()` nor what the task's escrow recorded. Test in Task 2.
3. **Uncounted calls held and used above the raw totals** (a dropped counter, a leak, saturation) never underflow into room. Unit tests in Task 2.
4. **A workflow cancel marked `Unaffordable` on a terminal run, or with its child settled,** stays as it is. Test in Task 3.
5. **A tool call sent again after `ConfirmedNotExecuted`** on a run out of attempts is still refused `run-redispatch-unaffordable`, while a memory promotion in the same position is sent. Test in Task 1.

## File Structure

| File | Responsibility |
|---|---|
| `src/effect.rs` | `AgentRunEffectKind::counts_against_attempts` |
| `src/budget.rs` | `hold_attempts` (Task 1); the counter, its settle, the held parameter, the agent's own figure (Task 2) |
| `src/loop_runtime.rs` | `attempts_held_uncounted`; the fence's settle routed by kind (Task 2) |
| `src/run.rs` | the eight reservation sites and three settle sites; the settlement; the cancel repair (Task 3); the growth-reserve tests (Task 2) |
| `src/query.rs` | the two `consumption()` callers (Task 2) |
| `src/workflow_tool.rs` | `record_cancel_disposition` lets a decision replace `Unaffordable` (Task 3) |
| `tests/attempts_outside_the_limit.rs` (new) | Tasks 1-3 |
| `tests/wind_down_fence.rs`, `tests/private_memory_promotion.rs` | three refusal tests that now succeed (Task 1) |
| `docs/…`, `CHANGELOG.md` | Task 4 |

Paths are under `crates/rakka-agent/` unless they start with `docs/`, `examples/` or `CHANGELOG.md`.

**Test templates to borrow from, not import:** an attempts ceiling, `task_definition().with_budgets(AgentBudgetCeilings { max_effect_attempts: Some(n), ..AgentBudgetCeilings::unbounded() })` (`tests/escrow_ledger.rs`, which also reads the task's escrow: `task.task().escrow.consumed()`, `.available(…)`); promotions on live and ended runs, `park_promotion`, `resolve_promotion`, `ended_world_configured` (`tests/private_memory_promotion.rs`); claim appends (`tests/communal_claim_append.rs`); a compensation and `assert_only_what_is_out_is_reserved` (`tests/wind_down_fence.rs`); a cancellable workflow child, `cancellable_workflow_fixture` (`tests/workflow_tool.rs`); a record rewrite, `rewrite_run` (`tests/run_end_waits.rs`); effect specs, `AgentEffectPolicies::with_memory_promotion_spec` and its siblings (`src/effect.rs:788-900`).

**Every integration test** asserts `assert_only_what_is_out_is_reserved` after each step it takes, and what reached the sink, not only a status.

---

### Task 1: Uncounted calls are never refused for attempts

**Files:**
- Modify: `src/effect.rs` (beside `exempt_from_wind_down_fence`, `:1141`), `src/budget.rs` (beside `reserve_attempts`, `:1404`), `src/run.rs:6577`, `:7377`, `:7607`, `:7690`, `:10715`
- Modify: `tests/wind_down_fence.rs:893-925`, `tests/private_memory_promotion.rs:1999-2027`, `:2403-2432`
- Create: `tests/attempts_outside_the_limit.rs`

**Interfaces:**
- Produces: `pub(crate) const fn AgentRunEffectKind::counts_against_attempts(self) -> bool`, an exhaustive `match` (no `_` arm): `false` for the four uncounted kinds, `true` for the other five.
- Produces: `pub fn AgentRunBudget::hold_attempts(&mut self, max_attempts: u32)`: adds `max_attempts` to `reserved_attempts` with no check, saturating.

- [ ] **Step 1: Write the failing tests** in `tests/attempts_outside_the_limit.rs`. Each uses a run whose `max_effect_attempts` ceiling equals the attempts its own calls (model calls, and a tool call or workflow start where the test needs one) have already spent, so it has none left:
  - `a_memory_promotion_is_sent_when_the_attempts_are_spent`: the promote command is accepted; the promotion is `Ready` and reaches the sink; `reserved_attempts()` rose by its `max_attempts`.
  - `a_claim_append_is_sent_when_the_attempts_are_spent`: the same for a claim append.
  (Task 2's case 2 test reuses this "spent" run.)
  - `a_compensation_is_scheduled_when_the_attempts_are_spent`: a turn call is reported unknown, `Compensate` is decided on its park; the decision is accepted and the compensation reaches the sink.
  - `a_workflow_cancel_is_sent_when_the_attempts_are_spent`: a parent with a started, cancellable workflow child is cancelled; the next settle pass commits a `WorkflowCancelCall` and its cell reads `Committed { effect }`, never `Unaffordable`; the cancel reaches the sink.
  - `a_promotion_is_sent_again_after_not_executed_when_the_attempts_are_spent`: an unknown promotion answered `ConfirmedNotExecuted` begins its next generation (`Pending`, generation + 1) and is sent.
  - `a_tool_call_sent_again_on_the_same_run_is_still_refused`: an unknown tool call answered `ConfirmedNotExecuted` is refused `run-redispatch-unaffordable`, and the revision is unchanged.

- [ ] **Step 2: Run them to see the first five fail**

Run: `cargo test -p rakka-agent --test attempts_outside_the_limit`
Expected: the first five fail with the refusal codes in the design's section 1 (or, for the cancel, a cell reading `Unaffordable`); the sixth passes.

- [ ] **Step 3: Implement `counts_against_attempts` and `hold_attempts`**, and use them:
  - `:7377`, `:7607`, `:7690`, `:10715`: `hold_attempts(spec.max_attempts)` in place of the checked reservation. The workflow cancel's `Unaffordable` branch goes; the cancel is committed whenever every other condition holds.
  - `:6577`: a kind that `counts_against_attempts` keeps the checked `reserve_attempts`; the other four take `hold_attempts`. The deadline check before it is unchanged.
  - The doc comments at those sites, and of `reserve_attempts` and `MemoryPromotionUnaffordable`/`ClaimAppendUnaffordable`/`Unaffordable`, say what this build does (never returned or recorded by it; kept for older records and the compatibility surface).

- [ ] **Step 4: Change the three existing tests that pinned the refusals**
  - `wind_down_fence.rs` `a_compensation_the_run_cannot_afford_changes_nothing` becomes `a_compensation_is_scheduled_past_the_ceiling`: the decision is accepted, the unsent call is `Cancelled`, the compensation is scheduled with `max_attempts == 2`, `assert_only_what_is_out_is_reserved` holds, and the run ends once it lands.
  - `private_memory_promotion.rs` `an_unaffordable_re_send_on_an_ended_run_keeps_its_checkpoint` and `an_unaffordable_re_send_through_the_checkpoint_keeps_it_open` become re-sends that are accepted: the promotion is `Pending` at `parked.generation + 1`, its checkpoint is closed as the decision closes it today, and the ended run's status and reason are unmoved.

- [ ] **Step 5: Run and see them pass**

Run: `cargo test -p rakka-agent --test attempts_outside_the_limit --test wind_down_fence --test private_memory_promotion --test effect_dispatch --test resend_past_deadline --test workflow_tool`
Expected: all pass.

- [ ] **Step 6: Run the crate**

Run: `cargo test -p rakka-agent --all-features > /private/tmp/claude-501/s/769390293429/scratchpad/p2t1.log 2>&1; echo $?`
Expected: `0`. Then clippy, fmt and the rustdoc check from Global Constraints.

- [ ] **Step 7: Commit**

```bash
git add crates/rakka-agent
git commit -m "Never refuse a run's uncounted calls for its attempts (issue #257)"
```

### Task 2: What uncounted calls hold and use is not the agent's

**Files:**
- Modify: `src/budget.rs` (`AgentRunBudget` `:1165`, `consumption` `:1215`, `reserve_*` `:1320-1410`, `settle_effect` `:1420`, `unused` `:1468`, `check_amount` `:1500`, unit tests from `:1850`), `src/loop_runtime.rs` (`fence_unsent_effects` `:1343`), `src/run.rs` (`:3197`, `:3617`, `:4715`, `:5824`, `:6084`, `:6577`, `:7788`, growth tests `:13775`, `:13951`), `src/query.rs:2430`, `:2906`
- Test: `tests/attempts_outside_the_limit.rs`

**Interfaces:**
- Consumes: Task 1's `counts_against_attempts` and `hold_attempts`.
- Produces, on `AgentRunBudget`:
  - field `uncounted_attempts: u64`, `#[serde(default, skip_serializing_if = …)]`;
  - `pub const fn uncounted_attempts(&self) -> u64`;
  - `pub fn settle_uncounted_effect(&mut self, reserved_attempts: u32, attempts_made: u32)`: `settle_effect`, plus `min(made, reserved)` added to `uncounted_attempts`;
  - `pub fn reserve_model_turn(&mut self, max_attempts: u32, held_uncounted: u64, now: AgentTimestampMillis) -> Result<(), AgentBudgetExhaustion>`;
  - `pub fn reserve_tool_turn(&mut self, count: u64, total_attempts: u64, held_uncounted: u64, now: AgentTimestampMillis) -> Result<(), AgentBudgetExhaustion>`;
  - `pub fn reserve_attempts(&mut self, max_attempts: u32, held_uncounted: u64) -> Result<(), AgentBudgetExhaustion>`;
  - `pub fn consumption(&self) -> AgentBudgetConsumption`: `consumed` with `effect_attempts` less `uncounted_attempts`, saturating;
  - `#[cfg(test)] pub(crate) fn with_uncounted_attempts(self, attempts: u64) -> Self`, for the unit and growth tests.
- Produces: `pub fn AgentLoopState::attempts_held_uncounted(&self) -> u64`: the sum of `max_attempts` over `Pending`/`Ready` calls whose kind does not count.
- The `EffectAttempts` check uses the agent's own attempts, `consumed.effect_attempts.saturating_sub(uncounted_attempts) + reserved_attempts.saturating_sub(held_uncounted)` (saturating add), and returns that figure as the exhaustion's `consumed`. Each subtrahend comes off only the total it accounts for, so a held figure too large can never eat attempts already made, nor the counter attempts still reserved. (The design writes one subtraction; this split is the plan's, and only ever counts more.) Every other dimension is checked as today.

- [ ] **Step 1: Write the failing unit tests** in `budget.rs`:
  - `uncounted_attempts_are_left_out_of_the_check_and_the_consumption`: limit 4; a counted reservation of 1 settled with 1 made; an uncounted `hold_attempts(3)` settled by `settle_uncounted_effect(3, 3)`. Then `consumption().effect_attempts == 1`, `uncounted_attempts() == 3`, and `reserve_attempts(3, 0)` succeeds (1 + 3 = 4); a further `reserve_attempts(1, 0)` is refused with `consumed == 4`, `limit == 4`.
  - `attempts_held_by_uncounted_calls_are_left_out_of_the_check`: limit 2; `hold_attempts(5)`; `reserve_attempts(2, 5)` succeeds, `reserve_attempts(1, 5)` is then refused with `consumed == 2`.
  - `each_subtraction_comes_off_its_own_total`: limit 3. (a) Two counted attempts made and settled, nothing reserved: `reserve_attempts(2, 50)` is refused with `consumed == 2` (the held figure removes nothing made). (b) A fresh budget with a counted `reserve_attempts(2, 0)` held, then `with_uncounted_attempts(50)`: `reserve_attempts(2, 0)` is refused with `consumed == 2` (the counter removes nothing reserved). (c) Both subtrahends `u64::MAX` on (b): no panic, and `reserve_attempts(2, u64::MAX)` succeeds, since the agent's own figure is `0`. The held figure is trusted to be what open uncounted calls reserved; `assert_only_what_is_out_is_reserved` in the integration tests is what holds that.
  - `a_record_without_the_counter_counts_those_attempts_again`: serialize a budget with `uncounted_attempts() == 3`, remove the field from the JSON, deserialize: `uncounted_attempts() == 0` and `consumption().effect_attempts` is 3 higher.
  - `a_budget_with_no_uncounted_attempts_serializes_as_before`: `serde_json::to_value(AgentRunBudget::allocate(…))` has no `uncounted_attempts` key.

- [ ] **Step 2: Write the failing integration tests** in `tests/attempts_outside_the_limit.rs`:
  - `the_next_turn_is_still_refused_for_the_agents_own_attempts` (case 2): Task 1's spent run with a promotion out; the next model turn parks on `EffectAttempts` with `consumed == 2`.
  - `a_turn_fits_beside_uncounted_calls_still_out` (case 3): ceiling 3, one model attempt spent, a memory promotion with `max_attempts: 3` (`with_memory_promotion_spec`) left `Ready`; the next model turn commits.
  - `a_settled_promotion_adds_to_the_counter_only` (case 4): a promotion that made 3 attempts settles: `reserved_attempts` falls by its `max_attempts`, the stored `consumed.effect_attempts` and `uncounted_attempts()` each rise by 3, `consumption().effect_attempts` is unchanged.
  - `the_settlement_carries_the_agents_own_attempts` (case 5): a run with a promotion that made attempts completes; the task's escrow `consumed().effect_attempts` equals the run's model attempts.
  - `a_late_promotion_result_on_an_ended_run_changes_nothing_reported` (case 6): on an ended run, `consumption()` and the task's escrow `consumed()` are the same before and after a promotion result with attempts made; `uncounted_attempts()` rose.
  - `a_leaked_reservation_stays_counted` (case 10): `rewrite_run` raises the stored `reserved_attempts` by 2 with no call holding them; the next turn that would fit without the 2 parks on `EffectAttempts`.
  - `a_run_with_no_attempts_limit_still_leaves_uncounted_attempts_out` (case 11): as case 5 with no ceiling; nothing is refused, and the escrow's `consumed().effect_attempts` equals the model attempts.

- [ ] **Step 3: Run them to see them fail**

Run: `cargo test -p rakka-agent --lib budget && cargo test -p rakka-agent --test attempts_outside_the_limit`
Expected: the new tests fail to compile or fail on the figures above.

- [ ] **Step 4: Implement the counter, the settle, the held parameter and `consumption()`**
  - The three settle sites (`run.rs:5824`, `:6084`, `loop_runtime.rs:1343`) read the call's kind with its `max_attempts` and `attempts`, and call `settle_uncounted_effect` for an uncounted kind.
  - The counted reservation sites (`run.rs:3617`, `:4715`, `:7788`, and the counted arm of `:6577`) pass `run.loop_state.attempts_held_uncounted()`.
  - The `consumption()` callers (`run.rs:3197`, `query.rs:2430`, `:2906`, and tests) take the value. `unused()` uses `consumption()`.
  - Doc comments: `consumption()` says it is the run's own spend, what its settlement carries; `uncounted_attempts()` says what it counts and that an older build drops it.

- [ ] **Step 5: Hold the record bound.** In `maximal_working_set` (or both growth tests), set the budget's counter to `u64::MAX` with `with_uncounted_attempts`, and keep both `the_growth_reserve_covers_*` tests passing without changing `AGENT_RUN_STATE_GROWTH_RESERVE_BYTES`. Update the measured figure in that constant's doc comment if the measurement moves.

- [ ] **Step 6: Run and see everything pass**

Run: `cargo test -p rakka-agent --lib && cargo test -p rakka-agent --test attempts_outside_the_limit --test escrow_ledger --test effect_dispatch --test wind_down_fence --test private_memory_promotion`
Expected: all pass.

- [ ] **Step 7: Run the crate, the stack margin and the checks**

Run: `cargo test -p rakka-agent --all-features > /private/tmp/claude-501/s/769390293429/scratchpad/p2t2.log 2>&1; echo $?`, then `cargo test -p rakka-example-coordination-capability-acceptance --test stack_margin`.
Expected: `0`, and the stack margin passes. Then clippy, fmt and the rustdoc check.

- [ ] **Step 8: Commit**

```bash
git add crates/rakka-agent
git commit -m "Leave uncounted calls out of a run's own attempts (issue #257)"
```

### Task 3: A workflow cancel an older build gave up on is sent

**Files:**
- Modify: `src/workflow_tool.rs:835` (`record_cancel_disposition`), `src/run.rs:2971` (`chased_workflow_invocations`), `:10668` (the guard in `commit_workflow_cancels`)
- Test: `tests/attempts_outside_the_limit.rs`

**Interfaces:**
- Produces: `record_cancel_disposition` sets the disposition when there is none, or when the held one is `Unaffordable` and the new one is not; it changes nothing otherwise.
- Produces: a cell whose `cancel` is `Some(Unaffordable)` is undecided to `chased_workflow_invocations` and to the guard. Every other condition is unchanged.

- [ ] **Step 1: Write the failing tests** (case 8). A parent with a started, cancellable, unsettled workflow child, live: `rewrite_run` sets that cell's `cancel` to the serialized `Unaffordable` (`"unaffordable"`), as an older build left it. (This build may settle a `Cancel` command in the same call that applies it, so the mark goes in first.)
  - `a_cancel_marked_unaffordable_is_sent_by_the_next_pass`: the run is cancelled and settled; one `WorkflowCancelCall` is committed, the cell reads `Committed { effect }` naming it, and it reaches the sink once.
  - `a_cancel_marked_unaffordable_stays_on_an_ended_run`: the run is also rewritten terminal; a settle writes nothing, and the cell stays `Unaffordable`.
  - `a_cancel_marked_unaffordable_stays_when_its_child_has_settled`: the child's result is recorded first; the cell stays `Unaffordable`, and no cancel effect exists.

- [ ] **Step 2: Run them to see the first fail**

Run: `cargo test -p rakka-agent --test attempts_outside_the_limit -- unaffordable`
Expected: the first fails (the cell stays `Unaffordable`); the other two pass.

- [ ] **Step 3: Implement the repair** at the three places above, with a doc comment at each naming issue #257 and saying an older build may record `Unaffordable` again and the next pass repairs it again.

- [ ] **Step 4: Run and see them pass, then the crate**

Run: `cargo test -p rakka-agent --test attempts_outside_the_limit --test workflow_tool --test failed_straggler_cancel`, then the crate as in Task 2, Step 7.
Expected: all pass, `0`.

- [ ] **Step 5: Commit**

```bash
git add crates/rakka-agent
git commit -m "Send a workflow cancel an older build gave up on (issue #257)"
```

### Task 4: Documents

**Files:**
- Modify: `docs/rakka-agents.md` (the Budgets section; the refusal list at `:284`), `docs/rakka-compatibility.md` (a new #257 part 2 entry beside part 1's), `docs/plans/rakka-agent/spec.md` 9.7, `CHANGELOG.md`

- [ ] **Step 1: Write the documents.** They say, in the plain style of the part 1 entries:
  - which calls count against `max_effect_attempts` and which never do, and that each uncounted call is bounded by its own `max_attempts`;
  - that `consumption()` and every figure that reports a run's spend leave them out, while the serialized `consumed.effect-attempts` stays the raw total with `uncounted_attempts` beside it when non-zero;
  - mixed builds, rollback and the dropped counter, from the design's section 7, and the parked-run call;
  - that a run with no limit reports the same way, so a deployment whose runs are unlimited sees its attempt figures change;
  - the repaired workflow cancels;
  - the two codes and the disposition this build no longer produces;
  - the source-breaking signatures.

- [ ] **Step 2: Run the whole validation and the doc checks**

Run: `scripts/validate.sh > /private/tmp/claude-501/s/769390293429/scratchpad/p2validate.log 2>&1; echo $?`, then `cargo test -p rakka-agent --features otel --test compatibility_currency --test product_doc_currency` and the rustdoc check.
Expected: `0` each.

- [ ] **Step 3: Commit**

```bash
git add docs CHANGELOG.md
git commit -m "Document attempts outside the limit (issue #257)"
```
