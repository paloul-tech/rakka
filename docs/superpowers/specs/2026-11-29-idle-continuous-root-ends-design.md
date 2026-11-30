# An idle continuous root of a terminated agent ends (issue #236)

**Status:** approved by the owner on 2026-11-29 (option B). **Builds on:** PR #235 (issue #231), branch `terminate-ends-agent-work`. This work is on branch `idle-continuous-root-ends`, stacked on it, and becomes its own PR once #235 merges.

## 1. Intent

PR #235 makes terminating an agent end its work. A continuous goal ends there through its first cancelled epoch: a control root reads its epoch agent only when it accepts a `Cancelled` epoch result. That kept wakes read-free, which is option B of #231. But a root that admits no epoch after the terminate never learns of it, and so never ends. Three roots are affected:

- a goal paused by `SuspendContinuousGoal`;
- a goal whose contract is still `Proposed`;
- an `Active` goal whose triggers stop. Studio unregistering a removed agent's triggers would produce one.

Studio and Host asked for this gap to close before Host wires `continuous_goals`. Studio's answer on #231 is that a removed agent's continuous goals end and nothing should wake it, and Host records the fix as a precondition of its queue item. Success means a continuous goal of a terminated agent ends on its root's next settle pass, whatever its gate says. A host then needs no cancel before it terminates.

## 2. Goals, non-goals, anti-goals

- **Goals.**
  - A continuous root that is not ended, not marked, and has no active epoch reads its epoch spec's assignee on its settle pass. If that agent is terminated, the root requests its own cancellation with reason `agent-terminated`.
  - The three roots above end. So does a root whose last epoch completed just before the terminate.
- **Non-goals.**
  - The accept-path read #235 added stays. A cancelled epoch result still ends the root at once, without waiting for the next settle.
  - Conversations and team boards are outside this issue.
- **Anti-goals.**
  - **A wake that admits an epoch, or that coalesces or pends behind a running one, must read no agent.** Wakes stay read-free whenever an epoch is running.
  - **No durable shape change.** That covers fields, statuses, codes, decision kinds and record shapes.
  - **A root with a running epoch must not read on its settle.** That epoch ends through its own cancelled result. The one exception, found in review, is an occurrence released by hand with `CompleteWakeOccurrence` while its epoch still runs (§7.6).

## 3. Approaches

- **A. Read while the gate admits nothing** (suspended, or a `Proposed` goal), the whole-branch reviewer's extension. It misses an `Active` goal whose triggers stop. Not chosen.
- **B. Read while the root has no active epoch.** It covers all three cases. Its cost is one agent read per settle of an idle root, which includes the settle of a wake that commits while no epoch runs. **The owner chose B.**
- **Read on every control root's settle.** This makes every wake read, since every command ends with a settle pass. That is the cost #231's option B declined. Not considered further.

## 4. Design

### 4.1 Which agent, and when

A new pure function, `idle_continuous_epoch_agent(task: &AgentTask) -> Option<AgentId>`, returns the epoch spec's assignee. It returns `None` when any of these holds:

1. **The root is ended or marked.** The task is terminal, or it already carries a cancellation marker.
   - **Or its gate is closed.** Its wake gate is retired or expired, so no epoch can be admitted again. This was added in review (§7.6), in the shared `continuous_epoch_agent`, so it covers #235's accept-path read too.
2. **There is nothing to read.** The task has no continuous goal mode, or its goal has no epoch spec.
3. **An epoch is running.** The root's wake controller lists an active occurrence (`AgentWakeControllerState::active()` is not empty).
   - Admission pushes the occurrence there. Only a release removes it (`release_within`, `release_ended`).
   - So a wake that admits leaves it non-empty at its own command's settle pass. So does a wake that coalesces or pends behind a running epoch.
   - A root with no controller counts as idle.
4. **The agent is already read this pass.** The root is agent-owned, and the epoch assignee equals its own agent: its assignment's agent, or else its assignee. A human-owned root's assignee is not excluded, since #235's step reads no agent for it (§7.6).
   - That agent is #235's settle step's, which reads it under its own rules, not while a handoff or claim is unsettled.
   - An agent-owned root whose epochs go to a different agent reads that agent here.

### 4.2 The settle step

A new step, `observe_idle_continuous_root`, runs in `settle_side_effects` right after #235's `observe_agent_termination`. Like that step, it comes after `settle_requested_cancellation`, so a goal decision recorded first keeps its reason. The step does three things:

1. **Read.** It reads the named agent with #235's `AgentTaskEntityStore::agent_terminated`. A failed read logs that helper's warning, carrying the error's code and no ids, with this step's own message, and skips the step for that pass.
2. **Commit.** For a terminated agent, it commits with #235's `request_agent_terminated_cancellation(&agent, idle_continuous_epoch_agent, now)`. That uses the derived operation id `[tenant, task, "agent-terminated"]` under `Command` and the reason `agent-terminated`. The naming function is asked again inside the commit, against the record the pass holds, so a change an earlier step of the same pass made commits nothing. A concurrent writer is fenced by the compare-and-set, as for #235's step.
3. **Leave the counter alone.** The step's gate retirement is not counted on `rakka.agent.goal.lifecycle`, as no request the settle pass makes is counted (the #198 rule in `docs/rakka-compatibility.md`).

The step runs on the settle pass only, never in a delivery's local progress.

### 4.3 What changes for a deployment

- **After a terminate, an idle root ends on its next settle pass.** A host's sweep runs that pass. Host's task page walks every active task row with no live rostered run, about every 30 s by default. Any command to the root also ends with one.
- **Stray epochs.** Wakes admit epochs only until the root's first idle settle or its first accepted cancelled result, whichever comes first.
- **A failed read on the accept path.** The root is idle then, unless the result's own release promoted an occurrence coalesced behind its epoch, or another epoch runs under `Parallel`. An idle root's next settle ends it, so the read costs one more epoch only if a wake arrives before that settle. A root that is not idle waits for the next cancelled result, as in #231.
- **The cost:**
  - one read per settle of an idle continuous root of an active agent, with no write;
  - one read on a wake that commits while no epoch runs without admitting one, such as a wake a paused gate holds;
  - none on a wake that admits an epoch, or that coalesces or pends behind a running one;
  - none on a wake refused outright or answered as a duplicate, which ends with no settle pass.
- **Host's interim instruction can go.** #235's compatibility entry tells a host to cancel a goal whose gate admits nothing before it terminates. That line goes.

## 5. Calls I made

- **Agent-owned roots with a distinct epoch agent are in scope** (§4.1, point 4). Otherwise such a root, paused or idle, stays open for the same reason.
- **#235's accept-path step is kept**, so a cancelled result still ends the root at once.
- **The step is uncounted on the metric**, under the documented settle-pass rule.
- **The branch is stacked on #235's**, and its PR comes after #235 merges. It adds its own compatibility entry and amends #235's "Not covered" and "What a host meets" text.
- **The tests go in `crates/rakka-agent/tests/agent_terminate.rs`**, next to #235's, so they share its helpers.

## 6. Proof

| Claim | Test |
|---|---|
| A paused goal of a terminated agent ends on one settle and admits nothing | `a_paused_goal_of_a_terminated_agent_ends_on_its_next_settle` |
| A `Proposed` goal ends, its goal record decided `root-task-cancelled` | `a_proposed_goal_of_a_terminated_agent_ends_on_its_next_settle` |
| An idle `Active` goal ends without a wake, and a later wake is refused | `an_idle_goal_of_a_terminated_agent_ends_without_a_wake` |
| An idle goal of an active agent costs one read and no write | `an_idle_goal_of_an_active_agent_reads_once_and_writes_nothing` |
| A wake that admits reads nothing | `an_ordinary_wake_reads_no_agent` (#235's, unchanged) |
| An agent-owned root reads a distinct epoch agent when idle, and the same agent only once | `an_agent_owned_root_reads_a_distinct_epoch_agent_when_idle` |
| A failed read on the accept path, then a settle with no wake, ends the root | `a_failed_epoch_agent_read_then_an_idle_settle_ends_the_goal` |
| The step's failed read warns with the code and no ids | `a_failed_idle_root_read_skips_the_step_with_a_warning` |
| The naming function, posture by posture | inline `lifecycle_agent_tests` |
| The cancel is not counted | `an_idle_roots_retirement_is_not_counted` |
| A deadline decided in the same pass keeps its reason | `an_idle_root_whose_deadline_passed_keeps_its_reason` |
| A human-owned root whose assignee is its epoch agent ends (§7.6) | `a_control_root_whose_assignee_is_its_epoch_agent_ends` |
| A goal its criteria decided is left to its coordinator (§7.6) | `a_decided_goal_is_left_to_its_coordinator` |
| After a promoting release and a failed read, the next settle reads nothing (§7.6) | `a_failed_read_after_a_promoting_release_waits_for_the_next_cancelled_result` |

## 7. As built

Built natively from `docs/superpowers/plans/2026-11-29-idle-continuous-root-ends.md`, on branch `idle-continuous-root-ends`: Task 1 is the code, Task 2 the docs.

### 7.1 What was built

- `idle_continuous_epoch_agent` sits beside `continuous_epoch_agent` in `crates/rakka-agent/src/task.rs`. It calls `continuous_epoch_agent`, which already returns `None` for an ended or marked root and for one with no epoch spec. It then returns `None` again when the controller lists an active occurrence, or when the assignee is the root's assignment's agent, or else its assignee.
- `AgentTaskEntityStore::observe_idle_continuous_root` runs in `settle_side_effects` directly after `observe_agent_termination`. It reads through #235's `agent_terminated` and commits through #235's `request_agent_terminated_cancellation`, with the naming function as the in-commit check.
- **Source doc comments corrected.** These had said a control root's settle reads no agent, or that a goal whose gate admits nothing stays open:
  - the store's struct doc;
  - `continuous_epoch_agent`, `observe_agent_termination` and `observe_cancelled_epoch`;
  - the wake comment in `apply_once`;
  - the module doc and three test docs of `agent_terminate.rs`.

### 7.2 Corrections to this design

- **A refused wake reads nothing.** §3 and §4.3 first said a wake refused while the root is idle costs one read. Issue #236's text said the same. A command refused outright returns before `apply_once`'s settle pass, and so does one answered as a duplicate, so neither reads anything. What costs one read is a wake whose command commits while no epoch runs without admitting one, such as a wake a paused gate holds.
- **"Coalesces or pends" reads nothing only behind a running epoch.** A wake a paused gate holds pends with no epoch active, so its command's settle reads the epoch agent once. Every doc now says "a wake that admits an epoch, or that coalesces or pends behind a running one".

### 7.3 Rulings

- The inline posture tests mutate the module's `assigned_to_support` fixture (ownership, assignee, goal mode, controller) instead of creating a continuous root through `create_task`. The naming function reads only those fields, and a creation or a transition reaches each posture.
- Falsification F5 stands for "propagate the read error" by returning an `AgentTaskError` on a failed read.
- Native execution writes no implementer report. Task 2 read Task 1's facts from the ledger.

### 7.4 Proof

Every row of §6 holds, with the test named there. After the final review's fixes, the inline module `task::lifecycle_agent_tests` has 15 tests, 7 of them for this issue. `agent_terminate.rs` has 57, 12 of them for this issue.

- **RED.** Before the change, the inline tests did not compile, because `idle_continuous_epoch_agent` was missing. Eight of the nine integration tests failed: the root stayed open, or a read count was 0 or 1. `an_idle_root_whose_deadline_passed_keeps_its_reason` passed, as a guard.
- **GREEN.** The whole `rakka-agent` crate passes: 152 binaries, 2,137 tests. So do the stack-margin guard (`rakka-example-coordination-capability-acceptance`), clippy with `-D warnings`, and fmt.
- **No count changed.** No pre-existing test's agent-read count changed. `a_user_cancelled_epoch_reads_the_agent_once_and_the_goal_goes_on` still reads once, because its pump never settles the idle root.

### 7.5 Falsification

Each break was made on the source at the Task 1 commit, run against both test sets, and then restored, which `cmp` confirmed.

| Break | Tests that failed |
|---|---|
| F1: drop the call | the 8 idle-root tests other than the deadline guard |
| F2: ignore the active-occurrence check | `an_ordinary_wake_reads_no_agent`, `an_active_occurrence_names_no_agent`, and 6 of #235's continuous-goal tests, which then read on a settle with an epoch running |
| F3: drop the same-agent check | `an_agent_owned_root_reads_a_distinct_epoch_agent_when_idle` and `an_agent_owned_root_names_only_a_distinct_epoch_agent` |
| F4: run before `settle_requested_cancellation` | `an_idle_root_whose_deadline_passed_keeps_its_reason`, which got `agent-terminated` instead of `goal-deadline-expired` |
| F5: fail on a read error | `a_failed_idle_root_read_skips_the_step_with_a_warning` |
| F6: count the retirement | `an_idle_roots_retirement_is_not_counted` |

### 7.6 Final review fixes

The whole-branch review (most capable model, range `cb426dab..3464d230`) found no critical issue and three important ones. They were fixed in one pass, each test red before its fix.

- **I1, a human-owned root whose assignee is its epoch agent never ended.** The own-agent exclusion took the assignment's agent, or else the assignee, whatever the ownership. But #235's step reads no agent for a task that is not agent-owned. The exclusion now applies only to an agent-owned root.
  - `a_control_roots_assignee_is_not_an_agent_already_read` returned `None` before the fix.
  - `a_control_root_whose_assignee_is_its_epoch_agent_ends` left the root `WaitingForInput` before the fix.
- **I2, "the root is idle then" after an accepted cancelled result was false in places.** It does not hold when that result's own release promoted an occurrence coalesced behind its epoch, or when another epoch runs under `Parallel`. The sentences in the source, the tests, the compatibility entries, the guide, the CHANGELOG and §4.3 are qualified. `a_failed_read_after_a_promoting_release_waits_for_the_next_cancelled_result` pins this: the controller reads `(Active, 2, 1)`, and the next settle reads no agent. It passed when written, because it pins existing behaviour.
- **I3, a root whose goal its criteria decided was cancelled by its epoch agent's terminate.** A `CriteriaSatisfied` or `CriteriaNotMet` decision retires the gate without marking the root, which leaves it to the coordinator's completion. The epoch agent no longer bears on such a root, so `continuous_epoch_agent` now names no agent while the gate is retired or expired.
  - Ruling: the guard is keyed on the gate, not on the goal record. It covers a decided goal, since the decision retires the gate, and also a goal-less root whose gate is closed. Being in the shared function, it applies to the accept path as well, so the two paths agree.
  - Cost if wrong: such a root stays open until its coordinator completes it, which is what it was waiting for.
  - `a_root_whose_gate_is_closed_names_no_agent` named the agent before the fix, and `a_decided_goal_is_left_to_its_coordinator` marked the root before the fix.
  - No #235 test changed.
- **Minor findings fixed as doc truth:**
  - M1: an occurrence released by hand (`CompleteWakeOccurrence`) under a live epoch empties the active list, so the root reads then. This is documented as the one exception.
  - M2: "reads nothing" now says it is a control root's.
  - M3: the `apply_once` wake comment no longer says a wake costs no durable read.
  - M4: the #198 entry lists this step, spec §8.2 names both reads, #231's §9.7 no longer says the decision is pending, and the §6 table lists every test.
  - M5: an agent-owned root's own run is cancelled when its distinct epoch agent is terminated, and the docs now say so.
  - M6: the in-commit check is described as the check against the record the pass holds, and the compare-and-set as the fence against a second writer.
- **Rulings on the reviewer's declined-to-judge list.**
  - An agent-owned root's own run cancelled by a terminated distinct epoch agent stands: design §5, owner-approved.
  - A human-owned epoch definition never cancelling itself predates this branch.
  - The rest are #231's or the owner's accepted behaviour, except one. A goal-less root with a closed gate is now left alone, by the I3 ruling.
