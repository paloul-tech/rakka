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
  - **A wake that admits, coalesces or pends an epoch must read no agent.** Wakes stay read-free whenever an epoch is running.
  - **No durable shape change.** That covers fields, statuses, codes, decision kinds and record shapes.
  - **A root with a running epoch must not read on its settle.** That epoch ends through its own cancelled result.

## 3. Approaches

- **A. Read while the gate admits nothing** (suspended, or a `Proposed` goal), the whole-branch reviewer's extension. It misses an `Active` goal whose triggers stop. Not chosen.
- **B. Read while the root has no active epoch.** It covers all three cases. Its cost is one agent read per settle of an idle root, plus one on a wake refused while the root is idle. **The owner chose B.**
- **Read on every control root's settle.** This makes every wake read, since every command ends with a settle pass. That is the cost #231's option B declined. Not considered further.

## 4. Design

### 4.1 Which agent, and when

A new pure function, `idle_continuous_epoch_agent(task: &AgentTask) -> Option<AgentId>`, returns the epoch spec's assignee. It returns `None` when any of these holds:

1. **The root is ended or marked.** The task is terminal, or it already carries a cancellation marker.
2. **There is nothing to read.** The task has no continuous goal mode, or its goal has no epoch spec.
3. **An epoch is running.** The root's wake controller lists an active occurrence (`AgentWakeControllerState::active()` is not empty).
   - Admission pushes the occurrence there. Only a release removes it (`release_within`, `release_ended`).
   - So a wake that admits leaves it non-empty at its own command's settle pass. So does a wake that coalesces or pends behind a running epoch.
   - A root with no controller counts as idle.
4. **The agent is already read this pass.** The epoch assignee equals the root's own agent: its assignment's agent, or else its assignee.
   - That agent is #235's settle step's, which reads it under its own rules, not while a handoff or claim is unsettled.
   - An agent-owned root whose epochs go to a different agent reads that agent here.

### 4.2 The settle step

A new step, `observe_idle_continuous_root`, runs in `settle_side_effects` right after #235's `observe_agent_termination`. Like that step, it comes after `settle_requested_cancellation`, so a goal decision recorded first keeps its reason. The step does three things:

1. **Read.** It reads the named agent with #235's `AgentTaskEntityStore::agent_terminated`. A failed read logs that helper's warning, carrying the error's code and no ids, with this step's own message, and skips the step for that pass.
2. **Commit.** For a terminated agent, it commits with #235's `request_agent_terminated_cancellation(&agent, idle_continuous_epoch_agent, now)`. That uses the derived operation id `[tenant, task, "agent-terminated"]` under `Command` and the reason `agent-terminated`. The naming function is asked again inside the commit: an epoch admitted between the read and the commit commits nothing, and that epoch ends through its own cancelled result.
3. **Leave the counter alone.** The step's gate retirement is not counted on `rakka.agent.goal.lifecycle`, as no request the settle pass makes is counted (the #198 rule in `docs/rakka-compatibility.md`).

The step runs on the settle pass only, never in a delivery's local progress.

### 4.3 What changes for a deployment

- **After a terminate, an idle root ends on its next settle pass.** A host's sweep runs that pass. Host's task page walks every active task row with no live rostered run, about every 30 s by default. Any command to the root also ends with one.
- **Stray epochs.** Wakes admit epochs only until the root's first idle settle or its first accepted cancelled result, whichever comes first.
- **A failed read on the accept path** costs one more epoch only if a wake arrives before the root's next settle. Otherwise that settle ends the root.
- **The cost:**
  - one read per settle of an idle continuous root of an active agent, with no write;
  - one read on a wake refused while the root is idle;
  - none on a wake that admits, coalesces or pends.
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
