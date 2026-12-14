# A run stopped at its agent's cap, shown where a person reads (issue #264): short design

## Intent

Since #257 part 4 (#263), a run can stop at its agent's per-run budget cap while its task's own ledger still has more. The task records it in `AgentTask::agent_cap_stop` (the generation whose run the cap stopped), but the bounded read surfaces don't show it. A person sees `run-failed` / `budget-exhausted`, the same as for a run that ran out of the goal's own budget.

The two cases need different fixes:
- a goal out of its own budget needs a top-up;
- a run stopped at its agent's cap needs the agent widened (republish its definition, and admit it again if it works unattended).

This change lets the reader tell which case they are in.

## Goals

- `AgentTaskSnapshot` carries `agent_cap_stop: Option<AgentAssignmentGeneration>`, copied from the task record as it is.
- The goal view's `AgentGoalTaskNode` carries the same field. The goal view is the other surface a UI reads, and its task nodes are built from the task record separately (`crates/rakka-agent/src/query.rs:2780`), not from the snapshot.
- `AgentTaskOperationalSnapshot` carries it through its `task` with no change of its own.
- Two over-broad sentences in the part 4 entry of `docs/rakka-compatibility.md` name the handoff and team-board case (below).

## Non-goals

- **No hint at a goal's park** (owner's ruling, 2026-12-13). When a goal parks on its own empty ledger while the run had also spent its agent's allowance, nothing new is shown. The Goals section of `docs/rakka-agents.md` already explains it. The next run gets a fresh allowance up to its agent's figure, so a top-up does help when one run's allowance is enough.
- **No stored change.**
  - No new durable field and no version stamp.
  - The task's terminal reason and its history entries are unchanged.
- **No exhausted dimension on the task.**
  - The run's own record and the goal view's run node already carry it, in the run's terminal reason `BudgetExhausted { dimension, limit, consumed }` and its budget.
  - The task's `RunFailed` names the run. The mark's generation ties the task to that run.
- **The A2A projection and the query index are unchanged.**

## Anti-goals

- A snapshot or task node for a task with no cap stop must encode exactly as before.
- A snapshot or task node serialized before this change must still decode.

## Approaches

1. **Copy the mark onto the two read surfaces (chosen).**
   - It is a projection only: the mark is already on the record.
   - The owner chose this when they declined the park hint, which was the only part that would have needed new stored data.
2. **Keep the cause on the task's terminal reason.** `RunFailed` would gain the exhausted dimension and whether the cap stopped it. Dropped:
   - it is durable, and an older build rewriting the task would drop it;
   - every budget-exhausted end would carry it, not only capped tasks, so it needs a task-state version stamp.
3. **Add a history entry for a cap stop.** Dropped: it is durable too, and an older reader can't decode an unknown history kind.

## How

- **`AgentTaskSnapshot::agent_cap_stop`** (`crates/rakka-agent/src/task.rs`, the struct at `:4976`).
  - Attribute: `#[serde(default, skip_serializing_if = "Option::is_none")]`.
  - Filled from `task.agent_cap_stop` in `AgentTaskState::snapshot` (`:4804`).
  - Its doc comment says what it means and what to do: the run of that generation was stopped at its assigned agent's per-run cap while the task's ledger had more, so widening the agent is what gives runs more, not topping up the goal.
- **`AgentGoalTaskNode::agent_cap_stop`** (`crates/rakka-agent/src/query.rs:1536`).
  - Same attribute and meaning.
  - Filled from the task record where the node is built.
- **Compatibility.**
  - `AgentTaskSnapshot` is not `#[non_exhaustive]`, so a struct literal of it must add the field (source-breaking).
  - `AgentGoalTaskNode` is `#[non_exhaustive]`, so the field is additive there.
  - On the wire the field is additive and absent when unset.
- **Mixed builds.** A cap stop is only ever recorded on a task whose escrow ledger is version 3. A build older than #263 refuses that task, so it can never serve a read that hides a cap stop. No new rollback concern.
  - **As built:** that holds for builds older than #263 only. A build with #263 and without this change loads the capped task and serves its snapshot and node without the field, which reads as no cap stop. Such builds exist only between the two changes on `main`, and the compatibility entry says so.
- **Docs.**
  - `docs/rakka-agents.md`: the cap-stop bullet in item 6 (around line 596) and the Goals bullet "No top-up widens the agent" (around line 1058) say where a reader sees the stop.
  - `docs/rakka-compatibility.md`: a new entry for #264, plus the caveat fix.
  - `CHANGELOG.md`: an Added entry under Unreleased.
- **The caveat fix** (`docs/rakka-compatibility.md`, part 4 entry).
  - Line 1895 says a task created under a definition narrowed to its agent records no cap.
  - Line 1899 says the binding touches only tasks wider than their agents.
  - Both must say that the cap is worked out from whichever agent the run is assigned to. A handoff target or a team-board claimant narrower than the agent the definition was narrowed to still records a cap, and its task's ledger is stamped version 3.

## Tests (the minimum; placement left to the builder)

- After a cap stop, the task's snapshot and its goal-view node both carry `Some(generation)`. The cap-stop setups in `crates/rakka-agent/tests/agent_budgets_bind_runs.rs` already reach this state.
- Both carry `None` after a goal parks on its own empty ledger, and on a task whose run never met its cap.
- A snapshot and a node with no mark serialize without the key, and JSON without the key decodes to `None`.
- Remove each of the two copies by hand and watch its test fail.

## Left to the builder

- Where the tests live.
- The doc wording.
- Whether one test drives both surfaces.

## Size

A small change: one field on each of two projections, their tests, and docs. No builder check, by the short-design rule.
