# A run's cancel settles its whole outbox (issue #228)

**Status:** the owner chose option A ("settle everything at cancel") and approach 2 ("one rule for every run") on 2026-12-01. This short design awaits approval. **Branch:** `cancel-settles-run-outbox`, off `main` at `9a5bba67`.

## 1. Intent

A cancelled run must send nothing more.

#227 (issue #71 item 4) made a graph run's `Cancel` settle the outbox entries of the nodes it cancels. Two kinds of entry are still left due after a cancel:

- **every entry of a run with no graph** (a step run's `AgentRunCore::schedule_effect` entries);
- **an entry of a graph run that no node lists:** an effect the owner scheduled directly, or a schedule whose graph write failed after its outbox write.

`DurableInbox::dispatch_due_outbox` sends any due entry, whatever the run's state. So these effects still reach their targets after the cancel.

`AgentRunCore::schedule_effect` also checks no run status, so a run accepts new effects even once it is `Cancelled`.

## 2. Goals, non-goals, anti-goals

- **Goals.**
  - After `Cancel` on any run, no entry in that run's outbox is due.
  - A `Cancelled` run refuses `schedule_effect`.
  - The cancel's result lists every entry it settled.
- **Non-goals.**
  - Settling "only the current step's" entries. An effect carries no step id (only a free-form `causation_id`), so the run's whole outbox is settled. Every entry in a run's inbox belongs to that run.
  - Keeping effects queued while the run is `Cancelling`, such as clean-up sends or compensation work. The owner chose to settle them too: an owner that needs one sent dispatches it before calling `Cancel`.
  - The outbox of a `Completed` or `Failed` run. A failed run may still schedule compensation.
  - Runs an earlier build already cancelled, as #227 left graph runs.
  - The A2A handler's direct `AgentStepRunner::cancel`. Its runs schedule no outbox effects.
- **Anti-goals.**
  - **No settle without a cancel.** A `Cancel` the runner refuses (the run is not `Cancelling`) settles nothing.
  - **No finished entry rewritten as unsent.** The shared settle rule leaves finished entries alone.
  - **No new error variant.** `AgentRunRuntimeError` is not `#[non_exhaustive]`, so the refusal reuses an existing one.
  - **No durable shape change.**

## 3. Approaches

- **Where to settle — the owner chose option A.**
  - **A. Settle everything at `Cancel`.** Chosen.
  - **B. Settle at `request_cancellation`.** Not chosen: graph runs settle at a different moment, and a repeated request would cancel what was queued after the first one.
  - **C. Settle at `Cancel`, only what was queued before the request.** Not chosen: it needs a new durable record of what was queued at the request.
- **Which runs — the owner chose approach 2.**
  - **1. Step runs only.** Not chosen.
  - **2. One rule for every run.** Chosen. The graph-run cancel also settles the entries no node lists.

## 4. Design

- **Listing a run's outbox.** `rakka-workflow` gains one additive read accessor on `WorkflowState` that lists its outbox entries. The agent-workflow side derives the effect ids of the cancellable ones from it. An outbox message id is the effect id.
- **`AgentRunCore::cancel`.**
  - Every branch that persists a cancel settles, before that write, every cancellable entry in the run's outbox, under `settle_cancelled_outbox_entries`' rule:
    - a pending or retrying entry is cancelled;
    - an entry mid-dispatch is cancelled with its attempt counted;
    - finished entries are left alone.
  - **The graph branch** first settles its cancelled nodes' entries, under `graph-node-cancelled`, as today. Then it settles whatever is still cancellable, under the new public constant `RUN_CANCELLED_REASON` = `run-cancelled`. Then it persists through `cancel_with_graph_state`.
  - **The no-graph branch** settles under `run-cancelled`, then calls `runner.cancel`. It settles only when the run is `Cancelling`. A run the runner would refuse is refused with nothing settled, so refusal order and codes are unchanged.
  - **Settle, then persist,** as the graph path does. A crash in between leaves the run `Cancelling` with nothing due, and a repeated `Cancel` settles nothing more and persists.
  - **The result.** `AgentRunCancellation::settled_entries` lists every entry this call wrote: node entries first, in node order, then the rest in outbox order. Its doc changes to match. `cancelled_node_ids` is unchanged.
  - **Single writer.** Like #227, an entry mid-dispatch is cancelled whatever holds it. That is safe under the core's single-writer contract: the owner is the run's only dispatcher. The doc says so.
- **`AgentRunCore::schedule_effect`** refuses on a `Cancelled` run, before writing, with `AgentRunRuntimeError::RunEngine` wrapping `AgentRunEngineError::InvalidRunState` (code `invalid-run-state`). The actor's `ScheduleEffect` goes through the core, so it is covered too. A `Cancelling` run still accepts. The graph bridge already refuses a terminal graph (`terminal-graph`) and is unchanged.

## 5. Proof

- A step run with a pending entry, a retrying entry, an entry mid-dispatch and a dispatched entry. `Cancel` settles the first three, leaves the fourth alone, ends the run `Cancelled`, and lists the three. `dispatch_due_outbox` then sends nothing.
- A graph run with an unlisted pending entry. `Cancel` settles the nodes' entries and the unlisted one, and lists the unlisted one after the node entries.
- A `Cancel` on a run that is not `Cancelling` is refused as before, and every entry stays as it was.
- **Crash between settle and persist** (the store fault kit): the run stays `Cancelling` with nothing due, and a repeat ends it, listing nothing more.
- `schedule_effect` on a `Cancelled` run is refused `invalid-run-state` and writes no entry. On a `Cancelling` run it is accepted.
- **Falsify:** remove each settle and each guard, and its test fails.

## 6. Docs

- **`docs/rakka-compatibility.md`:** a new issue #228 entry. It is behaviour-breaking for a step run's `Cancel`, a graph run's unlisted entries, and scheduling on a cancelled run. The entry covers what a host meets (nothing, since rakka.host schedules no effect outside graph nodes) and mixed builds (nothing durable changes shape).
- **`CHANGELOG.md`:** an entry under "Changed", and the new constant under "Added".
- **The agent-workflow product doc,** wherever it says what `Cancel` settles (#227 wrote that text).

## 7. Left to the builder

- The accessor's name and return type.
- Whether the no-graph and graph branches share one settle helper (one rule, not two).
- Test layout and the fault-injection mechanics (the store fault kit the workflow tests already use).

## 8. As built

- **The A2A non-goal in §2 was false, and the owner chose an opt-out (2026-12-01).** "The A2A handler's runs schedule no outbox effects" is wrong. Both A2A paths queue push notifications into the task's run outbox (`rakka-a2a/src/push.rs`, `schedule_effect_batch`). The clustered host (`A2ARunEntity`) cancels through the run core's `Cancel`. As first built, its `CancelTask` settled every push not yet delivered, and the push scheduler, already past those events, never offered them again. The whole-branch review found this, and the owner chose option 1 of three:
  - **1, chosen:** an opt-out mark on the effect. `ATTR_AGENT_EFFECT_OUTLIVES_RUN_CANCEL` set to exactly `true` on the effect's target keeps its entry due through the run's cancel. `push_effect` sets it. Only the run's own settle (`settle_run_outbox`) reads it. A cancelled graph node's own entries are settled whatever they carry. An entry whose payload does not decode as an `AgentEffect` is settled.
  - **2, not chosen:** skip every `Notification` effect.
  - **3, not chosen:** keep settling them, and document it as breaking for `rakka-a2a`.
- **What the opt-out costs.** A push queued by a build before this change carries no mark. If it is still undelivered when this build cancels its task, it is settled, once, during the upgrade. On an A2A run, the cancel now writes nothing to the outbox, so the race the review named with the push dispatcher's writes is gone there.
- **§6 named the product doc #227 wrote, and the plan dropped it.** It is `docs/plans/compiled_execution_with_graph_schdlr/compiled-graph-operational-runbooks.md`, now updated.
- **Doc corrections from the review:**
  - rakka.host's `cancel_graph` settles nothing; its `NODE_RUN_TERMINAL` dispatcher guard fences the entries it leaves.
  - "A refused `Cancel` settles nothing" holds only for a run that is not `Cancelling`. The runner can still refuse at its write after the settle.
  - The rest-settle covers every entry that is not a cancelled node's own, not only the entries no node lists.
- **Falsification counts:**
  - With the no-graph settle removed, the two step-run tests fail (whole outbox, crash).
  - With the `Cancelling` guard removed, only `a_refused_cancel_settles_nothing` fails.
  - With the graph branch's rest-settle removed, only `a_graph_runs_cancel_settles_an_entry_no_node_lists` fails.
  - With the `schedule_effect` refusal removed, only `a_cancelled_run_refuses_a_new_effect` fails.
  - With the opt-out filter removed, `an_effect_marked_to_outlive_the_cancel_stays_due` and `rakka-a2a`'s `cancel_leaves_the_tasks_undelivered_push_notifications_due` fail.
  - With the push mark removed, only the A2A test fails.
