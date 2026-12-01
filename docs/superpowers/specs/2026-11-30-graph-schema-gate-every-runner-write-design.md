# Every runner write checks the graph state's schema version (issue #233)

**Status:** approved by the owner on 2026-11-30, as a short design. **Branch:** `graph-schema-gate-every-write`, off `main` at `8da25a7e`.

## 1. Intent

The run record carries the compiled graph's durable state inline (`AgentRunState.graph_state`), and that state carries a schema stamp (`graph_schema_version`). A build must never write over a graph state whose stamp is newer than it understands. Serde drops the fields it does not know, and the newer stamp stays on the record, so the loss is silent and permanent.

Today `AgentStepRunner` checks the stamp on two writes only, `update_graph_state` and `cancel_with_graph_state` (`check_graph_schema`, `runner.rs`). Its thirteen other transitions write back the state they decoded through `persist_transition`, which checks the workflow fields and not the graph stamp. `start` checks nothing either.

The fix matters for the *next* graph-state bump: a deployment that rolls back to this build must find every runner write gated. Builds already deployed cannot be changed (issue #233, "Out of scope").

## 2. Goals, non-goals, anti-goals

- **Goals.**
  - Every runner write that carries a graph state refuses one stamped newer than `CURRENT_AGENT_GRAPH_STATE_SCHEMA_VERSION`, with the existing `workflow-mismatch` on the field `graph_schema_version` (`expected: "<= {CURRENT}"`, `actual: "{found}"`), and writes nothing.
  - That holds whether the newer state is the one stored or the one being written.
- **Non-goals.**
  - Reads stay open. `recover` and `state` still return a record with a newer graph state, so a caller can see why its writes are refused.
  - The retention compactor (`compact_agent_run_state`) is a pure function whose caller persists; it is not a runner write and is not changed.
  - Builds already deployed.
- **Anti-goals.**
  - No change for a run without a graph, or for a graph state at `CURRENT` or below.
  - No change to which error a transition answers when it is refused for another reason: status checks still run first.
  - No new error code, variant, durable field or schema version.

## 3. Approaches

- **A. One check in `persist_transition`, on the stored record and the next state, plus `start`.** Chosen. Every transition but `start` funnels through `persist_transition`, so one place covers them all, and a transition added later is covered without remembering to call the gate.
- **B. Call `check_graph_schema` at the top of each transition.** Rejected: sixteen call sites, and a new transition is ungated by default — the shape of this very defect.
- **C. Check only in `current_record` (the record a transition starts from).** Rejected on its own: it would not catch a newer state passed *in* (today's `update_graph_state` case) and would change refusal order for transitions that fail their status check.

## 4. Design

- **`persist_transition`** calls `check_graph_schema` on the stored record's graph state (`self.record`), when there is one, and on `next_state.graph_state`, when `Some`, before the compare-and-set. For the thirteen non-graph transitions the two are the same state. For the two graph writes, checking the stored record adds one refusal: a newer stored state is not overwritten with an older incoming one.
- **`start`** (`validate_start_state`) checks the initial state's graph state.
- **The early checks in `update_graph_state` and `cancel_with_graph_state` stay,** so their refusal order is unchanged (schema before terminal status).
- **The refusal order elsewhere:** the gate runs after each transition's status and step checks, since it sits in `persist_transition`. Either refusal writes nothing.
- **Callers.** Every production caller (`run_core.rs`, `runtime.rs`, `checkpoints.rs`, `timers.rs`, the A2A handler) returns the runner's error to its own caller; none retries it, so a refused write cannot loop.

## 5. Proof

- Seed the store directly with a run state whose graph state is stamped `CURRENT + 1` (no runner write can produce one), recover, and call each of the fifteen transitions from a status it is allowed in: each is refused `workflow-mismatch` on `graph_schema_version`, and the store's revision and state are unchanged. `start` with such an initial state is refused and persists nothing.
- `update_graph_state` with a state at `CURRENT` over a stored state at `CURRENT + 1` is refused, with `actual` naming the stored version.
- A state stamped `CURRENT`, and one stamped below `INITIAL`, still pass every transition.
- Falsify: remove the `persist_transition` check, and the refusal tests for the thirteen non-graph transitions and the older-over-newer test fail (the two graph writes still refuse a newer *incoming* state by their early checks); remove the `start` check, and its test fails.

## 6. Docs

- `docs/rakka-compatibility.md`: the graph-state paragraph's last sentence ("It guards only the writes that run it…") becomes true of builds before this change only; a new issue #233 entry records the change and what it buys the next bump.
- `CHANGELOG.md`: one line under "Changed".

## 7. Left to the builder

Test layout (one new test file or additions to `step_runner.rs`), the seeding helper, and the doc wording.

## 8. As built

- **§4 "Callers" was wrong on two of them.** They act on a refusal as on any runner error, and both re-attempt rather than loop:
  - `AgentTimerScanner::scan_due` stops its pass at the first timer that fails to fire (`fire_timer(..).await?`). Due timers fire in due-time order and the refused one stays pending (it is never `mark_fired`), so every later pass stops at it too. A run-level timer wait on a run stamped newer therefore stops that scanner from firing any timer due after it, for every run, until a build that reads the version fires it or the timer is cancelled. (The final review caught that the first wording said "in the batch".)
  - `AgentHumanCheckpointRuntime::submit_decision` accepts the decision into the inbox before it resolves the checkpoint. A refused decision stays accepted, and the same decision sent again is answered as a duplicate. A revision conflict between the two writes leaves it the same way today.

  Neither caller is changed. Both are older behaviours that #233 gives one more refusal to reach. Both are recorded in the compatibility entry, and are left as follow-up candidates for the owner.
- **§5's overwrite proof is two tests,** `update_graph_state_never_overwrites_a_newer_stored_graph` and `cancel_with_graph_state_never_overwrites_a_newer_stored_graph`. A single test stopped at its first half, so the second half was never seen failing.
- **Falsification counts.**
  - Without the `persist_transition` checks, 15 of the 19 tests then present failed: the 13 non-graph `*_is_gated` tests, the overwrite test and the stale-runner test.
  - Without the `start` check, only `start_refuses_a_newer_graph_state` failed.
  - Without only the stored-state check (after the split), exactly the two overwrite tests failed, 2 of 20.
