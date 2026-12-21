# A settle pass publishes everything it records (issue #272)

A short design: a small change. Approach picked by the owner on 2026-12-20.

## Why

A task's settle pass (`AgentTaskEntityStore::settle_side_effects`,
`crates/rakka-agent/src/task.rs`) publishes the task's history once, before it
drives the exchanges the task owes. Its later steps commit transitions of their
own, and the rows those record stay pending:

- the reply drive settles replies (an assignment accepted or refused, a run
  cancel, a handoff or team-claim result, a dependency registration's receipt);
- `settle_owed_epoch_ends` settles the epoch ends a refusal left open;
- `act_on_ended_run` acts on an ended run's answer. #254 (b515e288) publishes
  again after this step, but only when it committed.

On an open task the next pass publishes those rows. On a task that ended in one
of those steps, nobody owes another pass: Rakka sweeps no tasks, and a host is
asked to settle open tasks only. The snapshot says `Cancelled`, and the history
never says so. Measured on two paths: a dependent created on an upstream that
has already ended (ordinary), and a cancel requested while an assignment is
offered, which the run then refuses (rare).

Team boards and conversations already publish again after their drives
(`team.rs`, `conversation.rs`: "A drive settlement may have recorded history of
its own"). The task's pass is the only one that doesn't.

## Goals

- A settle pass that succeeds returns with nothing left to publish, whichever
  step recorded the rows, on an open task as on an ended one.
- `AgentTaskProgress::history_flushed` counts every row the pass published.

## Non-goals

- A pass that fails part-way. It fails with what it committed on record, and the
  rows stay owed for a later pass, as today.
- The status a command's reply carries. It is still the command's own
  transition, not what its settle pass did afterwards.
- Team boards, conversations, and the pass that follows a delivered exchange
  (`make_local_progress`). Each already publishes at its end.

## Anti-goals

- No durable change: no new field, enum variant or schema version.
- No write on a pass with nothing to publish. `flush_history` already returns
  before writing when nothing is pending.

## Approaches

1. **Always publish at the end (picked).** The pass publishes once more after
   its last step that commits, unconditionally. It is the rule team boards and
   conversations follow. A history reader sees an acceptance or an epoch's
   refusal when it is settled, not a pass later. A step added to the pass later
   cannot reopen the gap. Cost: one more store write in a pass whose later steps
   recorded rows, when the next pass would have published them together with
   rows of its own. #254's "publishes once" rule, which was a build-time call,
   not an owner ruling, is withdrawn.
2. **Publish at the end only when the task has ended,** or, as today, when the
   ended-run step committed. The smallest change, with no extra write on open
   tasks. An open task's reply rows still wait a pass, and every new step must
   still remember to publish its own rows.

## The design

- In `settle_side_effects`, replace the conditional publish after
  `act_on_ended_run` with an unconditional one after it, the pass's last step
  that commits. Keep the publish before the drive: it frees room in the pending
  history for the drive's settlements.
- The comment on that step and the doc of `settle_side_effects` say the pass
  publishes before the drive and again at its end, and returns with nothing
  owed.
- When the last publish fails, the pass fails with its steps on record. The rows
  stay owed and a later pass publishes them once (b515e288's rule, unchanged).

## Tests

- **The dependency path** (`dependency_registry.rs`): a dependent created with
  a default-policy edge to a cancelled upstream. Once the create command
  returns, the dependent is `Cancelled`, nothing is pending, and its history
  holds `CancellationRequested` and `Terminated`. Fails before the change.
- **The assignment path** (`task_entity.rs`, refusing `RunAcceptanceProbe`, a
  lost delivery): a cancel requested while the assignment is offered, then a
  settle pass whose drive gets the refusal and ends the task. That pass leaves
  nothing pending, its history holds `AssignmentReleased` and `Terminated`, and
  `history_flushed` equals the rows the history gained. Fails before the change.
- **An epoch's refusal** (`refused_epoch_creation.rs`):
  `more_refusals_than_one_write_may_record_settle_across_passes` counts the
  refusals the first pass settled in the published history, not in the pending
  rows, and asserts nothing is pending after that pass.
- **#254's rule flips** (`failed_run_ends_task.rs`):
  `a_pass_with_no_ended_run_publishes_once` becomes a test that the pass which
  delivered the assignment publishes its acceptance.
- **The skipped agent read** (`agent_terminate.rs`):
  `a_failed_agent_read_skips_the_step_and_the_pass_completes` used rows a drive
  left pending as its proof that the pass ran on past the skip. None are left
  now, so it proves that with another effect of a later step. The builder picks
  which.
- The comment at `task_entity.rs` that says "one more pass carries it to the
  sink" goes, with the extra pass it explains.

## Docs

- `CHANGELOG.md`: a "Behaviour change, `rakka-agent`" entry for #272.
- `docs/rakka-compatibility.md`: an entry for #272:
  - what changes: a pass publishes every row it records, `history_flushed`
    counts them, an open task's reply rows come a pass sooner, and the extra
    write;
  - mixed builds: a replica of an earlier build still leaves those rows to a
    later pass;
  - upgrade: a task that ended on an earlier build may still owe rows, and one
    settle pass of that task publishes them.

## Left to the builder

The proof the skipped-agent-read test uses, and the names of the new tests.
