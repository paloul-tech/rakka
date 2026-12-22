# A retry settles what an ended task still owes (issue #277)

A short design: a small change. Scope, failure rule and approach picked by the
owner on 2026-12-21.

## Why

A task's settle pass (`AgentTaskEntityStore::settle_side_effects`,
`crates/rakka-agent/src/task.rs`) runs after every command that commits. It can
end the task in one step and then fail in a later one: the owner is lost, the
history sink fails, or a write loses its compare-and-set. The end is on record.
Whatever the pass had not done yet stays owed:

- **history rows** it recorded but had not published (what #277 measured);
- **exchanges** it had not sent, when it failed before its reply drive: the
  cancel to the task's run, the outcomes its dependents are owed, an epoch's or
  delegation's result. A history-sink outage at the publish before the drive
  (`task.rs:15273`) stops the pass there. Found by reading while scoping #277,
  not yet measured.

The command reaches its caller as an error, or as `Rejected` through the actor.
Both docs tell the caller to retry with the same operation id. The retry answers
`Duplicate` from the operation window (`task.rs:13496`), before any settle pass,
so it publishes and sends nothing. A command the ended task refuses returns
before the pass too. Nothing else comes to an ended task on its own: a delivery
makes local progress only and sends nothing, and Rakka sweeps no tasks. So the
rows stay owed and the dependents stay `Blocked` until a host happens to settle
the task.

## Goals

- A retry answered `Duplicate` returns only after the task has settled what it
  owes: rows published, exchanges sent.
- A command refused by an ended task does the same.
- When that settling fails, the caller gets the error, so its retry loop keeps
  going until the work is done.
- A task with nothing owed writes nothing on either path.

## Non-goals

- `Describe` stays a pure read.
- Refusals on an open task stay as they are: no pass. A host's sweep, or the
  next command that commits, reaches an open task.
- Errors that are not refusals: a store, history-sink, delivery or agent-read
  fault, or the history-headroom fence. The pass would meet the same fault.
- Team boards and conversations. They are separate entities, not examined here.
- What a reply carries. A `Duplicate` still carries the original outcome, not
  what the pass did afterwards.

## Anti-goals

- No durable change: no new field, enum variant, reply shape, error code or
  schema version.
- No new "does this task owe anything?" check that has to copy each step's
  condition. Some steps work out owed exchanges from the record, such as a
  dependent's outcome or a handoff's result after a crash between the commit and
  the send, so the outbox alone cannot answer that question.

## Approaches

1. **Run the full settle pass on every `Duplicate`, and on every refusal of an
   ended task (picked).** A `Duplicate` then behaves the way an `Applied`
   command already does. Any step added to the pass later is covered too. Cost:
   one store read per retry, and per refusal of an ended task, even when nothing
   is owed. A quiet pass writes nothing.
2. **Run the pass only when a check of the cached record finds owed work.**
   That saves the read on a quiet retry. But the check must copy every step's
   condition, so a step added later that the check doesn't know about silently
   reopens this bug. A stale cache can also miss work.
3. **A narrower step that only publishes and sends the outbox.** Dropped. It
   misses the exchanges the pass works out from the record, so it doesn't
   deliver everything owed.

## The design

- **A `Duplicate` runs the pass.** Both places that answer `Duplicate` run
  `settle_side_effects` before they return: the operation-window replay and the
  past-window human-submission echo.
- **A refusal on an ended task runs the pass.** When the command's final answer
  is a refusal and the task has ended, the pass runs once before the refusal is
  returned. "Final" means after the existing stale-refusal re-check in
  `apply_unboxed`, so one command runs at most one extra pass.
- **When the pass fails, the error is returned** in place of the `Duplicate` or
  the refusal. That is what an `Applied` command does today.
- **The slice 5.4 rule is reversed (owner's ruling).** A past-window
  resubmission of a human result used to settle on its recorded decision even
  while the history sink was backed up. It now gets the pass's error until the
  task's rows can be published. The comment at the echo (`task.rs` ~13506) and
  the one in `human_owned_tasks.rs` (~716) say so.
- **The docs say what is true:** `AgentTaskEntityStore::apply`'s `# Errors`,
  `AgentTaskEntityReply::Rejected`, and `Duplicate`. A `Duplicate` means the
  command applied and what it left owed is now settled. An error means
  something is still owed, and the same operation id is still safe to retry.

## Tests

- **The measured sequence** (`dependency_registry.rs`, beside #272's tests): a
  dependent created on a cancelled upstream, its owner lost just before the
  pass's last publish. The retry answers `Duplicate`, nothing is pending
  afterwards, and the history holds `CancellationRequested` and `Terminated`.
  It fails before the change.
- **The refusal.** The same world, but a `Cancel` instead of the retry: it is
  refused `task-terminal`, and nothing is pending afterwards. It fails before
  the change.
- **The exchange half.** A command ends a task that has a registered dependent.
  Its pass fails at the publish before the drive, with the history sink down for
  that append. The sink comes back, and the retry answers `Duplicate` with the
  dependent's outcome delivered and nothing owed. It fails before the change:
  the dependent stays `Blocked`. This test is also the measurement of the
  exchange half.
- **The error.** A retry while the sink is still down gets the sink's error,
  not `Duplicate`. Once the sink is back, the next retry answers `Duplicate`.
- **Nothing owed writes nothing.** A `Duplicate` on a settled task, and a
  refusal of a settled ended task, leave the stored revision unchanged.
  `a_past_window_accepted_replay_converges_on_the_recorded_decision` and the
  past-window rejection echo's "the echo wrote nothing at all" keep passing.
- **An open task's refusal runs no pass.** One observable to show it: an owed
  exchange is not re-sent, or no store read happens. The builder picks which.

## Docs

- `CHANGELOG.md`: a "Behaviour change, `rakka-agent`" entry for #277.
- `docs/rakka-compatibility.md`:
  - A #277 entry:
    - Before and now.
    - The error a retry or refusal can now return.
    - The reversed slice 5.4 rule.
    - The cost: one read per retry.
    - Mixed builds: a replica of an earlier build still answers without the
      pass.
    - Upgrading: a task that ended on an earlier build and still owes work is
      settled by any retry or refused command sent to it. Otherwise a host
      settles it once.
  - The #272 entry's "A lost owner" bullet, which says the retry and the refusal
    publish nothing, is rewritten to say what is true now.

## Left to the builder

- The names of the new tests.
- The observable that shows an open task's refusal runs no pass.
- The exact set of refusals. Every `AgentTaskError` other than the
  infrastructure kinds `task_refusal_may_be_stale` already lists and
  `HistoryBacklog`.
- Keeping `apply`'s boxed future no larger than it is now (issue #162).

## After the plan review

The plan review (Fable 5.2 at Extra High effort, 2026-12-21) found one
consequence of the "return the error" ruling that needed the owner, and three
facts the design had not stated.

- **The in-process delegation send (owner's ruling: option 1).**
  - **Why it breaks:** `A2AAgentDelegationSendExecutor` retries an ambiguous
    task error under a three-attempt bound, with no backoff. During a
    sink-only outage it used to converge on attempt 2, because the replay
    answered `Duplicate` without a pass. Under this design, all three attempts
    fail, and the parent records the delegation as failed while the child
    exists.
  - **The fix:** on an ambiguous error, the executor now reads the child's
    durable record, as the handoff executor already does. A child whose
    provenance names the delegation answers `Sent`. Any other child is the
    existing conflict. No record leaves the attempt retryable with its
    original error, so there is no new failure code.
  - **Other callers:** a caller outside Rakka with a fixed number of attempts
    must outlast the fault. The compatibility entry says so.
- **`Duplicate` does not mean every exchange arrived.** A delivery fault does
  not fail the pass: the drive records it and goes on. After a pass that
  succeeds, every history row is published, and every exchange owed at the
  drive has been sent once. A lost delivery stays owed for the next pass. So
  each retry gives an owed exchange one more attempt. The docs say exactly
  this, and the existing `apply` doc's claim that a delivery fault surfaces as
  an error is corrected.
- **A first send can change.** A committed command whose pass fails with an
  error outside the infrastructure five of `task_refusal_may_be_stale` is
  re-applied by the stale re-check. Today that re-application answers
  `Duplicate` and swallows the fault. Under this design it runs the pass again
  and returns that pass's error.
- **The refusal list** is derived from `task_refusal_may_be_stale` and also
  excludes `HistoryBacklog`, `HistoryConflict`, `HistoryWindowExpired`,
  `Encoding`, `Decoding` and `WakeTimer`. `WakeTimer` is always a
  post-commit store fault.
- **Statements that become false**, beyond the ones listed above: the #236
  compatibility entry's cost line, the #231 entry's replay clause, and three
  comments in `task.rs`. The plan lists them by line.
