# A failed run ends its task (issue #254)

## 1. Why

When a run ends `Failed`, its task stays `InProgress` and nobody is told.
Whatever waits on that task waits too:
- a continuous goal holds its wake slot for good, and its failure backoff
  never moves;
- a run that delegated the task waits until its fan-in deadline;
- tasks that depend on it stay `Blocked`;
- a person watching sees work in progress, for good.

The host hit this in practice (rakka.host#121): a task's only run failed on a
tool call and the task never ended.

Success: every task whose run has ended comes to an end itself, with a reason
a person can read, without anybody cancelling it by hand.

## 2. What exists (main `80e66d95`)

References are to `crates/rakka-agent/src/` and may shift by a few lines.

- **What an ended run tells its task.** `owed_ledger_exchange`
  (`run.rs:2997`) sends `BudgetSettlement`, then `BudgetReturn`. Neither says
  how the run ended. The task applies them to its escrow ledger only
  (`apply_settlement`, `apply_return`, `task.rs:11217`).
- **The ledger already proves the run is over.** A run settles only after a
  terminal outcome, so its escrow child leaves the task's ledger only once it
  has ended. The one other way out, a refused assignment, clears the
  assignment in the same step (`settle_assignment`).
  `finalize_task_cancellation` (`task.rs:6026`) already relies on this proof.
- **What an ended run still holds.** A run does not end while a call it sent
  is unknown or a compensation is out (`end_when_settled`, `run.rs:1911`;
  `settle_run_disposition`). Memory promotions and claim appends are the
  exception: they outlive the run and stay answerable (issue #120), whatever
  its task does.
- **Asking a run to cancel.** `AgentExchangeKind::RunCancel` goes task → run.
  An ended run changes nothing and answers with its status
  (`accept_run_cancel`, `run.rs:2321`; `AgentRunCancelReceipt`,
  `task.rs:3591`).
- **Where an assignment is cleared:** when the task ends, when it is handed
  off, and when the run refuses it. So a task never moves past a run that
  accepted and then ended without an accepted result.
- **Ends that leave the task open today.** `Failed` under `EffectFailed`,
  `EffectCompensated`, `BudgetExhausted`, `UndecodableDecision`, and
  `TaskRefusedProposal` (a result too large for the task's record, say). Also
  `Cancelled`, when somebody cancels the run and not the task, and
  `Superseded`, when a refused handoff puts back a source run that had
  already stopped.
- **Goals that park when their budget runs out.** Under `Park` or `Escalate`,
  an empty top-up parks the goal, and the run then ends `BudgetExhausted`.
  `ResumeGoal` with a top-up reactivates the goal, but the task stays bound to
  the dead run, so nothing starts.
  `goal_budget.rs` says so: releasing the assignment was left to a later
  slice.
- **Who reports a task's end.** `owed_child_reports` (`task.rs:7817`) owes the
  epoch result, the delegation result, the team notice and the dependents'
  outcomes, once the task is terminal and its ledger is closed. It needs no
  change.
- **The journal keeps answers.** `settled_result` reads the answer to an
  exchange the entity started, for the last 64. `owed_epoch_ends`
  (`task.rs:8300`, issues #246 and #248) repairs stuck records by reading
  settled answers on the settle pass, after the drive. This design has the
  same shape.

## 3. The owner's decisions (2026-12-10)

1. **A failed run ends its task by default.** Retrying is an opt-in with a
   limit, because a retry can repeat work that isn't safe to do twice.
2. **Tasks already stuck are repaired automatically,** the next time Rakka
   processes each one.
3. **The task asks its run how it ended** (approach A in section 6).

The four rules in sections 5.3 to 5.6 were shown to the owner with the
approaches and drew no objection. They are listed as calls in section 10.

## 4. Goals, non-goals, anti-goals

**Goals**
- A task whose current run has ended, without the task itself ending, ends on
  its own with a reason naming the run and the cause.
- The same path covers new failures, records already stuck, and mixed builds.
- A definition can opt in to a bounded number of retries.
- A goal parked for budget starts work again when it is topped up.

**Non-goals**
- A delay or backoff between retries. A call has its own retry policy, and a
  continuous goal has its own failure backoff.
- Telling the new run what went wrong in the old one. It starts from the
  task's input, like any new assignment.
- Retrying on another agent.
- Changing what ended runs do with child tasks that are still working.
- New metrics.

**Anti-goals**
- Repeating anything that changes the outside world without somebody having
  asked for it.
- Stopping a recurring goal on upgrade because of an old failure of its
  control task's own run.
- A state an older build could misread without noticing.

## 5. The design

### 5.1 The rule

A task's run is **over** when all of these hold:
- the task is not terminal and has no cancellation marker;
- its assignment is `Accepted`;
- its escrow ledger holds no open child;
- its goal mode is not continuous (section 5.5).

It is one pure predicate over the task's record. Both steps below ask it.

It asks for the whole ledger, not only this run's child, because a handed-off
task can still hold its source run's child after the target run has ended.
A cancellation's finalization and the reports upward wait for the same thing,
so nothing is later than it would be anyway, and what a retry can afford is
then final.

The proof must not be loosened. The ask in 5.2 is a real cancel: sent to a
live run, it would cancel it.

### 5.2 Two steps on the task

**Ask.** If the run is over and the task has not asked yet, the task owes its
run a `RunCancel` with the reason `run-ended`. Its operation id is derived
from the task and the generation, and is distinct from a real cancel's
(`run_cancel_operation_id`), so the two never collide. The step runs on the
settle pass and in the local progress a delivered exchange makes, before the
assignment decision. On the settle pass it runs after the steps that read a
requested cancellation and a terminated agent, so those keep their own
reasons.

**Act.** If the run is over and the journal holds the settled answer, the task
acts on it in one transition. The step runs on the settle pass after the
drive, as `settle_owed_epoch_ends` does, so an answer the same pass fetched is
acted on at once. It reads the journal rather than hooking the reply, so a
crash between the two, or an older replica that settled the answer and did
nothing with it, is repaired by the next pass. If the answer has aged out of
the journal, the task has not asked as far as it knows, and asks again.

Both steps are no-ops, with no write, on every task whose run is not over.

**The answer.** `AgentRunCancelReceipt` gains one optional field, `end`,
written by a run that has ended:

| Field | What it holds |
|---|---|
| `code` | the run's terminal reason code (`effect-failed`, `budget-exhausted`, …) |
| `cause` | the inner stable code, where the reason has one: the failed call's pipeline code, the refused proposal's code, the decoding error's code |
| `reason` | for a failed call, the `AgentFailureReason` the run recorded beside that code, when one party decided it |
| `exhausted` | the budget dimension, for `budget-exhausted` |
| `repeatable` | whether the run may be replaced automatically (section 5.4) |

It carries codes only: no messages, arguments or provider text. `cause` and
`reason` sit side by side because the project already records them that way
(`failure.rs`): the first names the step that failed, the second who decided
it, and for a tool failure the second is often the one that tells a person
why. Nothing on the task reads `reason` to decide anything.

**What the task does with it**, first match wins:

| Answer | What the task does |
|---|---|
| The run is `Cancelled` (or winding down) | Requests its own cancellation, reason `run-cancelled`. The ledger is closed, so it ends `Cancelled` in the same commit. As for any cancelled task, the run is sent a real cancel too, which an ended run only answers. |
| The goal waits for budget (section 5.3) | Releases the assignment and waits. |
| A retry is allowed (section 5.4) | Releases the assignment; the next pass assigns a new run. |
| Anything else, including a refused ask | Ends `Failed`, reason `RunFailed`. |

**The new reason:** `AgentTaskTerminalReason::RunFailed { agent, run, code,
cause, reason }`, code `run-failed`, status `Failed`. `agent` is there because
a run is looked up by agent and run, and the assignment is gone once the task
ends.
An answer with no `end` (an older run replica) records the code `unreported`;
the run's own record still has the real reason, under the agent and run named.
A refused ask records the refusal's code. The one an ended run can meet is
`run-cancel-unassigned`, when its record is gone.

A goal the task holds is decided by the projection that exists:
`ExecutionFailed { code: "run-failed" }`.

**Releasing** does what a refused assignment does: the assignment is cleared,
the status becomes `Created`, or `Blocked` if a dependency says so, and
history records `AssignmentReleased` with the run and its code. The assignee
is kept, so a new run goes to the agent whose run ended. The generation moves
on, so the new run has a new id.

### 5.3 A goal set to wait for budget keeps waiting

A finite goal root is released instead of ended when either holds:
- the goal is waiting for budget now (`BudgetExhausted` or `Escalated`), and
  the run ended `budget-exhausted` or gave no reason (`unreported`);
- the run ended `budget-exhausted` in a dimension a top-up can restore, the
  goal's policy for it is `Park` or `Escalate`, and the goal is `Active`
  because a person resumed it.

The first needs nothing from the run but that it failed, so an older run
replica's answer can't end a parked goal. The second covers a person who
topped up before the task heard that the run had ended. The goal's record
shows it without a clock: a park clears `changed_by` and a resume sets it.
Activating a goal sets it too, but that is always status revision 2, and a
resume is always 3 or later. (The time on the resume is no use: the caller
supplies it.) Without that last part, a top-up that was refused rather than
granted nothing would start a new run nobody asked for.

While the goal waits, nothing is assigned (`awaits_assignment` already asks
the goal). A top-up makes it `Active`, and a new run is assigned, which is
what `ResumeGoal` was meant to do. The new run starts the work over; the
person who topped it up decided that, so the repeatable rule isn't asked.

It costs an assignment like any other. If the task has none left, a top-up
could start nothing, so the task ends `RunFailed` at once.

If the budget ran out while child tasks were still open, the new run neither
waits for them nor cancels them. A run that ends on its budget already leaves
its children working, each under its own task's budget, and this design
doesn't change that. So the old children and the new run can be at work at the
same time, the new run may delegate the same work again, and the old children
report to a run that has ended.

**A goal decided while no run holds its task.** The owner may decide a waiting
goal instead of topping it up. A decided goal gets no new run, and the old one
is gone, so nothing would be left to end the task. The settle step that
already ends the root of a cancelled or expired goal therefore also ends an
agent-owned finite root that has no assignment, whatever its goal was decided
for. The task ends `Cancelled`, reason `goal-<code>`, as that step does today.
It covers a run released for budget or for a retry (5.4) and a task that never
had a run, which today waits for good in the same way. A root with an
assignment is left alone: its run is the way it ends. So is a human-owned one:
a person can still submit its result.

One such root has a live run. Recording a handoff takes the assignment off the
task while the source run still works. If the goal is already decided, the
target can never be assigned, so the source would wait for an answer for good.
The rule ends that task too, and the source winds down.

### 5.4 Retries

`AgentTaskLimits` gains `max_run_retries: u32`, default 0, written only when
it isn't zero, with a `with_max_run_retries` builder. One number is both the
opt-in and the limit. The task record gains a count of the retries it has
used, also written only when it isn't zero.

A failed run is replaced only when all of these hold:
- the retries used are below `max_run_retries`;
- the task has an assignment left under `max_assignments`;
- the task's ledger can still pay for a run (`task_budget_refusal` is none).
  The ledger is closed by then, so a "no" is final, and a retry never leaves
  the task waiting for budget that can't come back;
- the goal the task holds, if it holds one, still permits work. A goal that is
  already satisfied would leave the retry unassigned for good;
- the run's answer says `repeatable`.

Otherwise the task ends `RunFailed`, naming the last run. A retry that is then
refused for a reason that can pass, such as a suspended agent, waits as any
assignment does.

**`repeatable` is true only when** the run ended `effect-failed`, and
- the failure was not declared definitive (retrying can't change the answer),
  and was not a person's denial, an expired approval or an abandoned
  reconciliation; and
- nobody cancelled the run while it was winding down. Such a cancel is
  accepted but keeps the failure as the run's reason, so without this the task
  would restart work a person had just stopped; and
- the run never committed any call except model calls, goal evaluations, and
  tool calls declared `ReadOnly`.

Model calls count whatever safety class a deployment declares for them. That
class says whether one attempt may be sent again; a completion changes nothing
outside the run (`AgentModelRetryPolicy`, `model.rs:606`).

`Idempotent` tools don't count as safe. Their key is derived from the run, so
a new run has a new key and the target would do the work again. Delegations,
workflow starts, compensations, memory promotions and claim appends don't
count either.

A run's record forgets a resolved call, so the run keeps one durable fact: an
optional flag on its loop state, set to "repeatable" when it accepts its
assignment. It is cleared in the commit that records any other call, and in
the commit that applies a definitive failure, a denial, an expired approval, an
abandoned reconciliation or a cancel. It is never worked out later from stored reasons:
`failure.rs` says nothing may decide from one, and its list of decisions that
read a *live* reason gains this one. A failure that arrives without the
definitive marker counts as retryable, which costs at most a wasted run of
model calls and reads. A record without the flag (an older build made or
rewrote it) is not repeatable.

`max_run_retries` must be lower than `max_assignments`, or the definition is
refused: the rest could never happen.

### 5.5 A recurring goal's control task is left alone

A continuous root's work is its epochs. If it also has a run of its own and
that run fails, today the goal goes on admitting epochs. Ending the task would
retire its wake gate, and repairing old records would stop running goals on
upgrade. So the rule in 5.1 leaves continuous roots out, and they behave as
today.

Their epochs are ordinary finite tasks and do follow the rule. A failed epoch
now reports `Failed`, releases its slot, and moves the failure streak, the
backoff and the escalation, which until now only a hand-made result could.

### 5.6 A run somebody cancels directly

Its task ends `Cancelled`, reason `run-cancelled`. Today it stays open, and
`run_entity.rs` pins that: "cancelling a run is not completing its task". It
still isn't: the task is cancelled, not completed. An epoch that ends this way
frees its slot and moves neither the streak nor the backoff, as any cancelled
epoch.

### 5.7 What a deployment sees

- **On the first pass over each stuck task** it asks its run and ends, with
  the real reason, because the run's record still has it. (During a rollout an
  older run replica may answer without it; see 5.8.) The waiting epoch, parent
  run, team or dependents hear on the pass after that.
- **Goals stuck behind a failed epoch start waking again,** in backoff.
- **Dependents of a stuck task are cancelled,** where their policy says so,
  which is the default.
- **A parked goal that was already topped up starts a new run.** The top-up
  asked for that; until now it did nothing.
- **An open root whose goal is already decided and that has no run is
  cancelled** on its first pass, and its dependents with it where their policy
  says so (5.3).
- **A new failure takes one more pass than the shortest path.** One pass ends
  the task, the next delivers its reports.
- **An embedder that cancels such tasks itself** can stop. If both act, the
  first one to commit decides the reason.

### 5.8 Mixed builds and rollback

- **The stored task.** A build before this change can't read `RunFailed`, and
  would drop the two retry numbers on its next write. So the task record moves
  to schema version 2, stamped by content: a record is written as version 2
  when it holds `RunFailed`, a retry count, or a non-zero `max_run_retries`,
  its own or its epoch definition's, and stays at version 1 otherwise. A new
  task is created at version 1 unless its definition opts in to retries. An
  earlier build fails to load a version 2 task (it can't decode the new
  reason, or it refuses the version) and writes nothing. A replica of this
  build picks it up.
- **So during a rollout** a task that ended this way may be unreadable on an
  older replica, and its reports wait for a newer one. Set `max_run_retries`
  only when the rollout is finished.
- **The messages.** `RunCancel` and its receipt exist already, so both builds
  can store and answer the ask. An older run replica leaves `end` out, and the
  run keeps giving that first answer, so asking again later wouldn't help. The
  task then ends `RunFailed` with `unreported`, and is not retried. A goal
  waiting for budget still waits (5.3). One that was already topped up ends,
  because nothing says its run ran out of budget.
- **The run's flag** is dropped by an older replica that rewrites the run.
  That reads as "not repeatable".
- **Rollback.** Tasks this build ended stay unreadable to the older build
  until it is rolled forward. Stuck tasks it had not reached yet stay stuck,
  as before.

### 5.9 Known properties, not changed here

- A verdict the run still owes its goal is normally delivered before the
  budget return that makes the run over. If its delivery keeps failing while
  the return gets through, the task can end first, and the verdict is refused
  as it is today for any ended task.
- A run that ends `budget-exhausted` doesn't wait for its child tasks. They
  carry on, as after an accepted result.
- The step that ends a terminated agent's tasks skips a pass when it can't read
  the agent. If the run's answer is acted on in that same pass, the task ends
  `run-cancelled` instead of `agent-terminated`.
- A goal resumed under an earlier run still reads as resumed under the next
  one. If that next run's top-up is then refused, which only an internal error
  can do, the task starts another run instead of ending. `max_assignments`
  bounds it.

## 6. Approaches considered

- **A. The task asks its run (the owner's pick).** One path for new failures,
  old records and mixed builds, using a message every build already has, and
  old records get their real reason. It costs one extra message per failed run
  and one more pass before the waiting side hears.
- **B. The run reports its end with its budget return.** One pass faster. But
  a stuck run has already returned its budget and won't send that again, so
  old records need a second path, or end with "reason unknown".
- **C. A new message type from run to task.** The clearest to read. But an
  older build can't load a record holding an exchange kind it doesn't know, so
  it needs a two-step rollout, and it doesn't reach old records unless every
  ended run is processed again.

## 7. Proof

Each test must fail without the change it covers. A new file,
`crates/rakka-agent/tests/failed_run_ends_task.rs`, unless a suite fits
better.

- **The default.** A task whose run fails on a tool call ends `Failed`, with
  the agent, run, code, cause and reason; its ledger is closed; a second pass writes
  nothing. One test for each other ending in section 2, `TaskRefusedProposal`
  included.
- **Who was waiting.** A delegating parent's fan-in resolves before its
  deadline; a dependent is cancelled; a team's board entry closes; a
  continuous goal's slot frees, its streak moves and the next wake runs after
  the backoff. These drive a real failing run, not an injected result.
- **Repair.** A record left as today's build leaves it (asked nothing, ledger
  closed) ends on its next pass with its real reason.
- **Crashes.** Stop after each of: the ledger closing, the ask committing, the
  answer settling, the act committing. Each recovers to the same record, with
  one ask and one end. (A run that was cancelled also gets the real cancel of
  5.2's table.)
- **Mixed builds.** An answer without `end`, for a plain task and for a goal
  waiting for budget; an answer settled and not acted on; a missing run record
  (`run-cancel-unassigned`); a run record without the flag. An epoch
  definition's retry limit stamps its root version 2. A version 2 task is
  refused by a version 1 policy; a task with none of the new content keeps its
  version 1 bytes.
- **Other reasons win.** A requested cancellation, a passed goal deadline and
  a terminated agent each keep their own reason.
- **Parked goals.** `Park` and `Escalate` wait and a top-up starts generation
  2; a top-up that lands before the answer does the same; `Terminate` is
  unchanged; a wall-clock exhaustion ends the task; no assignments left ends
  it; a budget end on a goal a person activated but never resumed ends it;
  children the old run left open are not cancelled.
- **Retries.** Off by default; retried up to the limit and then ended; and one
  test for each condition in 5.4 that refuses a retry. An opted-in task whose
  ledger can't pay ends rather than waits.
- **Left alone.** A continuous root whose own run failed keeps admitting
  epochs. A task mid-handoff or with a live run is never asked. A handed-off
  task whose target run failed is asked only once the source run has returned
  its budget.

Tests that pin today's behaviour change with it: `agent_terminate.rs:1269`,
`run_entity.rs:990` and `goal_budget.rs` after the top-up. Run the whole crate
before and after, and go through every other change one by one.

## 8. Docs

- `docs/rakka-agents.md`: how a task ends when its run does, the retry limit
  and what is repeatable, and what a top-up does to a parked goal.
- `docs/rakka-compatibility.md`: an entry for this change (behaviour, the
  version 2 stamp, the rollout note, the two source changes: a new public
  field on `AgentTaskLimits` and on `AgentRunCancelReceipt`). The issue #231
  entry says a failed run leaves its task open; say what changed.
- `CHANGELOG.md`: the behaviour change first, then the additions.
- The rustdoc that says a failed run is the embedder's to notice, wherever the
  builder finds it.

## 9. Left to the builder

- Names of the steps, the predicate, the operation id's label, the loop-state
  flag and the retry counter.
- Whether the ask is also owed in the commit that closes the ledger, to save a
  write.
- How the version stamp is kept in step with the record's content.
- Test file layout.

## 10. Calls made in the design (the owner's to reverse)

Shown with the approaches:
1. A goal set to wait for budget keeps waiting, and a top-up starts a new run
   (5.3).
2. A continuous root's own failed run doesn't end it (5.5).
3. Retries default to 0 and repeat only model calls, evaluations and
   read-only tools (5.4).
4. A run cancelled directly ends its task `Cancelled` (5.6). This changes a
   behaviour a test pins on purpose.

Made while writing:
5. The reason also carries the agent, the inner cause and the deciding party's
   code. The host asked for the run and the code.
6. When retries run out, the reason is still `RunFailed` with the last run,
   not `AssignmentsExhausted` as the host suggested, so a person sees why.
7. A definitive failure, a denial and an expired approval are never retried.
8. `max_run_retries` must be below `max_assignments`.
9. No wait between retries.
10. The task record moves to schema version 2, only for tasks that hold
    something new.

Made after the builder check:

11. After a top-up, the new run starts even if child tasks of the old run are
    still working, so work they share can be done twice (5.3).
12. A task acts only when its whole ledger is closed (5.1).
13. During a rollout, a task whose run is still on an older replica may end with
    the reason `unreported` (5.8).

Corrected while planning, after the owner approved the design (2026-12-10):

14. A resumed goal is recognised by its status revision, not by the resume's
    time, which the caller supplies (5.3).
15. A task whose goal no longer permits work is not retried (5.4).

Added while building, from a review (2026-12-10):

16. A goal decided while its root has no run ends the root (5.3). Without this,
    releasing the run would strand the task if the owner then decided the goal
    instead of topping it up. It also ends roots that never had a run, and a
    root that is handed off after its goal was decided, whose source run is
    live and is wound down. Today both wait for good. The other choice for the
    handoff is to refuse it, so that the source can still finish the task.
17. A run somebody cancels while it is already failing is not retried (5.4).

## 11. As built

Only where the build differs from the design above.

- **A continuous root's epoch definition is checked at creation.** A root whose
  epoch definition is invalid is refused `invalid-task-definition`. Nothing
  checked it before, so such a root was stored in a form that could not be read
  back. A bad retry limit (5.4) was one more way to get there.
- **A definitive failure the run survives leaves it repeatable.** 5.4 clears
  the flag in the commit that applies a definitive failure. A goal evaluation
  that fails definitively does not end its run, so it does not clear the flag.
  One that would fail the run clears it, even when it arrives after the run had
  already begun to fail.
- **`unreported` covers two more answers than 5.2 names:** a receipt that
  cannot be decoded, which is treated as an answer with no `end`, and a refusal
  that carries no code.
- **Three public structs gain a field, not two** (section 8). The third is
  `AgentTask`, with `run_retries`.
- **The pass that acts on the answer also publishes what it did.** 5.2 does not
  say what publishes the history the act records. The act runs after the pass
  has flushed its history, so the row of a task's end would wait for a later
  pass, and nobody has to settle a task again once it has ended. So the pass
  flushes once more when the act committed, whether the task ended, waits or is
  retried, and counts those rows. A pass that acts on nothing flushes once, as
  before. When the second flush fails, the pass fails with the act on record.
  The rows stay owed, as they do when the owner is lost in between, and a later
  pass publishes them once.
