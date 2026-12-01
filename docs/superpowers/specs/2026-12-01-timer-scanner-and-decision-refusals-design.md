# One failing timer, one refused decision (issue #241)

**Status:** the owner chose scanner option A, "report it and keep going", on 2026-12-01. My other proposals were made in the same exchange, with no objection: reload the store each pass, skip other workflows' timers, and both decision fixes. They are marked as my calls below. After the builder check, the owner also chose "mark applied decisions done" for a checkpoint id reused after compaction (§9). The owner approved this design on 2026-12-01, and it was built the same day (§10). **Branch:** `timer-and-decision-refusals`, off `main` at `84b9f45c`.

## 1. Intent

Two runtime callers of `AgentStepRunner` in `rakka-agent-workflow` turn one refused write into lasting damage. Issue #241 was found while building #233 (PR #240).

- **The timer scanner.** `AgentTimerScanner::scan_due` (`timers.rs:778`) fires its batch with `fire_timer(..).await?`, so the first failing timer ends the pass. The failed timer stays `Pending` and sorts first by `due_at, timer_id`, so every later pass ends at it too. One timer that cannot fire stops every timer due after it, for every run on that scanner.
- **Human decisions.** `AgentHumanCheckpointRuntime::submit_decision` (`checkpoints.rs:530`) accepts the decision into the run's inbox before it checks or resolves it. After a refusal the command stays accepted. A resend under the same command id or deduplication key is answered `Ok` as a duplicate, with no transition. A client that retries correctly is told something that looks like success, while the run waits for a person who has already answered.

**Found while designing (probed on `84b9f45c`).** The scanner reads its timer store once, on its first pass, and never again (`AgentTimerStore::due_timers` recovers only when it holds no record). In a throwaway test, a second store handle scheduled a timer between passes. The scanner's next `mark_fired` lost its compare-and-set, and every pass after that returned `revision-conflict`. It never saw the new timer. So a long-lived scanner stops after any outside write to the timer store, such as the graph bridge scheduling a timer, with no bad timer needed. This is the commonest trigger, so it is in scope.

**Who meets it.** Nothing in this repository uses either type outside tests. rakka.host uses `AgentWakeScanner` (rakka-agent) and its own decision entity. This fixes the crate for direct users, and it moves the rollback floor for the next graph-state bump (§7).

## 2. Goals, non-goals, anti-goals

- **Goals.**
  - **Timers that keep firing.** A timer that fails to fire does not stop any other timer from firing, in the same pass or a later one.
  - **Visible failures.** Every failure is reported in the scan result and on `rakka.agent_workflow.timers`.
  - **Fresh store reads.** A long-lived scanner sees timers that other handles schedule.
  - **Nothing recorded on refusal.** A decision refused for anything that can be checked without a write leaves nothing in the inbox, so a corrected resend under the same command id applies.
  - **Retries that apply.** A decision accepted but not applied (a revision conflict, or a refusal at the write) is applied when it is resent under the same command id or deduplication key.
- **Non-goals.**
  - **Backoff or parking** of failing timers (options B and C, not chosen). No timer status or stored field is added.
  - **A bound on attempts per pass.** Under option A a pass retries every failing due timer ahead of the batch.
  - **The graph bridge's decision path.** `accept_and_apply_human_decision` applies the resent command on a duplicate, and its caller persists the result. That is a different contract.
  - **The race between cancelling and firing a timer.** A timer cancelled after the pass read the store can still fire. That exists today and is unchanged.
  - **A late re-fire resuming a newer timer wait.** A run's timer wait does not name its timer. So an old timer fired again (two scanners, or a mark that failed twice) resumes whatever timer wait the run is in by then. That exists today and is unchanged. Retrying the mark on a fresh record narrows the window.
  - **Other long-lived `AgentTimerStore` handles,** such as the one a caller passes to the graph bridge. Callers own the freshness of those handles. Only the scanner's own handle is fixed.
- **Anti-goals.**
  - **No durable shape change.** Timer entries, timer status, the inbox and the run state keep their stored shape, so every build reads what this one writes.
  - **No second copy of the runner's checks.** The decision pre-check must run the same code the resolve runs, so the two cannot drift.
  - **No substituted decision.** A re-drive applies the decision the inbox accepted, not the one resent.

## 3. Approaches (scanner)

- **A. Report it and keep going.** Chosen by the owner. A failure is reported and takes no batch slot. The timer stays pending and is retried next pass. This is the rule the owner picked for the reindex sweep in #200. Its cost: every pass retries every failing due timer, which makes a pass slower but never stops it. An operator cancels a timer that will never fire.
- **B. Report it and back off.** Not chosen. A failure would store an attempt count and a next-try time on the timer, adding two fields and a write per failure.
- **C. Park permanent failures** in a new terminal status. Not chosen. The failures are not permanent for every scanner: a newer build can fire a run stamped newer, and during a rolling deploy an old-version scanner can fire an old-version run.

**Decision side.** I proposed doing both of the issue's options, (a) checking before the inbox write and (b) re-driving on a duplicate, and there was no objection. Neither covers the other: (a) cannot catch a revision conflict or a refusal at the write, and (b) alone would leave an invalid decision recorded under the caller's command id.

## 4. Design: the timer scanner

### Each pass

1. **It reloads the timer store** (`AgentTimerStore::recover(now)`) before it reads anything. *(My call; this fixes the stale-read wedge.)*
2. **It picks this workflow's timers.** It takes the pending timers due at `now` whose `workflow_id` is the scanner's, in `due_at, timer_id` order, without truncating the list. Timers of another workflow are left for that workflow's scanner. They are not fired, not reported as failures and not counted. *(My call. By default every workflow's timers share one store record, `agent-timers:default`. Today a foreign timer is a `workflow-mismatch` failure, and under option A it would be retried and reported on every pass of every other scanner.)*
3. **It walks the list until `max_batch_size` timers have fired,** or the list ends. For each timer:
   - **It reads the run first.** A run with no state is a failure (`missing-run-state`) and nothing is written to the inbox. *(My call: today the inbox write comes first and leaves an entry for a run that does not exist.)*
   - **It fires the timer as today:** accept `TimerFired` into the run's inbox, resume the run if it is `WaitingForTimer`, then mark the timer fired.
   - **Any error from those steps is a failure of that timer.** The pass records it, adds to the metric, and moves to the next timer. The timer stays `Pending` and is retried on the next pass. A failure takes no batch slot.
   - **A lost compare-and-set on the mark is contention, not a failure.** *(My call, from the builder check.)* The timer store is one record that other writers share: the graph bridge scheduling timers, and possibly another scanner. So the scanner reloads the store and looks at the timer again:
     - **Still `Pending`:** it marks it once more on the fresh record.
     - **Already `Fired` or `Cancelled`** by another writer: it writes nothing. The firing is reported in `fired`, carrying the entry as stored.
     - **The second mark fails too:** that is a failure, and the timer stays `Pending`. The run may already have resumed. The next pass then finds the `TimerFired` command a duplicate and the run no longer waiting, and only marks the timer.
   - **Already handled elsewhere.** After any reload, a listed timer that the fresh record shows is no longer `Pending` is skipped. It is not fired, failed or counted toward the batch.
4. **A pass ends with an error only** when it cannot read the store at the start, or cannot reload it after a lost write.

**Several scanners on one store** are tolerated, with no coordination. A timer two scanners both fire is absorbed by the inbox's deduplication and the run-status check, as today. Each scanner reports a failure only for a real one, so `outcome="failed"` stays fit for alerting.

**A timer whose run is on another definition version** stays a failure (`workflow-mismatch`), retried until that version's scanner fires it. *(My call.)* Skipping it, like another workflow's timer, would need the run read to decide. It would also hide a timer that no scanner still serves, such as an unmigrated run after every replica has moved on. The cost is failure reports from each version's scanner during a rolling deploy.

### The result

- **`AgentTimerScan` gains `failed: Vec<AgentTimerFailure>`,** in due order.
- **The new `AgentTimerFailure { timer: AgentTimerEntry, error: AgentTimerError }`.** `timer` is the pending entry as the pass read it. `error.code()` gives the stable code.
- **`due_timer_count`** counts this workflow's pending due timers.
- **`backpressure_limited`** is true when the batch filled and due timers were left unattempted.
- **Source-breaking:** `AgentTimerScan` is not `#[non_exhaustive]`, so a struct literal or exhaustive pattern needs the new field. Only the scanner constructs it in this repository. I leave the attribute off, as #71 item 5 did.

### The metric

`rakka.agent_workflow.timers` gains `outcome="failed"` with `detail` set to the error's stable code (a bounded set) and `timer_status="pending"`. `outcome="fired"` is unchanged.

## 5. Design: human decisions

`submit_decision` keeps its signature. Its new order:

1. **Shape.** Build the command as today (`human_decision_command`). A shape refusal writes nothing, as today.
2. **Read.** Recover the run and the inbox, then look for an existing inbox entry under the command id, then the deduplication key. This is the inbox's own duplicate order, done as a read (`WorkflowState::inbox_entry`, `inbox_entry_by_deduplication_key`).
3. **No entry: check, then write.** Everything that does not need a write is checked first, and a refusal writes nothing:
   - the run exists (`missing-run-state`);
   - the checkpoint exists in the run (`checkpoint-not-found`);
   - the facade's checks: the checkpoint is open or escalated, the decision is offered, and a comment is present if the option requires one (`invalid-human-decision`);
   - the runner's resolve checks, run through the same code `resolve_human_checkpoint` runs short of its compare-and-set: the run waits for a human, on this checkpoint, plus the workflow-field and graph-schema checks of `persist_transition` (the runner's error, e.g. `workflow-mismatch`). *(My call: refactor `resolve_human_checkpoint` so its checks are one crate-private function that the resolve and the pre-check both call, and split the checks out of `persist_transition` the same way.)*

   Then the decision is accepted into the inbox and resolved, as today. If the accept answers duplicate, another submission won a race since step 2, and the call continues as step 4 with that entry.
4. **An entry exists: re-drive it.** The stored payload is decoded as an `AgentCommand`.
   - **A key used for something else is refused.** *(My call, from the builder check.)* If the stored command is not a `HumanDecisionSubmitted` for the checkpoint this submission names, the call refuses with `invalid-human-decision` (field `checkpoint_id`; reason: the command id or deduplication key was already used for another command) and writes nothing. That covers another checkpoint, another command kind, and a payload that does not decode. Today this case answers `Ok` as a duplicate, and the caller cannot know its decision will never apply.
   - **The re-drive condition.** All three must hold:
     - the stored entry's inbox status is still `Pending` (§9);
     - the stored command's `decision_status` attribute names a resolvable status;
     - the run is `WaitingForHuman` on that checkpoint, which is open or escalated.

     The call then resolves it with the stored command's decision, status, comment ref and principal, after the same checks as step 3. The resent submission's own decision, status and comment are not used.
   - **Why this is proof.** `open_human_checkpoint` refuses a checkpoint id the run already holds, so a run still waiting on it proves no decision has resolved it. On its own, that holds only while the run keeps the checkpoint. The retention compactor (`compact_agent_run_state`) removes finished checkpoints from a run that is still going, after which the same id can be opened again, while the inbox keeps every entry. The `Pending` condition closes that gap for every decision this build applies (§9).
   - **Otherwise** the call answers duplicate with no transition, as today. That covers:
     - an entry already applied (`Completed`);
     - one another decision beat;
     - a run that has moved on;
     - a stored decision with no resolvable status attribute.
5. **Mark it done.** After a resolve succeeds, whether a new decision or a re-drive, every decision entry for that checkpoint still `Pending` is moved to `InboxStatus::Completed` (`DurableInbox::transition_inbox`): the applied one, and any accepted earlier but overtaken by another decision (a final-review fix, §10). That status already exists, so nothing changes shape.
   - **A lost compare-and-set** on that write is retried once on a freshly recovered inbox. Another command accepted into the same run's inbox in between is the usual cause.
   - **If the write still fails,** the call reports the applied decision anyway: the run has resumed, and an error would tell the caller otherwise. The entry then stays `Pending`, which is the residual in §9.
   - **An entry an older build accepted** may hold a decision the checkpoint does not offer. Its re-drive is refused with `invalid-human-decision` on every resend, so the caller sees the refusal instead of a silent duplicate. A fresh command id still works.

### The result

- **`AgentHumanDecisionResult`** keeps its fields. `transition` is `Some` when this call resolved the checkpoint, either a new decision or a re-drive, so `inbox_acceptance` can be a duplicate with a transition.
- **On a duplicate with no transition,** `checkpoint` is the checkpoint as the run now holds it, where today it is `None`. A caller can then see that it was resolved, and how. *(My call.)*
- **HTTP.** `AgentHumanDecisionHttpResponse` follows: `duplicate` and `resumed` can both be true, and `checkpoint_status` is filled on a duplicate.
- **The metric.** `rakka.agent_workflow.human.checkpoints` gains `detail="redriven"` on a re-drive's `decision` record. A refused submission records nothing new, as today.

## 6. Proof

All tests go in the existing `tests/timers.rs` and `tests/human_checkpoints.rs`. For each test, the falsification named is applied once, the test is seen to fail, and the change is reverted.

**Scanner.**
- **Keeps going.** Timer `a` is due first for a run with no state, and timer `b` is due later for a run waiting on a timer. `b` fires in the same pass, `a` is in `failed` with `missing-run-state` and stays `Pending`, and a second pass reports `a` again. Falsify: restore the `?`.
- **No batch slot.** With `max_batch_size` 1, the same two timers: `b` fires in the first pass. Falsify: count failures toward the bound.
- **Fresh reads.** A long-lived scanner fires a timer another handle scheduled after its first pass, the probe turned into a test. Falsify: drop the per-pass reload.
- **A lost mark.** A timer-store wrapper fails one compare-and-set mid-pass. The timer is marked on the retry and reported fired, not failed, and the next timer fires in the same pass. With the wrapper failing twice, the timer is reported failed and the next still fires. Falsify: drop the reload, then drop the retry.
- **Another writer got there first.** Between the pass's read and its mark, a second handle marks the timer fired. The scanner writes nothing more and reports no failure. Falsify: mark unconditionally.
- **Other workflows.** A due timer of another workflow is not fired, not failed, not counted, and does not hold back this workflow's timer. Falsify: drop the filter.
- **No stray inbox entry.** A missing run's timer leaves no inbox record for that run. Falsify: put the inbox write before the run read.
- **The metric.** `outcome="failed", detail="missing-run-state"` is recorded.

**Decisions.**
- **Nothing recorded on refusal.** Four cases: a decision not offered, a missing required comment, a checkpoint already resolved (by a different command id), and a run not waiting on the checkpoint. Each refused submission leaves no inbox entry. Where it applies, a corrected resend under the same command id resolves the checkpoint. Falsify each: move that check after the accept.
- **Conflict then resend.** A run-store wrapper fails the resolve's compare-and-set once. The call errs with the decision accepted, and the resend under the same command id resolves it. Falsify: answer every duplicate as today.
- **The stored decision wins.** `approve` is stranded by the conflict and resent as `reject` under the same command id, and the checkpoint ends `Approved`. Falsify: resolve with the resent submission.
- **Deduplication key.** A resend under a new command id but the same deduplication key re-drives. Falsify: look up only by command id.
- **A key reused for another checkpoint.** A decision for checkpoint B, sent under the key of an accepted decision for checkpoint A, is refused `invalid-human-decision` and writes nothing. Falsify: answer it as a duplicate.
- **Already applied.** A resend of an applied decision is a duplicate with no transition, and carries the resolved checkpoint (extends the existing test). The applied entry's inbox status is `Completed`, for a new decision and for a re-drive alike. Falsify: drop the mark.
- **A checkpoint id reused after compaction.** Steps: apply `approve` to checkpoint `c` under command id `k`; compact the run so `c` is removed; open `c` again; resend `k`. The resend answers duplicate with no transition, and `c` stays open. Falsify: drop the `Pending` condition, and the old `approve` resolves the new checkpoint.
- **A failed mark.** A workflow-store wrapper fails the mark's compare-and-set twice. The call still reports the applied decision, and the entry stays `Pending`. With one failure, the retry marks it. Falsify: return the mark's error, then drop the retry.
- **An older build's entry.** An invalid decision is accepted straight into the inbox, as an older build would have accepted it. The resend is refused with `invalid-human-decision`, and a fresh command id resolves the checkpoint.

## 7. Docs

- **`docs/rakka-compatibility.md`:** a new issue #241 entry, in the form of the recent ones.
  - **What was wrong:** both hazards, plus the stale read.
  - **What changes:** §4 and §5.
  - **Source break:** `AgentTimerScan.failed`. `AgentHumanDecisionResult` changes in behaviour only.
  - **What a host meets:** nothing, because the host uses neither type.
  - **Mixed builds and rollback:** nothing durable changes shape, and an older build still has both hazards. Applied decisions are now marked `Completed`, which an older build reads and ignores. The §9 residual applies to entries an older build applied. `recoverable_command_count` stops counting applied decisions. #233's entry says the clean rollback floor for the next graph-state bump is "#240's build, with no run stamped newer in a run-level timer wait or awaiting a decision". This build lifts that caveat for builds from here on.
  - **#233's entry stays as written,** since it describes that build.
- **`CHANGELOG.md`:** under "Fixed".
- **Code docs:** the module and method docs of `timers.rs` (`scan_due`, `AgentTimerScan`) and `checkpoints.rs` (`submit_decision`, `AgentHumanDecisionResult`).

## 8. Left to the builder

- The names of the crate-private check functions, and how `persist_transition`'s checks are split out.
- Whether this workflow's due list is a crate-private helper on `AgentTimerStoreState` or built in the scanner.
- The private parser from a `decision_status` label to `HumanCheckpointStatus` (approved, rejected, edited, cancelled). No public `from_label` exists.
- The failure-injecting store wrappers, local to each test file.

## 9. A checkpoint id reused after compaction

Raised by the builder check.

- **How it happens.** The compactor removes a finished checkpoint from a running run, so its id can be opened again. The applied decision's inbox entry is never removed.
- **What would go wrong.** Without a guard, a resend under that entry's command id would re-drive the *old* decision onto the new checkpoint. So would a new decision whose deduplication key is derived from the checkpoint id. A person's `reject` could then resolve it `Approved`. Today the same case is a harmless duplicate, so an unguarded re-drive would turn a stuck case into a wrong decision.
- **Ruling (owner, 2026-12-01): option A, "mark applied decisions done".** An applied decision's inbox entry is marked `Completed` (§5 step 5), and only a `Pending` entry is re-driven (§5 step 4).
- **Not chosen:**
  - **B. Compare the entry's `accepted_at` against the checkpoint's `created_at`.** The checkpoint's time comes from the caller's clock and the acceptance time from the runtime's, so skew could block a real re-drive or allow a stale one.
  - **C. Declare the reuse unsupported** and document it, with no code.
- **Residual.** Three kinds of entry stay `Pending` though their checkpoint was resolved:
  - entries accepted by an older build, which never marks one;
  - an entry whose settle failed after its resolve, through a crash or two lost compare-and-sets;
  - an entry whose checkpoint was resolved without going through `submit_decision`, for example by `AgentStepRunner::resolve_human_checkpoint` directly.

  For these, a wrong re-drive still needs both a checkpoint id reused after compaction and a resend under the old key. The compatibility entry says so.
- **A visible side effect.** `AgentRunActorSnapshot::recoverable_command_count` counts `Pending`, `Processing` and `Failed` inbox entries, so it stops counting decisions once they are applied. Its intent is work still to do, so the count becomes more accurate.

## 10. As built

Built natively from the plan (`docs/superpowers/plans/2026-12-01-timer-scanner-and-decision-refusals.md`) on 2026-12-01. §4 and §5 hold as written. Departures and calls made while building:

- **The lost-mark test uses a real conflict.** The plan's version injected a store error, which leaves the stored revision unchanged, so a retry on the stale record still matched and "drop the reload" did not fail it. The test now has another handle schedule a timer just before the scanner's mark, as the graph bridge would.
- **The second reload after a twice-lost mark has no falsifying test.** Without it, the next timer's first mark loses and retries, and its pending check reads a stale record. It was kept as the plan says.
- **One duplicate path.** For an entry the read finds, the duplicate answer still comes from `accept_command`, which returns `Duplicate` with no write on the same recovered record. So the found case and the raced case share one path, with today's duplicate reason and metric.
- **`mark_decision_applied` takes the call's inbox.** Its first attempt uses the record after the accept; the retry comes after `recover`. This saves a load per decision.
- **The re-drive calls `resolve_human_checkpoint` directly**, after `validate_decision_for_checkpoint`. Nothing is written before the resolve on that path, and the resolve runs the pre-check's checks itself.
- **The key-reuse refusal** covers a stored payload that does not decode or is another command kind, as §5 step 4 says. Only the other-checkpoint case is tested.

**Falsification.** Every new test was seen to fail before its code and under each named mutation:
- scanner: 5 and 3 mutations;
- decisions: 4, 3 and 6 mutations.

Two decision tests passed before the re-drive existed. They guard conditions the re-drive must keep: `reused_checkpoint_id_after_compaction_does_not_redrive_old_decision` and `resend_after_another_decision_won_is_a_plain_duplicate`. Each fails when its condition is dropped.

**Tests.**
- `tests/timers.rs`: 12, up from 3.
- `tests/human_checkpoints.rs`: 18, up from 3.

**Final review (fresh reviewer on the whole branch).** It found two Important issues; two of its Minors were re-graded Important. All four were fixed in one pass, each with a test that failed first and a falsification:
- **I1. An overtaken stranded decision stayed `Pending`.** Reviewer A's decision was accepted, then its resolve lost a write; reviewer B's decision then applied. A's entry was never touched again. After compaction reopened the checkpoint id, a late resend of A's key re-drove A's old decision onto the new checkpoint. Now every pending decision entry for a checkpoint is settled when a decision resolves it. Test: `overtaken_stranded_decision_is_not_redriven_onto_a_reopened_checkpoint`. Falsified by settling only the newest entry.
- **I2. A caller attribute named `decision_status` overrode the status a re-drive applies.** `human_decision_command` now writes the reserved attribute after the caller's. Test: `caller_decision_status_attribute_cannot_change_a_redriven_decision`. Falsified by restoring the order.
- **M4, re-graded Important: a lost resume was reported as a failure.** `deliver` resumes against the run it read before the inbox write. A second scanner firing the same timer made the loser's resume lose its compare-and-set, and that loss was reported `failed`. This contradicted §4's "a failure only for a real one". On a resume error the run is now read again: one no longer waiting for a timer counts as delivered with no transition. Test: `timer_whose_run_another_writer_resumed_is_not_a_failure`. Falsified by restoring the `?`.
- **M1, re-graded Important: a false compatibility claim.** The compatibility entry said an earlier build "ignores" `Completed`. In fact `WorkflowState::compact` removes `Completed` inbox entries when retention is configured, so decision entries become compactable. A resend after removal is now refused instead of answered as a duplicate. The entry now says so.
- **Tests now:**
  - `tests/timers.rs`: 13;
  - `tests/human_checkpoints.rs`: 20.
- **The reviewer's other minors are deferred,** listed in the PR.

