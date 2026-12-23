# A dependent past the registry ceiling waits for its upstream (issue #295)

Status: approach approved by the owner on 2026-12-23 ("your pick": option 1 of
the issue). This short design is for the owner's approval before planning.

## Intent

A task registers at most 32 dependents (`AGENT_TASK_MAX_DEPENDENTS`), and
never prunes an entry. A 33rd dependent's registration is refused
`task-dependents-exhausted`. Today the dependent settles that refusal as
final: its edge resolves `Failed`, and under the default `CancelDependents`
policy it is cancelled, with a terminal reason saying its upstream failed.
Under `ContinueWithEvidence` it carries a failure the upstream never had.

But an upstream that has ended answers any registration with its outcome
before it checks the ceiling (`crates/rakka-agent/src/task.rs:11937-11942`).
So the refusal is a limit the exchange only has to wait out, and Rakka's own
rule (`docs/rakka-compatibility.md:115`) says such a refusal stays outstanding.
`task-state-too-large` was changed the same way, for the same reason. The fix
makes the ceiling follow the rule.

## Goals

- A 33rd (or later) dependent stays `Blocked` while its upstream is open, and
  once the upstream ends, the next settle of the dependent gets the upstream's
  true outcome: `Completed` goes on, a failure applies the edge's policy.
- The texts that say no answer can ever come are corrected.
- A test follows the 33rd dependent, with the 32nd as the contrast, through
  the upstream's completion.

## Non-goals

- Pruning the registry. Before the upstream ends, every entry is owed a
  notification, so none can go; letting a dependent unregister when it ends
  would need a new exchange kind.
- A sweep in Rakka. Rakka sweeps no tasks; this change does not add one.
- Repairing dependents an earlier build already cancelled or failed this way.
  They are terminal, or carry the failed edge, and stay as they are.

## Approaches

1. **Leave the refusal outstanding (picked).** The dependent waits; a re-drive
   after the upstream ends gets the real outcome. Matches the rule and the
   `task-state-too-large` precedent. Cost: a reader sees `Blocked` where it saw
   a cancelled dependent, and an upstream that never ends leaves the dependent
   `Blocked` for good, as it already leaves the 32 that fit.
2. **Keep it final and document the exception.** Smallest change, but it keeps
   cancelling dependents over a failure that may never happen.

## The design

- **The classifier.** In the dependent's `check_settle` arm for a refused
  `DependencyRegistration` (`task.rs:12836-12890`), `task-dependents-exhausted`
  moves from the definitive list to the outstanding ones, beside
  `task-state-too-large` and `task-dependency-limit-exceeded`. Only
  `dependency-registration-forged` stays definitive.
- **The receiver agrees by construction.** Both ends of the exchange use the
  same classifier, and the choreography host does not record a refusal the
  classifier calls unsettleable (`choreography.rs:2191-2197`, `:2251-2266`). So
  the upstream stops memoizing the ceiling refusal, and a re-drive after it
  ends reaches the terminal-answer path. No change to the host.
- **What re-drives the dependent.** Its own settle pass re-drives the
  outstanding registration. Rakka relies on the host rule "Keep settling a task
  until it has ended and owes nothing" (`docs/rakka-agents.md:695`), which a
  `Blocked` dependent with an outstanding exchange falls under. The
  stuck-dependency struggle signal (`query.rs:2535-2560`) already flags such a
  dependent once it has been idle past `dependency_stall_millis`, because its
  edge has no outcome and its registration is not settled.
- **The settled-refusal path** (`task.rs:12391-12420`) stays: it is still how
  a forged registration resolves the edge. Its comment is narrowed to that.
- **Texts corrected:** the doc on `AGENT_TASK_MAX_DEPENDENTS`
  (`task.rs:260-263`); the classifier comment (`task.rs:12836-12846`); the
  settled-refusal comment (`task.rs:12392-12401`); the choreography module's
  list, whose "Forged sender or dependents ceiling" line (`choreography.rs:699-702`)
  is wrong today as well (it says the dependent stays `Blocked`); and the test
  doc at `crates/rakka-agent/tests/dependency_registry.rs:574-577`.
- **Tests** (in `crates/rakka-agent/tests/dependency_registry.rs`):
  - The existing `a_registration_refused_at_the_ceiling_resolves_the_dependents_edge`
    becomes the outstanding case: the 33rd stays `Blocked`, its edge has no
    outcome, its registration is not settled, it owes one exchange, and no
    `DependentRegistrationRefused` row is written.
  - New: the 33rd through the upstream's completion, with the 32nd as the
    contrast. Before: the 32nd `Blocked` and registered, the 33rd `Blocked`
    and owing its registration. After the upstream completes and both settle:
    both edges `Completed`, both dependents able to go on.
  - New: an upstream that fails gives the 33rd a real `Failed`, and the default
    policy cancels it then, not before.
- **Docs.** `CHANGELOG.md`: a **Behaviour change** entry under Fixed.
  `docs/rakka-compatibility.md`: the same note beside the `task-state-too-large`
  one (`:114`), and the `:115` rule's examples gain the ceiling.

## Rolling upgrade (my call)

During a rolling upgrade, an upstream on an older build still records a
ceiling refusal as final in its exchange journal. If a newer dependent's
registration reaches it there, that dependent keeps re-driving and is answered
from the journal with the same refusal, even after the upstream ends: it stays
`Blocked`, and the stuck-dependency signal flags it. The journal keeps only its
newest entries, but an ended upstream receives few, so the record can stay. I
document this window instead of changing the choreography host. The alternative,
a host that does not replay a refusal its own build would not record, is
general and closes the window for `task-state-too-large` too, but changes every
exchange kind's replay path; it is left for a separate issue if wanted.

Nothing stored changes shape, and no error code, metric or history kind is
added or removed.

## Left to the builder

Exact wording of the corrected texts; how the tests build 33 dependents (the
existing ceiling test's fixture is the model, as is
`a_too_large_registration_refusal_stays_outstanding`).
