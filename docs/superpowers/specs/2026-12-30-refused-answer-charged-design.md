# A refused model answer is charged to its run (issue #358)

Date: 2026-12-30. Owner: option 1, on a local branch. Branch
`refused-answer-usage-358` off main `b2f25f08`. No plan document, as with #308
and #357.

## The problem

A provider bills an answer whether or not Rakka takes it. A turn's usage
travels on the turn, and a refused answer never becomes one, so its run was
charged 0 tokens and a cost of 0. Three places refuse an answer:

- the provider adapter, when it cannot map the answer (most invalid answers);
- the dispatcher, when the turn breaks a bound;
- the guardrail review.

## Goals

- A refused answer is charged once, to the run and to its task's ledger.
- No order for an upgrade, and no change to stored records.
- An adapter that asks its provider several times inside one call can report
  the total. rakka.host's does, and drops it today for want of a place.

**Not goals:** charging every try of a call Rakka itself retries, correcting
runs that have ended, and charging a goal evaluation's own model calls.

## Approaches

- **The failure carries the usage (the owner's pick).** It covers what the
  default of one try can lose. With several tries, only the last is charged.
- **Every refused try is reported to the run.** It counts them all, and needs a
  command an older replica cannot read and one more stored write per try.
- **A running total on the outbox row.** It counts them all, and puts model
  costs in `rakka-workflow`, which knows nothing of models.

The second can be added later without undoing the first.

## The design

- `AgentModelError::Billed` wraps the failure with what the call billed. Its
  code and text are the wrapped error's, so what is recorded does not change. A
  wrapper, because a usage field on each variant would break every literal.
- `AgentRunEffectOutcome::Failed` and `::Exhausted` gain an optional `usage`,
  left out of the encoding when unset, as `reason` is.
- The dispatcher keeps the usage beside the call's result, from the turn or
  from the error, before anything can refuse the turn. It sets it on a failed
  outcome, on a spent budget's, and on the try's span.
  `AgentDispatchError::Invocation` does not change: tools and hosts build it.
- The run charges it where it records a model call's failure, before the
  wind-down can end the run. A generation takes one failure, so it is charged
  once, and a second report of it is refused as it always was.

## Proofs

1. Each refusal above charges the answer once, to the run and its task's
   ledger. A transform that lowers the usage is refused, and the run is charged
   what the provider reported.
2. Every refusal the Rig adapter makes of an answer says what it billed, and a
   call refused before the provider is asked says nothing.
3. Two tries charge the last. A second try that is taken charges its turn. Each
   try's span has its usage.
4. A worker lost after telling the run, and a failure told twice, charge once.
5. Two workers make one call. The one that tells the run charges its own.
6. A cancelled run is charged for the refused answer it waited for.
7. A failure without a usage encodes to the same bytes as before.

Each piece of the change was broken in turn, and a test failed each time.
