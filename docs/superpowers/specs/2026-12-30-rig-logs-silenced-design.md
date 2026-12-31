# Rig's own log lines are turned off during a call (issue #364)

Date: 2026-12-30. Owner: option 1, on a local branch. Branch `rig-logs-364` off
main `f5ffee09`. No plan document, as with #357, #358 and #360.

## The problem

Rakka keeps prompts and answers out of its logs, spans and errors. The `rig`
library under its model adapters logs them itself: at `ERROR` an answer from
Gemini it cannot read, at `DEBUG` every answer from OpenRouter, and at `TRACE`
everything. `ERROR` is on wherever anything is logged.

## Goals

- Nothing rig writes during a call reaches a deployment's `tracing` subscriber,
  at any level, for every provider and for a model of the application's own.
- A deployment's HTTP client logs as before, in the span the call was made in.
- Logging anywhere else in the process does not change.

**Not goals:** a newer rig, and what `rmcp` logs (issue #367), which works in
tasks of its own that this cannot reach.

## Approaches

- **Turn rig's lines off for each call (the owner's pick).** Nothing leaks by
  default. Rig's spans go too, and Rakka has its own for the same call.
- **Document the two log targets.** No code, but every deployment has to know
  and act, and the default stays a leak.
- **A change in rig.** It helps only after an upgrade, and 0.42 logs answers it
  cannot read at `ERROR` for more providers than 0.37 does.

## The design

- `rig/quiet.rs`: `quietly(call)` runs a future under a subscriber that wants
  nothing, and keeps the one that was current in a task-local. `Loud` gives it
  back to what must still log. A call inside a call gives back the outermost
  one, and a subscriber the model set for its own work stands.
- `RigModelAdapter::call` runs rig's completion under `quietly`.
  `RigProviderAdapter` goes through it, so both are covered. The future is boxed:
  the scope would otherwise keep a second copy of rig's whole future on the stack
  (the rule from issue #162).
- `RigMeteredBackend` runs its inner client under `Loud`: building the request,
  the response, and the body, for all three kinds of request. The client's
  futures and streams are **dropped** under it too. That is when a span in them
  closes, and a span closes its parent through the current subscriber: under the
  silent one the caller's span would stay open for good, and never be exported.
- **When no subscriber was ever set, the call runs as it is.** `tracing` then
  hands its lines to the `log` crate if that feature is on, and stops for the
  whole process as soon as any subscriber is set, even for one call. Turning
  rig's lines off would silence the application. The filter is documented.
- **One silent subscriber for the process, not `Dispatch::none()`.** A process
  with one subscriber settles whether a log statement is on when it is first
  reached, by asking the subscriber current there, and keeps the answer. Reached
  first in a call under `Dispatch::none()`, a statement was off everywhere from
  then on: the review of the first build found that. A subscriber `tracing` knows
  about makes it ask all of them. It is made once, as each is asked about every
  statement. The cost is that a statement that is on is asked about each time it
  is reached.

## What is still wrong

- An HTTP client that leaves its span in a response's extensions keeps the
  caller's span open, because rig drops those during the call. Taking them out
  would change the response a model sees. No client we know of does this.

## What still reaches a log

- Rig's lines in a process with only a `log` logger.
- Rig's lines in an application that calls rig itself.
- What `rmcp` logs (issue #367).

## Proofs

1. For every wired provider, a call that succeeds leaves no prompt, answer or
   line of rig's at `TRACE`, and a line after the calls still arrives.
2. So does Gemini's answer that rig cannot read, the one logged at `ERROR`.
3. An HTTP client's lines all arrive, in the caller's span, under both adapters,
   for all three kinds of request, and in a call made inside another.
4. Every span closes, the caller's included, also when a call is dropped at any
   point, or a request or a body is dropped unread. The one exception is above.
5. A line first reached during a call is logged after it, and rig called by the
   application itself logs as before. That also shows the log would hear a leak.
6. With no subscriber in the process, a call sets none. With one, calls leave its
   level as it was, so a line below it still costs nothing.
7. A subscriber a model sets for its own client is the one that client logs to.

Each piece of the change was broken in turn, and a test failed each time.
