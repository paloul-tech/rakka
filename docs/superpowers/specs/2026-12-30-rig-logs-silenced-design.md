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

- `rig/quiet.rs`: `quietly(call)` runs a future with no subscriber
  (`Dispatch::none()`), and keeps the one that was current in a task-local.
  `Loud` gives it back to what must still log.
- `RigModelAdapter::call` runs rig's completion under `quietly`.
  `RigProviderAdapter` goes through it, so both are covered. The future is boxed:
  the scope would otherwise keep a second copy of rig's whole future on the stack
  (the rule from issue #162).
- `RigMeteredBackend` runs its inner client under `Loud`: building the request,
  the response, and the body, for all three kinds of request.
- **When no subscriber was ever set, the call runs as it is.** `tracing` then
  hands its lines to the `log` crate if that feature is on, and stops for the
  whole process as soon as any subscriber is set, even for one call. Turning
  rig's lines off would silence the application. The two targets are documented.
- `Dispatch::none()` rather than a filter of our own: every subscriber made is
  registered with every log statement in the process, which one per call would
  pile up.

## What still reaches a log

- Rig's lines in a process with only a `log` logger.
- Rig's lines in an application that calls rig itself.
- What `rmcp` logs (issue #367).

## Proofs

1. For every wired provider, a call that succeeds leaves no prompt, answer or
   line of rig's at `TRACE`, and a line after the calls still arrives.
2. So does Gemini's answer that rig cannot read, the one logged at `ERROR`.
3. An HTTP client's lines all arrive, in the caller's span, under both adapters
   and for all three kinds of request.
4. With no subscriber in the process, a call sets none.

Each piece of the change was broken in turn, and a test failed each time.
