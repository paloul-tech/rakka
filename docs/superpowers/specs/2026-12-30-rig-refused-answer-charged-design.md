# An answer the rig library refuses is charged to its run (issue #360)

Date: 2026-12-30. Owner: option 1 with a public wrapper, on a local branch.
Branch `rig-refused-usage-360` off main `f113330f`. No plan document, as with
#357 and #358.

## The problem

Issue #358 charges a run for an answer Rakka refuses. Rig refuses some answers
before Rakka's adapter sees them, and its error has no place for a usage, so
those are billed and charged as 0 tokens. The common one is a model that spends
its whole output limit thinking and writes nothing.

## Goals

- An answer rig refuses is charged what it says it billed, for every provider
  `RigProviderAdapter` wires, in the same numbers as an answer rig takes.
- A deployment that calls rig itself, as rakka.host does, can do the same.
- Nothing of the response but its token counts leaves the call.

**Not goals:** a cost (the Rig adapters have never reported one), a streamed
answer (the adapters stream none), and a newer rig.

## Approaches

- **Read the usage beside rig (the owner's pick).** The HTTP backend is ours to
  wrap. It covers every wired provider now, and keeps one more copy of a
  response in memory while its call lasts.
- **Upgrade rig.** From about 0.42 rig takes an empty answer, usage and all, and
  #358 charges it. Some refusals remain, 0.43 and later need Rust 1.95 where
  Rakka supports 1.88, and rakka.host must move at the same time.
- **Ask rig to put the usage on its error.** It would arrive only with that
  upgrade.

## The design

- `rakka_agent::rig::RigMeteredBackend<H>` wraps any rig HTTP backend. It keeps
  the body of the last successful response, and forgets it when another request
  is sent. Clones share it, because rig clones its backend; so it is for one
  call.
- `billed_usage(&AgentModelProviderKind)` reads the token counts from that body
  as rig's own `Usage`, or `None` when it holds none. It decodes the counts with
  rig's public usage types and nothing else of the response, so an answer whose
  tool arguments were cut off is read too. The arithmetic saturates: a count that
  makes no sense must not panic.
- `RigProviderAdapter` wraps its backend for each call. When the call fails, it
  asks for the usage and attaches it with `AgentModelError::billed`. For an
  answer the adapter itself refused, that is the same usage again. The rest of
  the path is #358's.
- The body is never logged, returned or stored. `Debug` says only whether one is
  held.
- `RigModelAdapter` alone cannot do this: it is given a model, not a backend. A
  deployment that uses it can build its model over a `RigMeteredBackend`.

## What is still not charged

- A response cut off in transit, and one that states no usage.
- A `RigModelAdapter` over a model of the deployment's own, unless it does the
  above.

## Proofs

1. For each wired provider, an answer rig refuses bills what the same usage
   bills on an answer it takes.
2. So do tool arguments cut off by the output limit, a Gemini answer with no
   candidate, and an answer over the real `reqwest` backend.
3. No usage is claimed for a body that states none, one cut off, a refused
   request, or a call that sent nothing. Counts that make no sense do not panic.
4. The wrapper changes no request and no response, holds only the last answer,
   and does not print it.
5. Through the production dispatcher, the run and its task's ledger are charged.

Each piece of the change was broken in turn, and a test failed each time.
