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

- An answer rig refuses is charged what its provider bills for it, for every
  provider `RigProviderAdapter` wires, in the same numbers as an answer rig
  takes.
- A deployment that calls rig itself, as rakka.host does, can do the same.
- Nothing of the response but its token counts leaves the call.

**Not goals:** a cost (the Rig adapters have never reported one), a streamed
answer (the adapters stream none), and a newer rig.

## Approaches

- **Read the usage beside rig (the owner's pick).** The HTTP backend is ours to
  wrap. It covers every wired provider now, and keeps one more copy of a
  response in memory while its call lasts.
- **Upgrade rig.** From about 0.42 rig takes some empty answers, usage and all,
  and #358 charges those. It still refuses others, Anthropic's and Gemini's
  among them. 0.43 and later need Rust 1.95 where Rakka supports 1.88, and
  rakka.host must move at the same time.
- **Ask rig to put the usage on its error.** It would arrive only with that
  upgrade.

## The design

- `rakka_agent::rig::RigMeteredBackend<H>` wraps any rig HTTP backend. It keeps
  the body of the last successful response, and forgets it when another request
  is sent. Clones share it, because rig clones its backend; so it is for one
  call.
- `billed_usage(&AgentModelProviderKind)` reads the token counts from that body
  as rig's own `Usage`, or `None` when it states none. It decodes the counts and
  the few fields the rules below need, and skips the rest, so a text or a field
  rig cannot read does not hide them. The arithmetic saturates: a count that makes
  no sense must not panic.
- A response states tokens for an answer the provider does not bill too. The
  rules Anthropic, Google and OpenRouter publish are applied, and an answer they
  do not bill reads as all zeros, which is not `None`. What no rule names is
  charged as stated.
- `RigProviderAdapter` wraps its backend for each call. When the call fails, it
  asks for the usage and attaches it with `AgentModelError::billed`, also in
  place of the one the adapter set for an answer it refused itself. The rest of
  the path is #358's.
- `agent_model_usage`, the conversion the adapter always made, is public. Without
  it an application would charge the input and output alone and miss thinking and
  cached tokens.
- The wrapper never logs, returns or stores the body. `Debug` says only whether
  one is held.
- `RigModelAdapter` alone cannot do this: it is given a model, not a backend. A
  deployment that uses it can build its model over a `RigMeteredBackend`.

## What is still wrong or not charged

- A response cut off in transit, and one that states no usage.
- A `RigModelAdapter` over a model of the deployment's own, unless it does the
  above.
- A provider's rule that changes after a release.
- With Anthropic's server-side fallback, every attempt but the last. Rakka's
  adapter never turns it on.
- An answer that becomes a turn is charged as stated, as before, whatever its
  provider bills.

## Proofs

1. For each wired provider, an answer rig refuses bills what the same usage
   bills on an answer it takes.
2. So do tool arguments cut off by the output limit, an answer with a field rig
   cannot read, and an answer over the real `reqwest` backend.
3. Each published rule is held case by case, for an answer rig refuses and for
   one the adapter does.
4. No usage is claimed for a body that states none, one cut off, a rejected
   request, or a call that sent nothing. Counts that make no sense do not panic.
5. The wrapper changes no request and no response, holds only the last answer,
   and does not print it.
6. Through the production dispatcher, the run and its task's ledger are charged.

Each piece of the change was broken in turn, and a test failed each time.
