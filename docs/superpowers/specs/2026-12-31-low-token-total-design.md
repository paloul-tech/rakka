# A token total below its own parts (issue #365)

Date: 2026-12-31. Owner: option 1, with the backstop, on a local branch.
Branch `token-total-365` off main `52a6f896`. No plan document, as with #360.

## The problem

In the shape of OpenAI's Chat Completions, rig 0.37 takes an answer's output as
`total_tokens - prompt_tokens`, unsigned and unchecked. With 10 in the prompt, 5
in the answer and a total of 0:

- a release build charges the run about 2^64 tokens, which ends a task with a
  token limit for good;
- a build with overflow checks panics inside the call. The panic goes through the
  dispatcher, and the run is left `WaitingForEffect`.

It covers OpenAI, Azure OpenAI, OpenRouter and custom endpoints. No provider is
known to send such a total. A gateway that fills it with 0 would.

## Goals

- Such an answer is charged its prompt and its completion, in every build.
- Every other response reaches rig byte for byte as it came.

**Not goals:** a streamed answer (the adapters stream none), and a total that is
wrong in another way.

## Approaches

- **Correct the total before rig reads it (the owner's pick).** The HTTP backend
  is already ours (#360). It stops the panic without a new rig.
- **Charge accepted answers from Rakka's own reading.** It changes no response,
  and the panic stays.
- **Catch the impossible number afterwards.** The smallest. Rig's usage has no
  count of the completion, so it charges the prompt alone, and the panic stays. It
  is built too, as a backstop.
- **Upgrade rig.** From 0.42 it saturates, and 0.42 builds on Rust 1.88, which
  Rakka supports; 0.43 and later do not. That was found after the owner had
  picked. It is a much larger change: an exact pin whose every move is an adapter
  and serialized-run review, and rakka.host has to move with it.

## The design

- `RigMeteredBackend` decodes `usage.prompt_tokens`, `completion_tokens` and
  `total_tokens` of each successful response. A total below the sum of the other
  two is replaced by that sum. A completion that is absent or unreadable counts as
  0, because rig accepts such an answer. One too large to add to the prompt counts
  as 0 too, because it says nothing against a total that may be right.
- **Below the sum, not only below the prompt.** A total equal to the prompt goes
  through rig's subtraction as an output of 0, which is the same mistake made
  smaller. A total above the sum can be right, since some providers count thinking
  there alone, and is left.
- **Only the digits change.** The body is not decoded and written back: that would
  lose a number JSON allows and a `Value` cannot hold, and reorder keys. A small
  walk over an object's members, on `serde_json`'s own reading of one value, gives
  the number's place.
- **Not `serde_json`'s `RawValue`.** It gives the place too, and the first version
  used it. Its feature is turned on for a whole build, where it changes how every
  other `Value` is read.
- The wrapper does not know its provider, so it goes by the field names. The other
  providers' names differ.
- The corrected body is the one the wrapper keeps, so `billed_usage` and an
  accepted answer agree.
- `agent_model_usage` recognises rig's result by its exact value, the wrapped
  difference, and then charges the prompt. It covers a `RigModelAdapter` over a
  model of the deployment's own, in a build without overflow checks.

## What is still wrong

- A deployment that calls rig without the wrapper: the prompt alone is charged,
  and a build with overflow checks panics.
- A run or a task that was already charged such a number.
