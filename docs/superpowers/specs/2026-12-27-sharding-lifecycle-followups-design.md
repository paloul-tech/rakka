# Sharding lifecycle follow-ups: idle timers for replayed entities, prompt remote ask failures, no false dead letters (#288)

Short design. Issue: #288, filed 2026-12-23 from a triage of review notes on
#112/#111. Owner, 2026-12-27: "your pick, fail promptly. go". Main at `854a6cfa`.
The files the issue cites have not changed since it was filed (`bafa40b2`).

## Why

Three defects in `rakka-sharding`, each reproduced through the public API:

- **(a)** `LocalEntityRoute::activate_slot` arms the idle timer only through
  `note_delivery`, and only when it drained held messages. An incarnation started
  with no message has no timer until its first message. That covers a remembered
  entity started by replay, and one respawned only because a replay arrived during
  its stop. With idle passivation and remembered entities both on, a replayed
  entity that gets no message stays resident until its shard leaves the node.
  `docs/rakka-akka-parity-phase-4-cluster-sharding.md` says "Idle passivation arms
  one timer task per active entity".
- **(b)** After the owner accepts a remote ask, `RemoteEntityAskInbound`'s reply
  task sends a reply only if the entity answered and the reply encoded. When the
  entity drops its `ReplyTo` (it stopped with the ask queued, panicked, or chose
  not to answer), or the owner has no codec for the reply, it sends nothing, and
  the asker waits out its whole timeout. The same dropped reply on a local ask
  fails at once with `ReplyDropped`.
- **(c)** Core `ActorRef::tell` publishes a dead letter before it returns
  `TellError::Full` or `TellError::Closed`. The route then keeps the message: a
  full mailbox hands it back to the caller, and a mailbox that closed in the race
  with a self-stop holds it for the next incarnation. The dead-letter stream
  reports a loss that did not happen.

## Goals

1. **Every incarnation the route registers as active has an idle timer** when
   idle passivation is configured. `activate_slot` arms it whether or not it
   drained held messages. A replayed entity, and one respawned for a replay
   during its stop, passivate after the timeout with no message.
2. **A remote ask the owner accepted fails promptly when no reply can be sent.**
   The reply task sends the same failure reply the owner already sends for a
   refusal before accepting. The asker sees
   `RemoteRequestError::Rejected { code, message }` with one of two new stable
   codes:
   - `remote-ask-reply-dropped`: the entity dropped the reply handle without
     answering.
   - `remote-ask-reply-encode`: the owner could not encode the reply.

   Both are public constants in `rakka-sharding`
   (`REMOTE_ASK_REPLY_DROPPED_CODE`, `REMOTE_ASK_REPLY_ENCODE_CODE`). The owner
   logs a warning with the code, entity type, shard id and requester node, as the
   existing "remote ask rejected" warning does, and never the entity id or
   request id.
3. **A message the route hands back or keeps is not published as a dead letter.**
   `rakka-core` gains `ActorRef::offer`. It is `tell` without the dead letter: a
   refused message comes back in `TellError`, and the caller decides whether it
   was lost. `tell` becomes `offer` plus the dead letter. The route uses `offer`
   wherever it hands the refused message back or holds it: `deliver_locked` and
   `activate_and_deliver`. `activate_slot` keeps `tell` when it drains held
   messages into a new incarnation, because a refusal there drops them.
4. **A test calls `passivate_entity_id` from inside an entity's `handle`.**

## Non-goals

- No change to the self-stop residual. Messages queued behind an
  `ActorAction::Stop` are still dead-lettered with their `ReplyTo`; a remote ask
  among them now fails promptly under goal 2.
- No change to how an asker treats a reply for a request it no longer waits on.
  A failure reply that arrives after the asker timed out is handled like a late
  reply today.
- The asker's error type is unchanged; the new codes travel in the existing
  `Rejected` variant.

## Approaches

- **(b), fail promptly (owner's pick)**, as above. The alternative was to leave
  the wait and document it.
- **(c), a new core method versus filtering in the route.** The route cannot
  un-publish a dead letter, and `tell` is used by every actor caller. A sibling
  method that returns the refused message without publishing keeps `tell`'s
  behaviour for everyone else. Exposing a flag on `tell` was rejected, because it
  would change a signature every caller uses.

## Compatibility

- New public API: `ActorRef::offer`, and the two code constants.
- **Behaviour change:** a remote asker whose accepted ask gets no reply now sees
  `Rejected` with a new code instead of `Timeout`. An asker on an older binary
  that knows failure replies reports the unfamiliar code. One that predates them
  reports a decode failure, as the compatibility doc already describes for
  rejections.
- **Behaviour change:** fewer dead letters. A sharded message refused for a full
  mailbox and handed back, or held across a self-stop, no longer appears on
  `subscribe_dead_letters`.
- **Behaviour change:** with idle passivation on, replayed remembered entities
  passivate after the timeout. Passivation does not forget a remembered entity
  (only an explicit forget does), so it is replayed again on the next shard
  acquisition.

## Proofs

- (a) A route test: an entity started by `activate_entity` (the replay entry
  point) with a 50 ms idle timeout is gone within a second, having had no
  message. A route test: an entity respawned for a replay during its stop enters
  its stop again with no message. A facade test: a remembered entity replayed on
  registration, with `with_idle_passivation`, goes from one local entity to none.
- (b) Two networked tests over loopback TCP, with the ask timeout at 5 s: an
  entity that drops the reply, and an owner with no codec for the reply. Each
  asker gets `Rejected` with its code well within the timeout, and the
  connection stays open.
- (c) A route test: the third `tell` to an entity with mailbox capacity 1, busy
  and with one queued, is refused `MailboxFull` with its message, and no dead
  letter is published. A stress test: an entity that stops itself, with rounds
  of one stop and 100 messages on a multi-threaded runtime; handled plus
  dead-lettered equals accepted. A core test: `offer` refuses a full and a
  closed mailbox with no dead letter, and `tell` still publishes one.
- Goal 4: a facade test whose entity calls `passivate_entity_id` on itself from
  `handle`. The call answers `true` within a second, and the next ask starts a
  new incarnation.

## Docs

- `docs/rakka-akka-parity-phase-4-cluster-sharding.md`: the idle-timer sentence
  (now true), the remote-ask paragraph (the two new codes), and the dead-letter
  note.
- `docs/rakka-compatibility.md`: the carried-code list gains the two codes.
- `CHANGELOG.md`: entries for each behaviour change, and `ActorRef::offer` under
  Added.

## As built (2026-12-27)

Where the branch departs from the design above, and why:

- **The second non-goal was reversed.** Measured on loopback, a late reply
  closed the owner-to-asker connection, and the owner's next envelope to that
  asker was lost every time. Failing promptly adds late replies, since a reply
  handle dropped after the asker's timeout now sends one. A separate commit
  makes the asker's `RemoteRequestRegistry` drop a reply nobody waits for: the
  request timed out, was already answered, or its waiter's future was dropped.
  `complete_reply` still reports it. The commit can be dropped on its own.
- **`remote-ask-reply-dropped` does not mean the ask entered a mailbox.** A
  handoff whose buffer cannot deliver an ask drops its reply handle too.
  `rakka-a2a`'s router keeps that code retryable, as it treated the timeout the
  code replaced. `remote-ask-reply-encode` is final.
- **The region warns when its flush drops a buffered message.** Before, the
  route's `tell` published a dead letter for that message. With `offer` it
  would have vanished without a trace.
- **The race proof asserts handled + dead-lettered ≤ accepted, not =.** Two
  older paths drop an accepted message without a dead letter each, and both are
  outside this design: the held drain into a next incarnation that stops itself
  part-way, and core's stop drain, which uses `try_recv` after `close()`.
