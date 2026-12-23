# An event-sourced actor's stash works, and unhandled() is visible (issue #287)

Status: approved by the owner on 2026-12-23. The owner picked "make it work"
and handed the how to me; every design call below is mine unless marked. After
the builder check the owner put `DurableEffect::unhandled()` in scope.

## Why

`EventSourcedEffect` offers `stash()`, `unstash_all()` and `unhandled()`, public
through the `rakka` facade, modelled on Akka's `Effect.stash`,
`Effect.unstashAll` and `Effect.unhandled`. The runtime throws all three away:
`apply_effect` destructures the directives into `_stash` and `_unhandled`
(`crates/rakka-persistence/src/event_sourced.rs:665`), and nothing else reads
them.

- `stash()` loses the command. The handler took it by value and the effect
  carries nothing, so the runtime has nothing to keep. A command carrying a
  `ReplyTo` is dropped with it, and the asker gets `AskError::ReplyDropped`
  straight away.
- `unstash_all()` has nothing to re-deliver.
- `unhandled()` behaves exactly as `none()`: no dead letter, no signal, no log.
- The durable-state twin, `DurableEffect::unhandled()`, is inert the same way:
  `DurableActorRuntime::apply_effect` treats `DurableStateChange::Unhandled` as
  `None` (`crates/rakka-persistence/src/actor.rs:338`). The issue does not name it.

Two corrections to the issue, checked on `main` at `01d8ffcd`:

- The behaviour builder reaches `stash()` too. `EventSourcedBehavior`'s command
  handlers return the same `EventSourcedEffect`, and the behaviour runs on the
  same `EventSourcedActorRuntime` (`behavior.rs:217`, `:205`).
- The asker of a stashed command is not left waiting: dropping its `ReplyTo`
  answers it `ReplyDropped`.

Who it reaches: users of `EventSourcedActor` and `EventSourcedBehavior`. No code
in this repository or in rakka.host returns any of the three.

## Goals

1. A stashed command is kept by the runtime and handled again, in order, when a
   later effect unstashes.
2. The stash is bounded, and what happens at the bound, on stop and on restart is
   stated and tested.
3. `unhandled()` does something an operator can see, on both effects:
   `EventSourcedEffect` and `DurableEffect` (owner's ruling).
4. No command the stash takes is lost without a trace: each one is either handled
   again or reported as a dead letter.

## Non-goals

- A stash for plain `Actor`s in rakka-core (the audit's separate "Stash: none in
  rakka-core" row).
- An internal stash while persisting. A command handler here persists inside its
  own `handle` call, so the actor takes no new message until the effect has
  committed; Akka needs that internal stash and rakka does not.
- A stash for `DurableActor` / `DurableStateBehavior`. `DurableEffect` offers no
  stash today. Its `unhandled()` is in scope (Goal 3).
- Keeping stashed commands across a stop or a restart. They are not durable.
- Simulating the stash in `EventSourcedBehaviorTestKit` (see the testkit part).

## Anti-goals

- A call site that compiles today and keeps losing commands. `stash()` changes
  shape on purpose, so every existing caller fails to compile and is looked at.
- A pass of re-deliveries that never ends.
- A silent drop anywhere: at the bound, on stop, on restart.

## Constraints

- `handle_command` takes the command by value, and `Message` does not require
  `Clone` (`crates/rakka-core/src/actor.rs:31`), so the runtime cannot keep a
  copy. The handler must hand the command back.
- `EventSourcedEffect<E>` is generic over the event type only. Making it generic
  over the command too would change every handler signature, the behaviour
  builder's closures and the testkit.
- The behaviour builder's handlers are `Fn(&S, C) -> EventSourcedEffect<E>`: they
  have no context, so a stash on `EventSourcedActorContext` would not reach them.
- A restart replaces the actor with `*actor = factory()` and runs no hook on the
  old instance (`actor.rs:1499`, `:1516`); a stop drops the instance when the run
  loop ends. Both drop the runtime, and only a `Drop` sees both.
- Dead letters are published only from inside rakka-core today
  (`ActorRef::publish_dead_letter` is private; `ActorSystem::dead_letters()` is
  `pub(crate)`).

## Approaches

How the handler hands the command back:

- **A. The effect carries it, type-erased (picked).** `EventSourcedEffect::stash(command)`
  boxes the command as `Box<dyn Any + Send>`; the runtime downcasts it to the
  actor's command type. It reaches both `EventSourcedActor` and the behaviour
  builder with no signature change beyond `stash`'s own. A value of the wrong type
  is caught when the effect is applied, not at compile time.
- **B. A stash on the context.** `EventSourcedActorContext::stash(command)` is
  typed, but the behaviour builder's handlers have no context, so builder users
  would get no stash, or the builder would need new handler shapes.
- **C. The runtime clones the command before handing it over.** Needs
  `Command: Clone` on every event-sourced actor, which a `ReplyTo` does not
  satisfy.

## Design

### The effect API (`rakka-persistence`)

- `EventSourcedEffect::stash<C: Message>(command: C) -> Self` replaces the
  zero-argument `stash()`. The effect holds the command and reports
  `StashDirective::Stash`. **Source-breaking**, deliberately.
- `EventSourcedEffect::unstash_all()` is unchanged.
- New: `EventSourcedEffect::then_unstash_all(self) -> Self`, Akka's
  `thenUnstashAll`, so one effect can persist the event that opens the gate and
  release the stash: `persist(Unlocked).then_unstash_all()`.
- `unhandled()`, `stash_directive()` and `is_unhandled()` keep their shapes.
- `then_reply`, `then_run`, `then_snapshot` and `and_stop` chain onto a stash or
  unstash effect as onto any other.
- New: `EventSourcedEffect::take_stashed_command<C: Message>(&mut self) ->
  DurableResult<Option<C>>`, for the testkit and anyone driving effects by hand.
  A held value of another type answers the same error the runtime does.
- `into_test_parts` and `EventSourcedEffectParts` keep their six-part shape. A
  command still held by the effect is dropped by `into_test_parts`; its doc says
  to take it first.

### Refusals

A refused effect fails the command, as a handler error does today: the actor
fails and supervision decides. Nothing in it is persisted, and none of its side
effects run. Two new `DurableError` variants, each with a stable code:

- The effect holds a value that is not the actor's command type:
  `stash-command-type`.
- One effect both stashes and unstashes (`stash(c).then_unstash_all()`):
  `stash-conflict`. Allowing it would let a pass re-deliver a command that
  re-stashes itself and extends the pass, for ever.

The checks run before anything is persisted.

### Order within an effect

As today: persist events, snapshot and retention, update the state, run side
effects. Then the new steps:

1. `unhandled`: publish the `Unhandled` dead letter.
2. `Stash`: put the command at the back of the stash, or drop it at the bound.
3. Stop requested: stop. The stash is discarded (below); no pass runs.
4. `UnstashAll`: run a pass (below), then go back to the mailbox.

### The stash

- One per runtime instance: a FIFO of the actor's command type.
- Capacity: `EventSourcedActor::stash_capacity(&self) -> usize`, a new trait
  method defaulting to the new `DEFAULT_EVENT_SOURCED_STASH_CAPACITY`, which is
  `DEFAULT_MAILBOX_CAPACITY` (1024). `EventSourcedBehavior::with_stash_capacity`
  and `EventSourcedBehaviorBuilder::with_stash_capacity` set it for the builder.
  Read once when the runtime is built. 0 means every stash is dropped at the
  bound.
- **At the bound** the command being stashed is dropped (its `ReplyTo` with it,
  so an asker gets `ReplyDropped`) and a `StashFull` dead letter is published.
  The actor carries on. This is Akka's default overflow strategy ("drop"). Failing
  the actor instead would discard the whole stash on restart to report one
  command.

### The pass

Unstashing re-delivers stashed commands inside the same `handle` call, so they are
handled before the actor takes its next mailbox message, as Akka's unstash puts
them ahead of the mailbox.

- The pass owes every command in the stash when it starts. It takes them from the
  front, oldest first, and hands each to `handle_command` with the current state,
  then applies its effect as for any command.
- A command it re-delivers may stash again (the same command or another value of
  the command type). That goes to the back, behind the commands the pass still
  owes, and is not re-delivered by this pass unless the pass is extended.
- A re-delivered command whose effect unstashes extends the pass to everything
  then in the stash. That is how a command stashed early in the pass is reached
  when a later one opens the gate again.
- It ends. Each re-delivery takes one command off the stash and puts at most one
  back, so the stash never grows during a pass, and only an effect that puts
  nothing back can extend it. With n commands at the start there are at most n
  extensions, each owing at most n.
- A re-stash during a pass never meets the bound, since the command left the stash
  first.
- A re-delivered command whose effect stops the actor ends the pass and stops; the
  rest of the stash is discarded.
- A re-delivered command that fails (an error or a panic) fails the actor as any
  command does. Under `Resume` the runtime survives with the commands the pass had
  not reached still stashed, in order, until the next unstash. Under a restart or
  stop they are discarded.

### Discarded on stop and restart

The stash belongs to the runtime instance, and both a stop and a restart drop it.
When the runtime is dropped, every command still stashed is dropped (an asker
gets `ReplyDropped`) and publishes a `StashDiscarded` dead letter. This covers
`and_stop()`, `stop()`, an external stop, passivation, system shutdown,
supervision's `Stop`, `Escalate`, `Restart` and `RestartWithBackoff`, and a panic
that leads to any of them. Akka also discards the stash on stop and restart.

### Unhandled

`EventSourcedEffect::unhandled()` and `DurableEffect::unhandled()` each publish
a dead letter with reason `Unhandled` for the actor's path and command type,
after the effect's side effects run, as step 1 above. Nothing is persisted. The
command itself was already consumed by the handler. Akka publishes an
`UnhandledMessage` to its event stream; rakka's dead-letter channel is its only
system-wide stream of this kind.

The durable-state runtime (`DurableActorRuntime`, which also runs
`DurableStateBehavior`) takes the system and its path from the context as the
event-sourced runtime does. It needs no `Drop`: it holds no stash.
`DurableStateBehaviorTestKit` is unchanged; it already reports
`DurableStateChange::Unhandled`.

### Dead letters (`rakka-core`)

- `DeadLetterReason` gains `Unhandled`, `StashFull` and `StashDiscarded`
  (kebab-case on the wire: `unhandled`, `stash-full`, `stash-discarded`). It is
  not `#[non_exhaustive]`, so a `match` naming every variant is
  **source-breaking**.
- `DeadLetter`'s doc widens from "an undeliverable local message" to a local
  message its recipient did not handle.
- New: `ActorSystem::publish_dead_letter(&self, dead_letter: DeadLetter)`, so the
  persistence runtime can publish from `handle` and from `Drop`. The runtime keeps
  a clone of the system (an `Arc`) and its own path, taken from the context before
  it handles its first command.
- Each dead letter's `recipient` is the actor's path and its `message_type` is
  `std::any::type_name` of the command type, as the core's own.

### The testkit (`rakka-testkit`)

`EventSourcedBehaviorTestKit` evaluates a behaviour's handlers without an actor,
so it does not run passes. It keeps what a run stashes, so nothing is lost:

- `run_command` takes the held command (`take_stashed_command::<C>`) and keeps it
  in the kit, in order. A held value of another type returns the error.
- New: `stashed_commands(&self) -> &[C]` and `take_stashed(&mut self) -> Vec<C>`.
  A test re-runs them itself to model an unstash.
- `EventSourcedBehaviorTestOutcome` is unchanged: it reports the directive and the
  unhandled flag as today. To see a pass, run the behaviour on an actor over the
  in-memory journal.

## Tests

In `crates/rakka-persistence/tests/` (a new file for the stash), each against a
real actor over the in-memory journal, through `EventSourcedActor` and at least
the core cases through the behaviour builder:

- The issue's own sequence: Work 1, Lock, Work 2 (stashed), Unlock
  (`unstash_all`). Work 2 is handled after Unlock, while unlocked, before any
  later mailbox message, and its asker gets its reply.
- `persist(e).then_unstash_all()`: the re-delivered command sees the state after
  `e`.
- Order: three stashed commands come back oldest first.
- A command that re-stashes during a pass is not re-delivered by that pass; one
  stashed early in the pass is re-delivered when a later re-delivered command
  unstashes.
- At the bound: the next stash is dropped, its asker gets `ReplyDropped`, one
  `StashFull` dead letter; capacity 0 drops every stash.
- Stop with a non-empty stash: one `StashDiscarded` dead letter per command,
  askers get `ReplyDropped`. The same after a restart, and the restarted actor's
  stash is empty.
- A re-delivered command that stops the actor: the rest are discarded and
  reported.
- `Resume` after a re-delivered command fails: the rest stay stashed and come back
  on the next unstash.
- `unhandled()`: one `Unhandled` dead letter with the actor's path and command
  type; nothing persisted. The same for `DurableEffect::unhandled()` through a
  `DurableActor` and through `DurableStateBehavior`, in
  `crates/rakka-persistence/tests/durable_state.rs`.
- The two refusals: nothing is persisted, the actor fails, the codes are stable.
- The testkit keeps a stashed command and gives it back.

## Docs

- `CHANGELOG.md`: a fix entry, with the source-breaking `stash(command)`, the
  three `DeadLetterReason` variants, and the new items.
- `docs/rakka-akka-parity-migration-notes.md`: how stash, unstash and unhandled
  map from Akka, the bound, and stop/restart; one rule for `unhandled()` on both
  effects.
- The rustdoc of every item above states its rule.

## Left to the builder

- Whether the stash and its `Drop` live in a small type of their own or on the
  runtime.
- The exact error messages; the codes above are fixed.
- How the tests share fixtures. A restart test needs
  `spawn_event_sourced_actor_factory`: `EventSourcedBehavior::spawn` uses the
  single-use factory, which panics on restart.
