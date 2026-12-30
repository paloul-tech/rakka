//! Supervision configuration for local actors.

use std::time::Duration;

/// Local actor supervision strategy: what happens when an actor fails on a message.
///
/// No strategy applies to a failure in `started` or `restarted`, or to a panic in the
/// actor's factory. That stops the actor with
/// [`TerminationReason::Failed`](crate::TerminationReason::Failed).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SupervisionStrategy {
    /// Keep the current actor state and continue with the next message.
    Resume,
    /// Replace the actor instance using its factory and continue.
    Restart,
    /// Stop the actor after a failure.
    Stop,
    /// Stop the actor and mark the failure as escalated: it terminates with
    /// [`TerminationReason::Escalated`](crate::TerminationReason::Escalated).
    ///
    /// The parent's own strategy is not applied to the failure. A parent that watches
    /// the actor finds the reason in its [`ActorTerminated`](crate::ActorTerminated)
    /// notice and decides what to do; a parent that does not watch it is not told.
    Escalate,
    /// Restart with exponential backoff and a finite restart budget.
    ///
    /// The delay and the budget cover the actor's whole life: a time without failures
    /// resets neither. While the actor waits to restart it handles nothing, so
    /// messages queue in its mailbox, and a stop takes effect after the restart. The
    /// failed instance is dropped after the delay, when the new one replaces it, so
    /// whatever it holds is held until then.
    RestartWithBackoff {
        /// Delay before the first restart. Each later restart doubles it, at most 16
        /// times.
        min_backoff: Duration,
        /// Longest delay before a restart.
        max_backoff: Duration,
        /// Most restarts the actor gets. The failure after the last one stops it with
        /// [`TerminationReason::Failed`](crate::TerminationReason::Failed).
        max_restarts: usize,
    },
}

/// Options used when spawning a local actor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActorOptions {
    /// Capacity of the actor's bounded mailbox.
    pub mailbox_capacity: usize,
    /// Supervision strategy used when the actor handler fails or panics.
    pub supervision: SupervisionStrategy,
    /// Dispatcher hint for future runtime integrations.
    pub dispatcher: DispatcherHint,
    /// Whether actor-level instrumentation should be enabled.
    pub instrumentation: bool,
    /// Whether this actor is expected to run blocking work.
    pub blocking: bool,
}

impl ActorOptions {
    /// Creates options with a custom mailbox capacity.
    #[must_use]
    pub fn with_mailbox_capacity(mut self, mailbox_capacity: usize) -> Self {
        self.mailbox_capacity = mailbox_capacity;
        self
    }

    /// Creates options with a custom supervision strategy.
    #[must_use]
    pub fn with_supervision(mut self, supervision: SupervisionStrategy) -> Self {
        self.supervision = supervision;
        self
    }

    /// Creates options with a dispatcher hint.
    #[must_use]
    pub const fn with_dispatcher(mut self, dispatcher: DispatcherHint) -> Self {
        self.dispatcher = dispatcher;
        self
    }

    /// Creates options with instrumentation enabled or disabled.
    #[must_use]
    pub const fn with_instrumentation(mut self, instrumentation: bool) -> Self {
        self.instrumentation = instrumentation;
        self
    }

    /// Creates options with a blocking-work hint.
    #[must_use]
    pub const fn with_blocking_hint(mut self, blocking: bool) -> Self {
        self.blocking = blocking;
        self
    }
}

impl Default for ActorOptions {
    fn default() -> Self {
        Self {
            mailbox_capacity: crate::actor::DEFAULT_MAILBOX_CAPACITY,
            supervision: SupervisionStrategy::Stop,
            dispatcher: DispatcherHint::Default,
            instrumentation: true,
            blocking: false,
        }
    }
}

/// Dispatcher hint recorded on spawn options.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DispatcherHint {
    /// Use the actor system's default asynchronous dispatcher.
    Default,
    /// The actor may perform blocking work and should be isolated by future dispatchers.
    Blocking,
}

/// Akka-like spawn options alias.
pub type SpawnOptions = ActorOptions;

/// Akka-like actor props alias.
pub type ActorProps = ActorOptions;
