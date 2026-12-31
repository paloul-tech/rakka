//! Calls into rig with rig's own log lines turned off (issue #364).
//!
//! Rig 0.37 logs what a model was asked and what it answered: at `ERROR` an
//! answer from Gemini it cannot read, at `DEBUG` every answer from OpenRouter,
//! and at `TRACE` everything. Rakka keeps prompts and answers out of logs and
//! spans, so [`quietly`] runs a call with no `tracing` subscriber.
//!
//! Rig also runs the deployment's HTTP client, whose lines are not rig's. They
//! are let through again with [`Loud`].

use std::future::Future;

use tracing::dispatcher::{self, Dispatch};
use tracing::instrument::WithSubscriber;

tokio::task_local! {
    /// The subscriber that was current where [`quietly`] was called.
    static OUTSIDE: Dispatch;
}

/// Runs `call` with every log line and span in it dropped, but for what runs
/// under [`Loud`].
///
/// Where the process has never set a subscriber, `call` runs as it is. `tracing`
/// then hands its lines to the `log` crate if asked to, and stops for good once a
/// subscriber is set, even for one call: dropping rig's lines would drop all the
/// application's.
pub(super) async fn quietly<F: Future>(call: F) -> F::Output {
    if !dispatcher::has_been_set() {
        return call.await;
    }
    let outside = dispatcher::get_default(Dispatch::clone);
    OUTSIDE
        .scope(outside, call.with_subscriber(Dispatch::none()))
        .await
}

/// The way back to the log from inside [`quietly`]. Anywhere else it changes
/// nothing.
#[derive(Clone)]
pub(super) struct Loud(Option<Dispatch>);

impl Loud {
    /// What to log to from here, when the current call is a quiet one.
    pub(super) fn here() -> Self {
        Self(OUTSIDE.try_with(Dispatch::clone).ok())
    }

    /// Runs `work`, and lets what it logs through.
    pub(super) fn run<T>(&self, work: impl FnOnce() -> T) -> T {
        match &self.0 {
            Some(outside) => dispatcher::with_default(outside, work),
            None => work(),
        }
    }

    /// Lets what `work` logs through whenever it runs.
    pub(super) async fn follow<F: Future>(self, work: F) -> F::Output {
        match self.0 {
            Some(outside) => work.with_subscriber(outside).await,
            None => work.await,
        }
    }
}
