//! Calls into rig with rig's own log lines turned off (issue #364).
//!
//! Rig 0.37 logs what a model was asked and what it answered: at `ERROR` an
//! answer from Gemini it cannot read, at `DEBUG` every answer from OpenRouter,
//! and at `TRACE` everything. Rakka keeps prompts and answers out of logs and
//! spans, so [`quietly`] runs a call under a `tracing` subscriber that drops
//! everything.
//!
//! Rig also runs the deployment's HTTP client, whose lines are not rig's. They
//! are let through again with [`Loud`].

use std::future::Future;
use std::pin::Pin;
use std::sync::LazyLock;
use std::task::{Context, Poll};

use futures_util::Stream;
use tracing::dispatcher::{self, Dispatch};
use tracing::instrument::WithSubscriber;
use tracing::level_filters::LevelFilter;
use tracing::span;
use tracing::subscriber::Interest;
use tracing::{Event, Metadata, Subscriber};

/// The one subscriber every quiet call runs under.
///
/// Not [`Dispatch::none`]. A process with one subscriber settles whether a log
/// statement is on when it is first reached, by asking the subscriber that is
/// current there, and keeps the answer. Reached first in a quiet call, a statement
/// would be off everywhere from then on. `Dispatch::new` makes this one known to
/// `tracing`, which then asks every subscriber it knows. It is made once, because
/// each one made is asked about every statement.
static SILENCE: LazyLock<Dispatch> = LazyLock::new(|| Dispatch::new(Silence));

tokio::task_local! {
    /// The subscriber that was current where [`quietly`] was called.
    static OUTSIDE: Dispatch;
}

/// The subscriber to give back, when the current one is [`SILENCE`]. A model may
/// have set another for its own work, and that one stands.
fn outside() -> Option<Dispatch> {
    if dispatcher::get_default(Dispatch::is::<Silence>) {
        OUTSIDE.try_with(Dispatch::clone).ok()
    } else {
        None
    }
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
    let outside = outside().unwrap_or_else(|| dispatcher::get_default(Dispatch::clone));
    OUTSIDE
        .scope(outside, call.with_subscriber(SILENCE.clone()))
        .await
}

/// The way back to the log from inside [`quietly`]. Anywhere else it changes
/// nothing.
#[derive(Clone)]
pub(super) struct Loud(Option<Dispatch>);

impl Loud {
    /// What to log to from here, when the current call is a quiet one.
    pub(super) fn here() -> Self {
        Self(outside())
    }

    /// Runs `work`, and lets what it logs through.
    pub(super) fn run<T>(&self, work: impl FnOnce() -> T) -> T {
        match &self.0 {
            Some(outside) => dispatcher::with_default(outside, work),
            None => work(),
        }
    }

    /// Lets what a future or a stream logs through, whenever it runs.
    pub(super) fn follow<W: ?Sized>(&self, work: Pin<Box<W>>) -> Followed<W> {
        Followed {
            loud: self.clone(),
            work: Some(work),
        }
    }
}

/// Work that runs, and is dropped, under [`Loud`].
///
/// Dropped too, because that is when a span in it closes, and a span closes its
/// parent through the current subscriber: under [`SILENCE`] the caller's span
/// would stay open for good.
pub(super) struct Followed<W: ?Sized> {
    loud: Loud,
    /// Always there: only `drop` takes it.
    work: Option<Pin<Box<W>>>,
}

impl<W: ?Sized> Followed<W> {
    /// Polls the work under [`Loud`].
    fn step<T>(&mut self, poll: impl FnOnce(Pin<&mut W>) -> T) -> T {
        let work = self.work.as_mut().expect("only `drop` takes it");
        self.loud.run(|| poll(work.as_mut()))
    }
}

impl<W: Future + ?Sized> Future for Followed<W> {
    type Output = W::Output;

    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<W::Output> {
        self.step(|work| work.poll(context))
    }
}

impl<W: Stream + ?Sized> Stream for Followed<W> {
    type Item = W::Item;

    fn poll_next(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Option<W::Item>> {
        self.step(|work| work.poll_next(context))
    }
}

impl<W: ?Sized> Drop for Followed<W> {
    fn drop(&mut self) {
        let work = self.work.take();
        self.loud.run(|| drop(work));
    }
}

/// A subscriber that wants nothing.
struct Silence;

impl Subscriber for Silence {
    fn register_callsite(&self, _: &'static Metadata<'static>) -> Interest {
        Interest::never()
    }

    fn enabled(&self, _: &Metadata<'_>) -> bool {
        false
    }

    fn max_level_hint(&self) -> Option<LevelFilter> {
        Some(LevelFilter::OFF)
    }

    fn new_span(&self, _: &span::Attributes<'_>) -> span::Id {
        // No span is enabled, so none is made here. Nothing would come of one.
        span::Id::from_u64(1)
    }

    fn record(&self, _: &span::Id, _: &span::Record<'_>) {}

    fn record_follows_from(&self, _: &span::Id, _: &span::Id) {}

    fn event(&self, _: &Event<'_>) {}

    fn enter(&self, _: &span::Id) {}

    fn exit(&self, _: &span::Id) {}
}
