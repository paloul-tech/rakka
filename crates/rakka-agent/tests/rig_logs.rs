//! What rig writes to the log about a call stays out of it (issue #364).
//!
//! Rig 0.37 logs model answers itself: one from Gemini that it cannot read, whole
//! and at `ERROR`; every one from OpenRouter at `DEBUG`; and all requests and
//! answers at `TRACE`. The adapters call it with its lines and spans turned off.
//! A deployment's own HTTP client, which rig calls, logs on as before.
//!
//! One subscriber serves the whole file, at `TRACE`, so the tests take turns.
#![cfg(feature = "rig")]

mod rig_answers;

use std::future::Future;
use std::io::Write;
use std::sync::{Arc, Mutex, OnceLock};

use bytes::Bytes;
use futures_util::future::BoxFuture;
use futures_util::{poll, stream, StreamExt as _};
use rakka_agent::rig::{RigMeteredBackend, RigModelAdapter};
use rakka_agent::{AgentModelAdapter, AgentModelProviderKind};
use rig_answers::*;
use rig_core::client::CompletionClient as _;
use rig_core::completion::{
    CompletionError, CompletionModel, CompletionRequest, CompletionResponse,
};
use rig_core::http_client::sse::BoxedStream;
use rig_core::http_client::{
    self, HttpClientExt, LazyBody, MultipartForm, Request, Response, StreamingResponse,
};
use rig_core::providers::gemini;
use rig_core::streaming::StreamingCompletionResponse;
use rig_core::wasm_compat::WasmCompatSend;
use tracing::instrument::WithSubscriber as _;
use tracing::subscriber::NoSubscriber;
use tracing::{Instrument as _, Span};
use tracing_subscriber::fmt::format::FmtSpan;

/// The model's words, in every answer here.
const ANSWER: &str = "PRIVATE-ANSWER";
/// How the prompt starts: the adapter names the context in it.
const PROMPT: &str = "context:";

/// One test at a time: see the file's own notes.
static TURN: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Everything the process logs: lines, and spans with their fields.
#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<u8>>>);

impl Log {
    /// This process's log, emptied.
    fn emptied() -> Self {
        let log = Self::shared();
        log.taken();
        log
    }

    fn shared() -> Self {
        static LOG: OnceLock<Log> = OnceLock::new();
        LOG.get_or_init(|| {
            let log = Log::default();
            let writer = log.clone();
            tracing_subscriber::fmt()
                .with_max_level(tracing::Level::TRACE)
                .with_span_events(FmtSpan::NEW | FmtSpan::CLOSE)
                .with_ansi(false)
                .with_writer(move || writer.clone())
                .init();
            log
        })
        .clone()
    }

    /// What was logged since the last look.
    fn taken(&self) -> String {
        let taken = std::mem::take(&mut *self.0.lock().expect("not poisoned"));
        String::from_utf8(taken).expect("the log is text")
    }
}

impl Write for Log {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0
            .lock()
            .expect("not poisoned")
            .extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// A deployment's HTTP client that does each request in a span of its own, logs
/// at each step, and is polled more than once in each.
#[derive(Clone, Default, Debug)]
struct Logging(Canned);

/// The steps it logs, in order.
const STEPS: [&str; 3] = ["request built", "response received", "body read"];

fn step(step: usize) {
    tracing::info!(target: "http", "{}", STEPS[step]);
}

/// The span of one request, with the first step logged in it.
fn request_built() -> Span {
    let span = tracing::info_span!("http_request");
    span.in_scope(|| step(0));
    span
}

/// `sent`, with a line when its response is there and one when its body is.
fn logged<U: Send + 'static>(
    sent: impl Future<Output = http_client::Result<Response<LazyBody<U>>>>,
) -> impl Future<Output = http_client::Result<Response<LazyBody<U>>>> {
    let span = request_built();
    let body_span = span.clone();
    async move {
        tokio::task::yield_now().await;
        let response = sent.await?;
        step(1);
        Ok(response.map(|body| -> LazyBody<U> {
            let read = async move {
                tokio::task::yield_now().await;
                let body = body.await;
                step(2);
                body
            };
            Box::pin(read.instrument(body_span))
        }))
    }
    .instrument(span)
}

impl HttpClientExt for Logging {
    fn send<T, U>(
        &self,
        req: Request<T>,
    ) -> impl Future<Output = http_client::Result<Response<LazyBody<U>>>> + WasmCompatSend + 'static
    where
        T: Into<Bytes>,
        T: WasmCompatSend,
        U: From<Bytes>,
        U: WasmCompatSend + 'static,
    {
        logged(self.0.send::<T, U>(req))
    }

    fn send_multipart<U>(
        &self,
        _: Request<MultipartForm>,
    ) -> impl Future<Output = http_client::Result<Response<LazyBody<U>>>> + WasmCompatSend + 'static
    where
        U: From<Bytes>,
        U: WasmCompatSend + 'static,
    {
        logged(async {
            let body: LazyBody<U> = Box::pin(async { Ok(U::from(Bytes::new())) });
            Ok(Response::new(body))
        })
    }

    /// The body is one chunk.
    fn send_streaming<T>(
        &self,
        _: Request<T>,
    ) -> impl Future<Output = http_client::Result<StreamingResponse>> + WasmCompatSend
    where
        T: Into<Bytes> + WasmCompatSend,
    {
        let span = request_built();
        let body_span = span.clone();
        async move {
            tokio::task::yield_now().await;
            step(1);
            let chunk = async move {
                tokio::task::yield_now().await;
                step(2);
                Ok(Bytes::new())
            };
            let body: BoxedStream = Box::pin(stream::once(chunk.instrument(body_span)));
            Ok(Response::new(body))
        }
        .instrument(span)
    }
}

/// Gemini's answer with an end rig does not know, which it cannot read.
fn unreadable_by_rig() -> Canned {
    let gemini = every_provider()
        .into_iter()
        .find(|answers| answers.provider == AgentModelProviderKind::Gemini)
        .expect("Gemini is a provider");
    let body = gemini.text.to_string().replace("hello", ANSWER);
    let unknown = body.replace(r#""STOP""#, r#""AN_END_OF_NEXT_YEAR""#);
    assert_ne!(body, unknown, "the answer's end is replaced");
    Canned::then([(200, unknown)])
}

fn assert_private(log: &str, what: &str) {
    for words in [ANSWER, PROMPT] {
        assert!(
            !log.contains(words),
            "{what}: {words} is in the log:\n{log}"
        );
    }
    for target in [" rig::", " rig_core::"] {
        assert!(
            !log.contains(target),
            "{what}: rig wrote to the log:\n{log}"
        );
    }
    assert!(
        !log.contains("gen_ai."),
        "{what}: rig opened a span:\n{log}"
    );
}

/// Every provider, with an answer rig takes and one it refuses.
#[tokio::test]
async fn nothing_rig_writes_about_a_call_reaches_the_log() {
    let _turn = TURN.lock().await;
    let log = Log::emptied();
    for answers in every_provider() {
        let provider = answers.provider;
        let text = answers.text.to_string().replace("hello", ANSWER);
        adapter(provider.clone(), Canned::then([(200, text)]))
            .call_with(&request(), Some(&key()))
            .await
            .expect("the answer is taken");
        adapter(provider.clone(), Canned::answering(&answers.empty))
            .call_with(&request(), Some(&key()))
            .await
            .expect_err("the answer is refused");
        tracing::info!("the calls are over");
        let logged = log.taken();
        assert_private(&logged, &format!("{provider:?}"));
        assert!(logged.contains("the calls are over"), "{logged}");
    }
}

/// The one rig writes at `ERROR`, which a deployment's log shows by default.
#[tokio::test]
async fn an_answer_rig_cannot_read_stays_out_of_the_log() {
    let _turn = TURN.lock().await;
    let log = Log::emptied();
    adapter(AgentModelProviderKind::Gemini, unreadable_by_rig())
        .call_with(&request(), Some(&key()))
        .await
        .expect_err("rig cannot read the answer");
    assert_private(&log.taken(), "an answer rig cannot read");

    // Rig called by the application is not Rakka's to turn off, before or after.
    // It also shows that this log hears rig, so the checks here mean something.
    gemini_model(unreadable_by_rig())
        .completion_request("hello")
        .send()
        .await
        .expect_err("rig cannot read the answer");
    let logged = log.taken();
    assert!(logged.contains(ANSWER), "rig's lines are gone: {logged}");
}

fn gemini_model<H>(backend: H) -> gemini::completion::CompletionModel<H>
where
    H: HttpClientExt + Clone + std::fmt::Debug + Default + 'static,
{
    gemini::Client::builder()
        .api_key("k")
        .base_url("http://provider.invalid")
        .http_client(backend)
        .build()
        .expect("the client builds")
        .completion_model("a-model")
}

/// The deployment's HTTP client logs every step, in the span the call was made
/// in, although rig calls it.
#[tokio::test]
async fn a_deployments_http_client_logs_as_before() {
    let _turn = TURN.lock().await;
    let log = Log::emptied();
    adapter(AgentModelProviderKind::Gemini, Logging(unreadable_by_rig()))
        .call_with(&request(), Some(&key()))
        .instrument(tracing::info_span!("deployment"))
        .await
        .expect_err("rig cannot read the answer");
    let logged = log.taken();
    assert_private(&logged, "with a client that logs");
    assert_logged(&logged, &STEPS);
}

/// The HTTP client's lines are `steps`, each in the span the call was made in,
/// and every span is closed: one left open is never exported.
fn assert_logged(logged: &str, steps: &[&str]) {
    let lines: Vec<&str> = logged
        .lines()
        .filter(|line| line.contains(" http: "))
        .collect();
    assert_eq!(lines.len(), steps.len(), "{logged}");
    for (line, step) in lines.iter().zip(steps) {
        assert!(line.ends_with(step), "not {step}: {line}");
        assert!(
            line.contains("deployment"),
            "outside the call's span: {line}"
        );
    }
    let requests = steps.iter().filter(|step| **step == STEPS[0]).count();
    for (span, count) in [("deployment", 1), ("http_request", requests)] {
        for event in ["new", "close"] {
            let event = format!("{span}: rig_logs: {event}");
            assert_eq!(logged.matches(&event).count(), count, "{event}: {logged}");
        }
    }
}

/// A call dropped at any point leaves no span open.
#[tokio::test]
async fn a_cancelled_call_closes_its_spans() {
    let _turn = TURN.lock().await;
    let log = Log::emptied();
    let mut cancelled = 0;
    loop {
        let adapter = adapter(AgentModelProviderKind::Gemini, Logging(unreadable_by_rig()));
        let (request, key) = (request(), key());
        let mut call = Box::pin(
            adapter
                .call_with(&request, Some(&key))
                .instrument(tracing::info_span!("deployment")),
        );
        for _ in 0..cancelled {
            assert!(poll!(&mut call).is_pending());
        }
        let over = poll!(&mut call).is_ready();
        drop(call);
        let logged = log.taken();
        let steps = STEPS.len().min(cancelled + 1);
        assert_logged(&logged, &STEPS[..steps]);
        if over {
            break;
        }
        cancelled += 1;
    }
    assert_eq!(
        cancelled, 2,
        "one wait for the response and one for its body"
    );
}

/// An application that brings its own rig model is covered too, and keeps its
/// client's lines when the model is built over the public wrapper.
#[tokio::test]
async fn a_model_of_the_applications_own_is_covered() {
    let _turn = TURN.lock().await;
    let log = Log::emptied();
    let backend = RigMeteredBackend::new(Logging(unreadable_by_rig()));
    RigModelAdapter::new(gemini_model(backend))
        .call(&request())
        .instrument(tracing::info_span!("deployment"))
        .await
        .expect_err("rig cannot read the answer");
    let logged = log.taken();
    assert_private(&logged, "a model of the application's own");
    assert_logged(&logged, &STEPS);
}

type Work = Arc<dyn Fn() -> BoxFuture<'static, http_client::Result<()>> + Send + Sync>;

/// A model that does `Work` for a call, and answers nothing.
#[derive(Clone)]
struct Working(Work);

impl CompletionModel for Working {
    type Response = ();
    type StreamingResponse = ();
    type Client = ();

    fn make(_: &Self::Client, _: impl Into<String>) -> Self {
        unreachable!("no client makes this model")
    }

    async fn completion(
        &self,
        _: CompletionRequest,
    ) -> Result<CompletionResponse<()>, CompletionError> {
        (self.0)().await?;
        Err(CompletionError::ResponseError("no answer".to_string()))
    }

    async fn stream(
        &self,
        _: CompletionRequest,
    ) -> Result<StreamingCompletionResponse<()>, CompletionError> {
        unreachable!("the adapter streams nothing")
    }
}

/// Does `work` as a model does it in a call, and gives back what was logged.
async fn logged_by<F>(work: impl Fn() -> F + Send + Sync + 'static) -> String
where
    F: Future<Output = http_client::Result<()>> + Send + 'static,
{
    let log = Log::emptied();
    let error = RigModelAdapter::new(Working(Arc::new(move || Box::pin(work()))))
        .call(&request())
        .instrument(tracing::info_span!("deployment"))
        .await
        .expect_err("no answer")
        .to_string();
    assert!(error.contains("interpreted as a completion"), "{error}");
    log.taken()
}

/// Also those Rakka's adapter never sends, and those left before their end.
#[tokio::test]
async fn every_kind_of_request_logs_as_before() {
    let _turn = TURN.lock().await;
    let logged = logged_by(|| async {
        let backend = RigMeteredBackend::new(Logging(Canned::then([(200, "")])));
        let post = || Request::post("http://provider.invalid/v1");
        let form = post().body(MultipartForm::new()).expect("valid");
        let uploaded = backend.send_multipart::<Bytes>(form).await?;
        uploaded.into_body().await?;
        tracing::error!(target: "rig::completions", "{ANSWER}");

        let empty = || post().body(Bytes::new()).expect("valid");
        let mut streamed = backend.send_streaming(empty()).await?;
        while let Some(chunk) = streamed.body_mut().next().await {
            chunk?;
        }

        drop(backend.send::<_, Bytes>(empty()).await?);
        drop(backend.send::<_, Bytes>(empty()));
        Ok(())
    })
    .await;
    assert_private(&logged, "a model that sends other requests");
    let [built, received, read] = STEPS;
    let whole = [built, received, read];
    assert_logged(
        &logged,
        &[&whole[..], &whole, &[built, received, built]].concat(),
    );
}

/// A model may call another through Rakka.
#[tokio::test]
async fn a_call_inside_a_call_logs_as_before() {
    let _turn = TURN.lock().await;
    let logged = logged_by(|| async {
        adapter(AgentModelProviderKind::Gemini, Logging(unreadable_by_rig()))
            .call_with(&request(), Some(&key()))
            .await
            .expect_err("rig cannot read the answer");
        Ok(())
    })
    .await;
    assert_private(&logged, "a call inside a call");
    assert_logged(&logged, &STEPS);
}

/// A model that turns its own client's lines off keeps them off.
#[tokio::test]
async fn a_subscriber_set_inside_a_call_is_the_clients() {
    let _turn = TURN.lock().await;
    let logged = logged_by(|| async {
        let backend = RigMeteredBackend::new(Logging(Canned::then([(200, "")])));
        let request = Request::post("http://provider.invalid/v1")
            .body(Bytes::new())
            .expect("valid");
        async move { backend.send::<_, Bytes>(request).await?.into_body().await }
            .with_subscriber(NoSubscriber::default())
            .await?;
        adapter(AgentModelProviderKind::Gemini, Logging(unreadable_by_rig()))
            .call_with(&self::request(), Some(&key()))
            .with_subscriber(NoSubscriber::default())
            .await
            .expect_err("rig cannot read the answer");
        Ok(())
    })
    .await;
    assert_logged(&logged, &[]);
}

/// `tracing` settles whether a line is on when it is first reached, for the whole
/// process. Reaching it in a call must not settle it as off.
#[tokio::test]
async fn a_line_first_reached_in_a_call_is_logged_after_it() {
    fn line() {
        tracing::info!("a line of the application's");
    }
    let _turn = TURN.lock().await;
    let logged = logged_by(|| async {
        line();
        Ok(())
    })
    .await;
    assert!(!logged.contains("a line of"), "{logged}");
    line();
    let logged = Log::shared().taken();
    assert!(logged.contains("a line of the application's"), "{logged}");
}
