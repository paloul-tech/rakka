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
use rakka_agent::rig::{RigMeteredBackend, RigModelAdapter};
use rakka_agent::{AgentModelAdapter, AgentModelProviderKind};
use rig_answers::*;
use rig_core::client::CompletionClient as _;
use rig_core::completion::{
    CompletionError, CompletionModel, CompletionRequest, CompletionResponse,
};
use rig_core::http_client::{
    self, HttpClientExt, LazyBody, MultipartForm, Request, Response, StreamingResponse,
};
use rig_core::providers::gemini;
use rig_core::streaming::StreamingCompletionResponse;
use rig_core::wasm_compat::WasmCompatSend;
use tracing::Instrument as _;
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
        static LOG: OnceLock<Log> = OnceLock::new();
        let log = LOG.get_or_init(|| {
            let log = Log::default();
            let writer = log.clone();
            tracing_subscriber::fmt()
                .with_max_level(tracing::Level::TRACE)
                .with_span_events(FmtSpan::NEW | FmtSpan::CLOSE)
                .with_ansi(false)
                .with_writer(move || writer.clone())
                .init();
            log
        });
        log.taken();
        log.clone()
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

/// A deployment's HTTP client that logs at each step of a request, and is
/// polled more than once in each.
#[derive(Clone, Default, Debug)]
struct Logging(Canned);

/// The steps it logs, in order.
const STEPS: [&str; 3] = ["request built", "response received", "body read"];

fn step(step: usize) {
    tracing::info!(target: "http", "{}", STEPS[step]);
}

/// `sent`, with a line when its response is there and one when its body is.
async fn logged<U: Send + 'static>(
    sent: impl Future<Output = http_client::Result<Response<LazyBody<U>>>>,
) -> http_client::Result<Response<LazyBody<U>>> {
    tokio::task::yield_now().await;
    let response = sent.await?;
    step(1);
    Ok(response.map(|body| -> LazyBody<U> {
        Box::pin(async move {
            tokio::task::yield_now().await;
            let body = body.await;
            step(2);
            body
        })
    }))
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
        step(0);
        logged(self.0.send::<T, U>(req))
    }

    fn send_multipart<U>(
        &self,
        req: Request<MultipartForm>,
    ) -> impl Future<Output = http_client::Result<Response<LazyBody<U>>>> + WasmCompatSend + 'static
    where
        U: From<Bytes>,
        U: WasmCompatSend + 'static,
    {
        let _ = req;
        step(0);
        logged(async {
            let body: LazyBody<U> = Box::pin(async { Ok(U::from(Bytes::new())) });
            Ok(Response::new(body))
        })
    }

    fn send_streaming<T>(
        &self,
        req: Request<T>,
    ) -> impl Future<Output = http_client::Result<StreamingResponse>> + WasmCompatSend
    where
        T: Into<Bytes> + WasmCompatSend,
    {
        step(0);
        let sent = self.0.send_streaming(req);
        async move {
            tokio::task::yield_now().await;
            step(1);
            sent.await
        }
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

/// The HTTP client's lines are `steps`, each in the span the call was made in.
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
}

/// An application that brings its own rig model is covered too, and keeps its
/// client's lines when the model is built over the public wrapper.
#[tokio::test]
async fn a_model_of_the_applications_own_is_covered() {
    let _turn = TURN.lock().await;
    let log = Log::emptied();
    let client = gemini::Client::builder()
        .api_key("k")
        .base_url("http://provider.invalid")
        .http_client(RigMeteredBackend::new(Logging(unreadable_by_rig())))
        .build()
        .expect("the client builds");
    RigModelAdapter::new(client.completion_model("a-model"))
        .call(&request())
        .instrument(tracing::info_span!("deployment"))
        .await
        .expect_err("rig cannot read the answer");
    let logged = log.taken();
    assert_private(&logged, "a model of the application's own");
    assert_logged(&logged, &STEPS);
}

/// A model that answers over the two kinds of request Rakka's adapter never
/// sends, and writes a line of its own.
#[derive(Clone)]
struct OtherRequests(RigMeteredBackend<Logging>);

impl CompletionModel for OtherRequests {
    type Response = ();
    type StreamingResponse = ();
    type Client = ();

    fn make(_: &Self::Client, _: impl Into<String>) -> Self {
        Self(RigMeteredBackend::default())
    }

    async fn completion(
        &self,
        _: CompletionRequest,
    ) -> Result<CompletionResponse<()>, CompletionError> {
        let post = || Request::post("http://provider.invalid/v1");
        let form = post().body(MultipartForm::new()).expect("valid");
        let uploaded = self.0.send_multipart::<Bytes>(form).await?;
        uploaded.into_body().await?;
        tracing::error!(target: "rig::completions", "{ANSWER}");
        self.0
            .send_streaming(post().body(Bytes::new()).expect("valid"))
            .await?;
        unreachable!("nothing streams here")
    }

    async fn stream(
        &self,
        _: CompletionRequest,
    ) -> Result<StreamingCompletionResponse<()>, CompletionError> {
        unreachable!("the adapter streams nothing")
    }
}

#[tokio::test]
async fn every_kind_of_request_logs_as_before() {
    let _turn = TURN.lock().await;
    let log = Log::emptied();
    RigModelAdapter::new(OtherRequests(RigMeteredBackend::default()))
        .call(&request())
        .instrument(tracing::info_span!("deployment"))
        .await
        .expect_err("nothing streams here");
    let logged = log.taken();
    assert_private(&logged, "a model that sends other requests");
    let [built, received, read] = STEPS;
    assert_logged(&logged, &[built, received, read, built, received]);
}
