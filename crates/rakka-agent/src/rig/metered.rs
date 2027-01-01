//! What a provider billed for an answer, read beside rig (issue #360).
//!
//! Rig 0.37 reads a provider's whole response, usage included, and then refuses
//! some of them: most often one with no text and no tool call. Its error has no
//! place for a usage, so an answer the provider billed would be charged to no
//! run. [`RigMeteredBackend`] keeps the response where rig got it, and reads
//! the counts from there.
//!
//! It also corrects one number before rig reads it: a token total below its own
//! parts (issue #365). Rig subtracts the prompt from it unchecked, so a total
//! below the prompt came out as a count near 2^64, or a panic.

use std::fmt;
use std::future::Future;
use std::ops::Range;
use std::sync::{Arc, Mutex, PoisonError};

use bytes::Bytes;
use rig_core::completion::Usage;
use rig_core::http_client::sse::BoxedStream;
use rig_core::http_client::{
    self, HttpClientExt, LazyBody, MultipartForm, Request, Response, StreamingResponse,
};
use rig_core::wasm_compat::WasmCompatSend;
use serde::de::IgnoredAny;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::quiet::Loud;
use crate::model_profile::AgentModelProviderKind;

/// A rig HTTP backend that can say what the last answer it carried billed.
///
/// Rig refuses some answers a provider bills for, and its error does not say
/// what they used. Build the provider's client over this wrapper, and read
/// [`Self::billed_usage`] when the call fails:
///
/// ```no_run
/// # use rakka_agent::rig::{agent_model_usage, ReqwestClient, RigMeteredBackend};
/// # use rakka_agent::{AgentModelError, AgentModelProviderKind};
/// # use rig_core::client::CompletionClient as _;
/// # use rig_core::completion::{CompletionModel as _, CompletionRequest};
/// # use rig_core::providers::anthropic;
/// # async fn call(
/// #     key: &str,
/// #     request: CompletionRequest,
/// #     refused: impl Fn(rig_core::completion::CompletionError) -> AgentModelError,
/// # ) -> Result<(), Box<dyn std::error::Error>> {
/// let backend = RigMeteredBackend::new(ReqwestClient::new());
/// let client = anthropic::Client::builder()
///     .api_key(key)
///     .http_client(backend.clone())
///     .build()?;
/// let answer = client.completion_model("a-model").completion(request).await;
/// let answer = answer.map_err(|error| {
///     let error = refused(error);
///     match backend.billed_usage(&AgentModelProviderKind::Anthropic) {
///         Some(usage) => error.billed(agent_model_usage(&usage)),
///         None => error,
///     }
/// })?;
/// # let _ = answer;
/// # Ok(())
/// # }
/// ```
///
/// [`RigProviderAdapter`](super::RigProviderAdapter) does this for its own
/// calls.
///
/// **Charge what [`agent_model_usage`](super::agent_model_usage) makes of it**,
/// not its input and output alone. Some providers count cached or thinking
/// tokens in neither.
///
/// **Use one for each call.** Clones share the answer they hold, because rig
/// clones its backend, so two calls at once over one wrapper would read each
/// other's.
///
/// It holds the body of the last successful response until another request is
/// sent or it is dropped. The answer to a streamed or a multipart request is not
/// held. The body is the model's own words: this type never logs it, and its
/// `Debug` prints neither it nor the backend.
///
/// It changes no request, and one thing in a response: **a total that is below
/// its own parts becomes their sum**, in the usage of a successful answer in the
/// form of OpenAI's Chat Completions. Rig 0.37 takes the output to be that total
/// less the prompt, unchecked, so a gateway that leaves the total at 0 would be
/// charged for about 2^64 tokens, or panic the call in a debug build. Only the
/// total's digits change. A streamed answer is passed on as it came.
///
/// The backend it wraps logs as before, also in a call that
/// [`RigModelAdapter`](super::RigModelAdapter) makes with rig's own lines turned
/// off: while it sends a request, and while the response's body is read.
#[derive(Clone, Default)]
pub struct RigMeteredBackend<H> {
    inner: H,
    answer: Answer,
}

/// The last successful response's body, shared by a wrapper's clones.
#[derive(Clone, Default)]
struct Answer(Arc<Mutex<Option<Bytes>>>);

impl Answer {
    fn set(&self, body: Option<Bytes>) {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) = body;
    }

    fn get(&self) -> Option<Bytes> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

impl<H> fmt::Debug for RigMeteredBackend<H> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RigMeteredBackend")
            .field("holds_an_answer", &self.answer.get().is_some())
            .finish_non_exhaustive()
    }
}

impl<H> RigMeteredBackend<H> {
    /// Wraps the backend one provider call goes through.
    #[must_use]
    pub fn new(inner: H) -> Self {
        Self {
            inner,
            answer: Answer::default(),
        }
    }

    /// The tokens `provider` bills for the last answer, as the `Usage` rig gives
    /// for an answer it accepts.
    ///
    /// They are the tokens the response states, unless the provider's published
    /// rules say it bills fewer for such an answer. All zeros is an answer it
    /// bills nothing for: some refusals by Anthropic, a prompt Gemini blocked, an
    /// answer OpenRouter insures. Those rules can change after a release of this
    /// crate.
    ///
    /// `None` is a response that does not say: nothing was sent, the provider
    /// rejected the request, the response was cut off, or it states no usage in
    /// that provider's form. [`AgentModelProviderKind::Custom`] reads the form of
    /// OpenAI's Chat Completions.
    ///
    /// A request that turns on Anthropic's server-side fallback can bill several
    /// attempts, and this reads the last. Rakka's own adapter never does.
    #[must_use]
    pub fn billed_usage(&self, provider: &AgentModelProviderKind) -> Option<Usage> {
        billed(&self.answer.get()?, provider)
    }
}

impl<H: HttpClientExt> HttpClientExt for RigMeteredBackend<H> {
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
        self.answer.set(None);
        let answer = self.answer.clone();
        let loud = Loud::here();
        let sent = loud.follow(loud.run(|| Box::pin(self.inner.send::<T, Bytes>(req))));
        async move {
            let response = sent.await?;
            // A provider bills an answer, not a request it rejected.
            let succeeded = response.status().is_success();
            Ok(response.map(|body| -> LazyBody<U> {
                let body = loud.follow(body);
                Box::pin(async move {
                    let mut body = body.await?;
                    if succeeded {
                        body = with_a_whole_total(body);
                        answer.set(Some(body.clone()));
                    }
                    Ok(U::from(body))
                })
            }))
        }
    }

    fn send_multipart<U>(
        &self,
        req: Request<MultipartForm>,
    ) -> impl Future<Output = http_client::Result<Response<LazyBody<U>>>> + WasmCompatSend + 'static
    where
        U: From<Bytes>,
        U: WasmCompatSend + 'static,
    {
        self.answer.set(None);
        let loud = Loud::here();
        let sent = loud.follow(loud.run(|| Box::pin(self.inner.send_multipart(req))));
        async move {
            let response = sent.await?;
            Ok(response.map(|body| -> LazyBody<U> { Box::pin(loud.follow(body)) }))
        }
    }

    fn send_streaming<T>(
        &self,
        req: Request<T>,
    ) -> impl Future<Output = http_client::Result<StreamingResponse>> + WasmCompatSend
    where
        T: Into<Bytes> + WasmCompatSend,
    {
        self.answer.set(None);
        let loud = Loud::here();
        let sent = loud.follow(loud.run(|| Box::pin(self.inner.send_streaming(req))));
        async move {
            let response = sent.await?;
            Ok(response.map(|body| -> BoxedStream { Box::pin(loud.follow(body)) }))
        }
    }
}

/// `body` with a total of its prompt and completion where it states a lower one,
/// and as it came otherwise.
///
/// The digits are replaced in place, so nothing else in the response has to be
/// read or written back.
fn with_a_whole_total(body: Bytes) -> Bytes {
    let corrected = || {
        let usage = member(&body, "usage")?;
        let count = |name: &str| {
            let place = member(&body[usage.clone()], name)?;
            let place = usage.start + place.start..usage.start + place.end;
            let count = serde_json::from_slice::<u64>(&body[place.clone()]).ok()?;
            Some((count, place))
        };
        let ((prompt, _), (total, place)) = (count("prompt_tokens")?, count("total_tokens")?);
        // Rig needs the other two and reads no completion, so an answer can come
        // without one. One too large to add is no reason to doubt the total.
        let completion = count("completion_tokens").map_or(0, |(count, _)| count);
        let parts = prompt.checked_add(completion).unwrap_or(prompt);
        (total < parts).then(|| {
            let parts = parts.to_string();
            [&body[..place.start], parts.as_bytes(), &body[place.end..]].concat()
        })
    };
    corrected().map_or_else(|| body.clone(), Bytes::from)
}

/// The place in `json` of the value an object there has under `name`. `None` is
/// no such name, or no whole object.
fn member(json: &[u8], name: &str) -> Option<Range<usize>> {
    let mut found = None;
    let mut at = after(json, 0, b"{")?.0;
    loop {
        let key = next_value(json, at)?;
        let value = next_value(json, after(json, key.end, b":")?.0)?;
        let (next, mark) = after(json, value.end, b",}")?;
        // A name can be written with escapes.
        let named = || serde_json::from_slice::<String>(&json[key]).is_ok_and(|key| key == name);
        if found.is_none() && named() {
            found = Some(value);
        }
        if mark == b'}' {
            return found;
        }
        at = next;
    }
}

/// The place after the next mark from `at`, and the mark, if it is one of
/// `marks`.
fn after(json: &[u8], at: usize, marks: &[u8]) -> Option<(usize, u8)> {
    let at = at
        + json[at..]
            .iter()
            .position(|byte| !byte.is_ascii_whitespace())?;
    marks.contains(&json[at]).then_some((at + 1, json[at]))
}

/// The place of the next JSON value from `at`.
fn next_value(json: &[u8], at: usize) -> Option<Range<usize>> {
    let start = at
        + json[at..]
            .iter()
            .position(|byte| !byte.is_ascii_whitespace())?;
    let mut values = serde_json::Deserializer::from_slice(&json[start..]).into_iter::<IgnoredAny>();
    values.next()?.ok()?;
    Some(start..start + values.byte_offset())
}

/// What is read of an Anthropic response.
#[derive(Default, Deserialize)]
#[serde(default)]
struct AnthropicAnswer {
    usage: Value,
    content: Option<Vec<IgnoredAny>>,
    stop_reason: Value,
    stop_details: Option<AnthropicStopDetails>,
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct AnthropicStopDetails {
    category: Value,
}

/// What is read of an OpenAI response, in either of its two forms.
#[derive(Default, Deserialize)]
#[serde(default)]
struct OpenAiAnswer {
    usage: Value,
}

/// What is read of an OpenRouter response.
#[derive(Default, Deserialize)]
#[serde(default)]
struct OpenRouterAnswer {
    usage: Value,
    choices: Option<Vec<OpenRouterChoice>>,
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct OpenRouterChoice {
    finish_reason: Value,
}

/// What is read of a Gemini response.
#[derive(Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
struct GeminiAnswer {
    usage_metadata: Value,
    candidates: Option<Vec<GeminiCandidate>>,
    prompt_feedback: Option<GeminiPromptFeedback>,
}

#[derive(Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
struct GeminiCandidate {
    finish_reason: Value,
}

#[derive(Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
struct GeminiPromptFeedback {
    block_reason: Value,
}

/// What is read of an Ollama response, which states its counts beside its
/// answer.
#[derive(Default, Deserialize, Serialize)]
#[serde(default)]
struct OllamaAnswer {
    prompt_eval_count: Value,
    eval_count: Value,
}

/// The tokens `provider` bills for the answer in `body`, or `None` when it
/// states none.
///
/// A response states what it used, which is not always what is billed. Each rule
/// here is on the provider's own page, as read on 2026-12-30. An answer under
/// none of them is billed what it states.
///
/// Only the fields the counts and the rules need are decoded. The rest of a
/// response is skipped, so a text or a field nothing can read does not hide what
/// it used.
fn billed(body: &[u8], provider: &AgentModelProviderKind) -> Option<Usage> {
    use AgentModelProviderKind as Kind;
    match provider {
        Kind::Anthropic => {
            let answer: AnthropicAnswer = serde_json::from_slice(body).ok()?;
            let stated = stated(&answer.usage, provider)?;
            Some(if anthropic_bills_nothing(&answer) {
                Usage::new()
            } else {
                stated
            })
        }
        Kind::OpenAiResponses | Kind::OpenAiCompletions | Kind::AzureOpenAi | Kind::Custom(_) => {
            let answer: OpenAiAnswer = serde_json::from_slice(body).ok()?;
            stated(&answer.usage, provider)
        }
        Kind::OpenRouter => {
            let answer: OpenRouterAnswer = serde_json::from_slice(body).ok()?;
            let stated = stated(&answer.usage, provider)?;
            Some(if openrouter_bills_nothing(&answer, &stated) {
                Usage::new()
            } else {
                stated
            })
        }
        Kind::Gemini => {
            let answer: GeminiAnswer = serde_json::from_slice(body).ok()?;
            let stated = stated(&answer.usage_metadata, provider)?;
            Some(gemini_billed(&answer, stated))
        }
        Kind::Ollama => {
            let answer: OllamaAnswer = serde_json::from_slice(body).ok()?;
            stated(&serde_json::to_value(answer).ok()?, provider)
        }
    }
}

/// Whether this is a refusal Anthropic does not bill: one before any output, in
/// a category it names as not billed, or in none. A category this does not know
/// is billed.
/// <https://platform.claude.com/docs/en/build-with-claude/refusals-and-fallback/pricing>
fn anthropic_bills_nothing(answer: &AnthropicAnswer) -> bool {
    let category = answer
        .stop_details
        .as_ref()
        .and_then(|details| details.category.as_str());
    answer.stop_reason == "refusal"
        && answer.content.as_ref().is_none_or(Vec::is_empty)
        && matches!(
            category,
            None | Some("cyber" | "cryptanalysis" | "general_harms")
        )
}

/// Whether OpenRouter insures this answer: one that ended in an error, or one
/// with no output and no finish reason.
/// <https://openrouter.ai/docs/guides/features/zero-completion-insurance>
fn openrouter_bills_nothing(answer: &OpenRouterAnswer, stated: &Usage) -> bool {
    let finish_reason = answer
        .choices
        .as_ref()
        .and_then(|choices| choices.first())
        .and_then(|choice| choice.finish_reason.as_str());
    match finish_reason {
        Some("error") => true,
        None | Some("") => stated.output_tokens == 0,
        Some(_) => false,
    }
}

/// What Gemini bills of `stated`: all of an answer that ended in one of its
/// standard ways, the prompt alone of one stopped for safety, and nothing of one
/// that ended in any other way, or of a prompt it blocked. Its rules name no
/// answer that gives neither reason, which is billed what it states.
/// <https://aistudio.google.com/docs/billing>
fn gemini_billed(answer: &GeminiAnswer, stated: Usage) -> Usage {
    let blocked = answer
        .prompt_feedback
        .as_ref()
        .is_some_and(|feedback| feedback.block_reason.is_string());
    let candidate = answer
        .candidates
        .as_ref()
        .and_then(|candidates| candidates.first());
    match candidate {
        Some(candidate) => match candidate.finish_reason.as_str() {
            None | Some("STOP" | "MAX_TOKENS" | "CONTINUATION") => stated,
            Some("SAFETY") => Usage {
                output_tokens: 0,
                reasoning_tokens: 0,
                total_tokens: stated.input_tokens,
                ..stated
            },
            Some(_) => Usage::new(),
        },
        None if blocked => Usage::new(),
        None => stated,
    }
}

/// The counts in the `usage` that `provider` states, as the numbers rig 0.37
/// gives for an answer it accepts, or `None` when it states neither an input, an
/// output nor a total.
///
/// Each is read on its own, so one that is missing or malformed does not hide
/// the others. They come from outside, so the arithmetic saturates: rig's own
/// panics in a debug build on counts that do not add up.
fn stated(usage: &Value, provider: &AgentModelProviderKind) -> Option<Usage> {
    use AgentModelProviderKind as Kind;
    let count = |field: &str| usage[field].as_u64();
    let detail = |group: &str, field: &str| usage[group][field].as_u64().unwrap_or(0);
    let mut read = Usage::new();
    let (input, output, total) = match provider {
        Kind::Anthropic => {
            read.cached_input_tokens = count("cache_read_input_tokens").unwrap_or(0);
            read.cache_creation_input_tokens = count("cache_creation_input_tokens").unwrap_or(0);
            (count("input_tokens"), count("output_tokens"), None)
        }
        Kind::OpenAiResponses => {
            read.cached_input_tokens = detail("input_tokens_details", "cached_tokens");
            read.reasoning_tokens = detail("output_tokens_details", "reasoning_tokens");
            (
                count("input_tokens"),
                count("output_tokens"),
                count("total_tokens"),
            )
        }
        Kind::OpenAiCompletions | Kind::AzureOpenAi | Kind::Custom(_) | Kind::OpenRouter => {
            // Rig reads no cached tokens from OpenRouter.
            if *provider != Kind::OpenRouter {
                read.cached_input_tokens = detail("prompt_tokens_details", "cached_tokens");
            }
            let (input, total) = (count("prompt_tokens"), count("total_tokens"));
            // Rig's output is what the total leaves over the prompt.
            let output = match total {
                Some(total) => Some(total.saturating_sub(input.unwrap_or(0))),
                None => count("completion_tokens"),
            };
            (input, output, total)
        }
        Kind::Gemini => {
            read.cached_input_tokens = count("cachedContentTokenCount").unwrap_or(0);
            read.reasoning_tokens = count("thoughtsTokenCount").unwrap_or(0);
            (
                count("promptTokenCount"),
                count("candidatesTokenCount"),
                count("totalTokenCount"),
            )
        }
        Kind::Ollama => (count("prompt_eval_count"), count("eval_count"), None),
    };
    if input.is_none() && output.is_none() && total.is_none() {
        return None;
    }
    read.input_tokens = input.unwrap_or(0);
    read.output_tokens = output.unwrap_or(0);
    // The two that count some tokens outside their input and output.
    let beside = match provider {
        Kind::Anthropic => read
            .cached_input_tokens
            .saturating_add(read.cache_creation_input_tokens),
        Kind::Gemini => read.reasoning_tokens,
        _ => 0,
    };
    read.total_tokens = total.unwrap_or_else(|| {
        read.input_tokens
            .saturating_add(read.output_tokens)
            .saturating_add(beside)
    });
    Some(read)
}
