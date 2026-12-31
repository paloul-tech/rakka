//! What a provider said an answer billed, read beside rig (issue #360).
//!
//! Rig 0.37 reads a provider's whole response, usage included, and then refuses
//! some of them: most often one with no text and no tool call. Its error has no
//! place for a usage, so an answer the provider billed would be charged to no
//! run. [`RigMeteredBackend`] keeps the response where rig got it, and reads
//! the counts from there.

use std::fmt;
use std::future::Future;
use std::sync::{Arc, Mutex, PoisonError};

use bytes::Bytes;
use rig_core::completion::Usage;
use rig_core::http_client::{
    self, HttpClientExt, LazyBody, MultipartForm, Request, Response, StreamingResponse,
};
use rig_core::providers::gemini::completion::gemini_api_types;
use rig_core::providers::openai::responses_api::ResponsesUsage;
use rig_core::providers::{anthropic, openai, openrouter};
use rig_core::wasm_compat::WasmCompatSend;
use serde::de::DeserializeOwned;
use serde::Deserialize;

use crate::model_profile::AgentModelProviderKind;

/// A rig HTTP backend that can say what the last answer it carried billed.
///
/// Rig refuses some answers a provider billed for, and its error does not say
/// what they cost. Build the provider's client over this wrapper, and read
/// [`Self::billed_usage`] when the call fails:
///
/// ```no_run
/// # use rakka_agent::rig::{ReqwestClient, RigMeteredBackend};
/// # use rakka_agent::AgentModelProviderKind;
/// # use rig_core::client::CompletionClient as _;
/// # use rig_core::completion::{CompletionModel as _, CompletionRequest};
/// # use rig_core::providers::anthropic;
/// # async fn call(key: &str, request: CompletionRequest) -> Result<(), Box<dyn std::error::Error>> {
/// let backend = RigMeteredBackend::new(ReqwestClient::new());
/// let client = anthropic::Client::builder()
///     .api_key(key)
///     .http_client(backend.clone())
///     .build()?;
/// if let Err(refused) = client.completion_model("a-model").completion(request).await {
///     // The tokens to charge for the refused answer, when it stated them.
///     let billed = backend.billed_usage(&AgentModelProviderKind::Anthropic);
/// }
/// # Ok(())
/// # }
/// ```
///
/// [`RigProviderAdapter`](super::RigProviderAdapter) does this for its own
/// calls. An [`AgentModelAdapter`](crate::AgentModelAdapter) of your own reports
/// what it read with [`AgentModelError::billed`](crate::AgentModelError::billed).
///
/// **Use one for each call.** Clones share the answer they hold, because rig
/// clones its backend, so two calls at once over one wrapper would read each
/// other's.
///
/// It holds the body of the last successful response until another request is
/// sent or it is dropped, and changes no request and no response. The answer to
/// a streamed or a multipart request is not held. The body is the model's own
/// words: it is never logged, and `Debug` prints neither it nor the backend.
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

    /// The tokens the last answer said it billed, read as `provider` states
    /// them: the same `Usage` rig gives for an answer it accepts.
    ///
    /// `None` when there is no answer, or it states no usage in that provider's
    /// form: nothing was sent, the provider refused the request, or the response
    /// was cut off. Only the counts are read, so an answer that is otherwise
    /// unreadable still says what it billed.
    #[must_use]
    pub fn billed_usage(&self, provider: &AgentModelProviderKind) -> Option<Usage> {
        stated_usage(&self.answer.get()?, provider)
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
        let sent = self.inner.send::<T, Bytes>(req);
        async move {
            let response = sent.await?;
            // A provider bills an answer, not a request it refused.
            let succeeded = response.status().is_success();
            Ok(response.map(|body| -> LazyBody<U> {
                Box::pin(async move {
                    let body = body.await?;
                    if succeeded {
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
        self.inner.send_multipart(req)
    }

    fn send_streaming<T>(
        &self,
        req: Request<T>,
    ) -> impl Future<Output = http_client::Result<StreamingResponse>> + WasmCompatSend
    where
        T: Into<Bytes> + WasmCompatSend,
    {
        self.answer.set(None);
        self.inner.send_streaming(req)
    }
}

/// The one field read of a response that states its usage in an object of its
/// own. Everything else in it is ignored, whatever its shape.
#[derive(Deserialize)]
struct Stated<T> {
    #[serde(alias = "usageMetadata")]
    usage: T,
}

/// The two counts Ollama states beside its answer.
#[derive(Deserialize)]
struct OllamaCounts {
    prompt_eval_count: Option<u64>,
    eval_count: Option<u64>,
}

fn decode<T: DeserializeOwned>(body: &[u8]) -> Option<T> {
    serde_json::from_slice(body).ok()
}

/// Reads the usage `provider` states in a response body, into the numbers rig
/// 0.37's own conversion gives for an answer it accepts.
///
/// The types are rig's. The arithmetic is not: rig's panics in a debug build,
/// and wraps in a release one, on counts that do not add up, and these come from
/// outside.
fn stated_usage(body: &[u8], provider: &AgentModelProviderKind) -> Option<Usage> {
    use AgentModelProviderKind as Kind;
    let mut usage = Usage::new();
    match provider {
        Kind::Anthropic => {
            let stated = decode::<Stated<anthropic::completion::Usage>>(body)?.usage;
            usage.input_tokens = stated.input_tokens;
            usage.output_tokens = stated.output_tokens;
            usage.cached_input_tokens = stated.cache_read_input_tokens.unwrap_or(0);
            usage.cache_creation_input_tokens = stated.cache_creation_input_tokens.unwrap_or(0);
            usage.total_tokens = usage
                .input_tokens
                .saturating_add(usage.cached_input_tokens)
                .saturating_add(usage.cache_creation_input_tokens)
                .saturating_add(usage.output_tokens);
        }
        Kind::OpenAiResponses => {
            let stated = decode::<Stated<ResponsesUsage>>(body)?.usage;
            usage.input_tokens = stated.input_tokens;
            usage.output_tokens = stated.output_tokens;
            usage.total_tokens = stated.total_tokens;
            usage.cached_input_tokens = stated
                .input_tokens_details
                .map_or(0, |details| details.cached_tokens);
            usage.reasoning_tokens = stated.output_tokens_details.reasoning_tokens;
        }
        Kind::OpenAiCompletions | Kind::AzureOpenAi | Kind::Custom(_) => {
            let stated = decode::<Stated<openai::completion::Usage>>(body)?.usage;
            usage.input_tokens = stated.prompt_tokens as u64;
            usage.total_tokens = stated.total_tokens as u64;
            usage.output_tokens = usage.total_tokens.saturating_sub(usage.input_tokens);
            usage.cached_input_tokens = stated
                .prompt_tokens_details
                .map_or(0, |details| details.cached_tokens as u64);
        }
        Kind::OpenRouter => {
            let stated = decode::<Stated<openrouter::Usage>>(body)?.usage;
            usage.input_tokens = stated.prompt_tokens as u64;
            usage.total_tokens = stated.total_tokens as u64;
            usage.output_tokens = usage.total_tokens.saturating_sub(usage.input_tokens);
        }
        Kind::Gemini => {
            let stated = decode::<Stated<gemini_api_types::UsageMetadata>>(body)?.usage;
            let count = |stated: i32| u64::try_from(stated).unwrap_or(0);
            usage.input_tokens = count(stated.prompt_token_count);
            usage.output_tokens = stated.candidates_token_count.map_or(0, count);
            usage.cached_input_tokens = stated.cached_content_token_count.map_or(0, count);
            usage.reasoning_tokens = stated.thoughts_token_count.map_or(0, count);
            usage.total_tokens = count(stated.total_token_count);
        }
        Kind::Ollama => {
            let stated = decode::<OllamaCounts>(body)?;
            if stated.prompt_eval_count.is_none() && stated.eval_count.is_none() {
                return None;
            }
            usage.input_tokens = stated.prompt_eval_count.unwrap_or(0);
            usage.output_tokens = stated.eval_count.unwrap_or(0);
            usage.total_tokens = usage.input_tokens.saturating_add(usage.output_tokens);
        }
    }
    Some(usage)
}
