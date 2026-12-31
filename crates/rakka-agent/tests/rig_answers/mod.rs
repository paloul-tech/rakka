//! A provider that answers from memory, and one answer from each provider Rakka
//! supports, for the tests of the Rig adapters.
#![allow(dead_code)]

use std::collections::BTreeMap;
use std::fmt::Debug;
use std::future::Future;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use rakka_agent::rig::RigProviderAdapter;
use rakka_agent::{
    AgentContextSnapshotId, AgentContextSnapshotRef, AgentModelCapabilities, AgentModelProfile,
    AgentModelProfileId, AgentModelProviderKind, AgentModelRequest, AgentModelUsage,
    AgentRevisionNumber, AgentSamplingSettings,
};
use rakka_agent_workflow::AgentEphemeralCredential;
use rig_core::http_client::{
    self, HttpClientExt, LazyBody, MultipartForm, Request, Response, StreamingResponse,
};
use rig_core::wasm_compat::WasmCompatSend;
use serde_json::{json, Value};

/// A response's status and body.
pub type Reply = (u16, Vec<u8>);

/// A provider that answers every request with the next of its responses, and
/// the last of them from then on.
#[derive(Clone, Default, Debug)]
pub struct Canned {
    responses: Arc<Mutex<Vec<Reply>>>,
    /// The body of each request that was sent.
    pub sent: Arc<Mutex<Vec<Bytes>>>,
    pub multipart: Arc<AtomicUsize>,
    pub streaming: Arc<AtomicUsize>,
}

impl Canned {
    pub fn answering(body: &Value) -> Self {
        Self::then([(200, body.to_string())])
    }

    pub fn then<const N: usize>(responses: [(u16, impl Into<Vec<u8>>); N]) -> Self {
        let responses = responses.map(|(status, body)| (status, body.into()));
        Self {
            responses: Arc::new(Mutex::new(responses.into())),
            ..Self::default()
        }
    }

    pub fn sends(&self) -> usize {
        self.sent.lock().expect("not poisoned").len()
    }
}

/// What a backend answers when it has nothing to answer with.
pub fn unreachable() -> http_client::Error {
    http_client::Error::Instance("nothing is listening".into())
}

impl HttpClientExt for Canned {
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
        self.sent
            .lock()
            .expect("not poisoned")
            .push(req.into_body().into());
        let mut responses = self.responses.lock().expect("not poisoned");
        let answer = if responses.len() > 1 {
            Some(responses.remove(0))
        } else {
            responses.first().cloned()
        };
        async move {
            let (status, body) = answer.ok_or_else(unreachable)?;
            let body: LazyBody<U> = Box::pin(async move { Ok(U::from(Bytes::from(body))) });
            Response::builder()
                .status(status)
                .header("x-request-id", "req-1")
                .body(body)
                .map_err(http_client::Error::Protocol)
        }
    }

    fn send_multipart<U>(
        &self,
        _: Request<MultipartForm>,
    ) -> impl Future<Output = http_client::Result<Response<LazyBody<U>>>> + WasmCompatSend + 'static
    where
        U: From<Bytes>,
        U: WasmCompatSend + 'static,
    {
        self.multipart.fetch_add(1, Ordering::SeqCst);
        async move { Err(unreachable()) }
    }

    fn send_streaming<T>(
        &self,
        _: Request<T>,
    ) -> impl Future<Output = http_client::Result<StreamingResponse>> + WasmCompatSend
    where
        T: Into<Bytes> + WasmCompatSend,
    {
        self.streaming.fetch_add(1, Ordering::SeqCst);
        async move { Err(unreachable()) }
    }
}

pub fn adapter<H>(provider: AgentModelProviderKind, backend: H) -> RigProviderAdapter<H>
where
    H: HttpClientExt + Clone + Debug + Default + 'static,
{
    RigProviderAdapter::new(
        AgentModelProfile {
            profile_id: AgentModelProfileId::new("fake").expect("id"),
            revision: AgentRevisionNumber::INITIAL,
            provider,
            model: "fake-model".to_string(),
            base_url: Some("http://provider.invalid".to_string()),
            credential_binding: None,
            default_sampling: AgentSamplingSettings::default(),
            capabilities: AgentModelCapabilities { tool_calls: true },
            attributes: BTreeMap::new(),
        },
        backend,
    )
    .expect("the profile is valid")
}

pub fn request() -> AgentModelRequest {
    AgentModelRequest::new(
        AgentContextSnapshotRef::new(
            AgentContextSnapshotId::new("context").expect("ref"),
            AgentRevisionNumber::INITIAL,
        ),
        1,
    )
    // Rig refuses an Anthropic request without it.
    .with_sampling(AgentSamplingSettings {
        temperature_milli: None,
        top_p_milli: None,
        max_output_tokens: Some(256),
    })
}

pub fn key() -> AgentEphemeralCredential {
    AgentEphemeralCredential::api_key("x-api-key", "k")
}

pub fn chat_completion(message: Value, finish_reason: &str, usage: Value) -> Value {
    json!({
        "id": "chatcmpl-1",
        "object": "chat.completion",
        "created": 1,
        "model": "fake-model",
        "choices": [{ "index": 0, "message": message, "finish_reason": finish_reason }],
        "usage": usage,
    })
}

/// A provider's answer with a text, and its answer when the model spent its
/// whole output limit and wrote nothing. Both state the same usage, which is
/// `billed`.
pub struct Answers {
    pub provider: AgentModelProviderKind,
    pub text: Value,
    pub empty: Value,
    pub billed: AgentModelUsage,
}

/// Tokens as the Rig adapters report them: no provider response has a cost.
pub const fn tokens(input: u64, output: u64, cached: u64, reasoning: u64) -> AgentModelUsage {
    AgentModelUsage {
        input_tokens: input,
        output_tokens: output,
        cost_micros: 0,
        cached_input_tokens: if cached == 0 { None } else { Some(cached) },
        reasoning_tokens: if reasoning == 0 {
            None
        } else {
            Some(reasoning)
        },
    }
}

/// One of the providers that answer in OpenAI's Chat Completions shape.
pub fn chat_completions(provider: AgentModelProviderKind) -> Answers {
    let usage = json!({
        "prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15,
        "prompt_tokens_details": { "cached_tokens": 3 },
    });
    Answers {
        provider,
        text: chat_completion(
            json!({ "role": "assistant", "content": "hello" }),
            "stop",
            usage.clone(),
        ),
        empty: chat_completion(
            json!({ "role": "assistant", "content": "" }),
            "length",
            usage,
        ),
        billed: tokens(10, 5, 3, 0),
    }
}

pub fn every_provider() -> Vec<Answers> {
    let anthropic = |content: Value, stop_reason: &str| {
        json!({
            "id": "msg_1", "type": "message", "role": "assistant", "model": "fake-model",
            "content": content, "stop_reason": stop_reason, "stop_sequence": null,
            "usage": {
                "input_tokens": 10, "output_tokens": 5,
                "cache_read_input_tokens": 3, "cache_creation_input_tokens": 2,
            },
        })
    };
    let responses = |output: Value, status: &str| {
        json!({
            "id": "resp_1", "object": "response", "created_at": 1, "status": status,
            "model": "fake-model", "output": output,
            "usage": {
                "input_tokens": 10, "input_tokens_details": { "cached_tokens": 3 },
                "output_tokens": 5, "output_tokens_details": { "reasoning_tokens": 4 },
                "total_tokens": 15,
            },
        })
    };
    let openrouter = |content: Value, finish_reason: &str| {
        chat_completion(
            json!({ "role": "assistant", "content": content }),
            finish_reason,
            // No `completion_tokens`, which rig takes as 0, and cached ones,
            // which it does not read from this provider.
            json!({
                "prompt_tokens": 10, "total_tokens": 15, "cost": 0.01,
                "prompt_tokens_details": { "cached_tokens": 3 },
            }),
        )
    };
    let gemini = |candidate: Value| {
        json!({
            "responseId": "r1", "modelVersion": "fake-model", "candidates": [candidate],
            "usageMetadata": {
                "promptTokenCount": 10, "cachedContentTokenCount": 3,
                "candidatesTokenCount": 1, "thoughtsTokenCount": 4, "totalTokenCount": 15,
            },
        })
    };
    let ollama = |content: &str| {
        json!({
            "model": "fake-model", "created_at": "2026-12-30T00:00:00Z",
            "message": { "role": "assistant", "content": content },
            "done": true, "done_reason": "length", "prompt_eval_count": 10, "eval_count": 5,
        })
    };
    vec![
        Answers {
            provider: AgentModelProviderKind::Anthropic,
            text: anthropic(json!([{ "type": "text", "text": "hello" }]), "end_turn"),
            empty: anthropic(json!([]), "max_tokens"),
            billed: tokens(15, 5, 3, 0),
        },
        Answers {
            provider: AgentModelProviderKind::OpenAiResponses,
            text: responses(
                json!([{
                    "type": "message", "id": "msg_1", "role": "assistant", "status": "completed",
                    "content": [{ "type": "output_text", "text": "hello", "annotations": [] }],
                }]),
                "completed",
            ),
            empty: responses(json!([]), "incomplete"),
            billed: tokens(10, 5, 3, 4),
        },
        chat_completions(AgentModelProviderKind::OpenAiCompletions),
        chat_completions(AgentModelProviderKind::AzureOpenAi),
        chat_completions(AgentModelProviderKind::Custom("gateway".to_string())),
        Answers {
            provider: AgentModelProviderKind::OpenRouter,
            text: openrouter(json!("hello"), "stop"),
            // Rig takes an empty text from this one, and refuses no text.
            empty: openrouter(Value::Null, "length"),
            billed: tokens(10, 5, 0, 0),
        },
        Answers {
            provider: AgentModelProviderKind::Gemini,
            text: gemini(json!({
                "content": { "role": "model", "parts": [{ "text": "hello" }] },
                "finishReason": "STOP", "index": 0,
            })),
            empty: gemini(json!({ "finishReason": "MAX_TOKENS", "index": 0 })),
            // Thoughts are in the total and not in the answer's own count.
            billed: tokens(14, 1, 3, 4),
        },
        Answers {
            provider: AgentModelProviderKind::Ollama,
            text: ollama("hello"),
            empty: ollama(""),
            billed: tokens(10, 5, 0, 0),
        },
    ]
}
