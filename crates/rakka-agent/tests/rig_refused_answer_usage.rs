//! An answer the rig library refuses is charged what it billed (issue #360).
//!
//! Rig refuses some answers before Rakka's adapter sees them, most often one
//! with no text and no tool call, and its error has no place for a usage. The
//! provider bills most of them all the same. The adapter reads the tokens from the
//! response beside rig, through the HTTP backend it wraps, and leaves out what the
//! provider's published rules say it does not bill.
//!
//! The backend here answers from memory; `rig_provider_fake_endpoint.rs` proves
//! the same over rig's own client. How a failure's usage reaches the run is in
//! `refused_answer_cost.rs`.
#![cfg(feature = "rig")]

mod common;

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use common::*;
use rakka_agent::rig::{agent_model_usage, RigMeteredBackend, RigProviderAdapter};
use rakka_agent::testkit::DeterministicModelAdapter;
use rakka_agent::{
    load_agent_run_state, load_agent_task_state, AgentContextSnapshotId, AgentContextSnapshotRef,
    AgentEffectSpec, AgentModelAdapter, AgentModelCapabilities, AgentModelError, AgentModelProfile,
    AgentModelProfileId, AgentModelProviderKind, AgentModelRequest, AgentModelUsage,
    AgentRevisionNumber, AgentRunStatus, AgentSamplingSettings, AgentSchemaPolicy,
    AgentToolAuthority,
};
use rakka_agent_workflow::AgentEphemeralCredential;
use rig_core::completion::Usage;
use rig_core::http_client::{
    self, HttpClientExt, LazyBody, MultipartForm, Request, Response, StreamingResponse,
};
use rig_core::wasm_compat::WasmCompatSend;
use serde_json::{json, Value};

/// A response's status and body.
type Reply = (u16, Vec<u8>);

/// A provider that answers every request with the next of its responses, and
/// the last of them from then on.
#[derive(Clone, Default, Debug)]
struct Canned {
    responses: Arc<Mutex<Vec<Reply>>>,
    /// The body of each request that was sent.
    sent: Arc<Mutex<Vec<Bytes>>>,
    multipart: Arc<AtomicUsize>,
    streaming: Arc<AtomicUsize>,
}

impl Canned {
    fn answering(body: &Value) -> Self {
        Self::then([(200, body.to_string())])
    }

    fn then<const N: usize>(responses: [(u16, impl Into<Vec<u8>>); N]) -> Self {
        let responses = responses.map(|(status, body)| (status, body.into()));
        Self {
            responses: Arc::new(Mutex::new(responses.into())),
            ..Self::default()
        }
    }

    fn sends(&self) -> usize {
        self.sent.lock().expect("not poisoned").len()
    }
}

/// What a backend answers when it has nothing to answer with.
fn unreachable() -> http_client::Error {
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

fn adapter(provider: AgentModelProviderKind, backend: Canned) -> RigProviderAdapter<Canned> {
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

fn request() -> AgentModelRequest {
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

fn key() -> AgentEphemeralCredential {
    AgentEphemeralCredential::api_key("x-api-key", "k")
}

/// What one call to `provider` over `backend` fails with.
async fn failure(provider: &AgentModelProviderKind, backend: Canned) -> AgentModelError {
    adapter(provider.clone(), backend)
        .call_with(&request(), Some(&key()))
        .await
        .expect_err("the answer is refused")
}

fn chat_completion(message: Value, finish_reason: &str, usage: Value) -> Value {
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
struct Answers {
    provider: AgentModelProviderKind,
    text: Value,
    empty: Value,
    billed: AgentModelUsage,
}

/// Tokens as the Rig adapters report them: no provider response has a cost.
const fn tokens(input: u64, output: u64, cached: u64, reasoning: u64) -> AgentModelUsage {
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
fn chat_completions(provider: AgentModelProviderKind) -> Answers {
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

fn every_provider() -> Vec<Answers> {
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

#[tokio::test]
async fn an_answer_rig_refuses_bills_what_the_same_usage_bills_on_one_it_takes() {
    for answers in every_provider() {
        let label = answers.provider.as_label();
        let turn = adapter(answers.provider.clone(), Canned::answering(&answers.text))
            .call_with(&request(), Some(&key()))
            .await
            .unwrap_or_else(|error| panic!("{label} answers: {error}"));
        assert_eq!(turn.usage, answers.billed, "{label}, a text");

        let error = failure(&answers.provider, Canned::answering(&answers.empty)).await;
        assert_eq!(error.usage(), Some(answers.billed), "{label}, no answer");
        assert_eq!(error.code(), "model-provider-failed", "{label}");
        assert_eq!(
            error.to_string(),
            error.failure().to_string(),
            "{label}: the bill changes nothing the run records of the failure"
        );
    }
}

/// The output limit cut the arguments off, so rig cannot decode the response.
#[tokio::test]
async fn tool_arguments_cut_off_by_the_output_limit_are_billed() {
    let answer = chat_completion(
        json!({
            "role": "assistant", "content": null,
            "tool_calls": [{
                "id": "call_1", "type": "function",
                "function": { "name": "search_kb", "arguments": "{\"q\":\"refu" },
            }],
        }),
        "length",
        json!({ "prompt_tokens": 10, "completion_tokens": 256, "total_tokens": 266 }),
    );

    let error = failure(
        &AgentModelProviderKind::OpenAiCompletions,
        Canned::answering(&answer),
    )
    .await;

    assert_eq!(error.usage(), Some(tokens(10, 256, 0, 0)));
}

/// The Responses API fails the same way.
#[tokio::test]
async fn a_response_with_arguments_cut_off_is_billed() {
    let answer = json!({
        "id": "resp_1", "object": "response", "created_at": 1, "status": "incomplete",
        "model": "fake-model",
        "output": [{
            "type": "function_call", "id": "fc_1", "call_id": "call_1", "status": "incomplete",
            "name": "search_kb", "arguments": "{\"q\":\"refu",
        }],
        "usage": {
            "input_tokens": 10, "output_tokens": 256, "total_tokens": 266,
            "output_tokens_details": { "reasoning_tokens": 0 },
        },
    });

    let error = failure(
        &AgentModelProviderKind::OpenAiResponses,
        Canned::answering(&answer),
    )
    .await;

    assert_eq!(error.usage(), Some(tokens(10, 256, 0, 0)));
}

const NOTHING: AgentModelUsage = tokens(0, 0, 0, 0);

/// Anthropic states a refusal's tokens whether or not it bills them. Which it
/// bills is on its "Refusals and fallback pricing" page.
#[tokio::test]
async fn a_refusal_is_charged_only_in_the_categories_anthropic_bills() {
    let billed = tokens(20_000, 1, 0, 0);
    let categories = [
        (json!({ "type": "refusal", "category": "cyber" }), NOTHING),
        (
            json!({ "type": "refusal", "category": "cryptanalysis" }),
            NOTHING,
        ),
        (
            json!({ "type": "refusal", "category": "general_harms" }),
            NOTHING,
        ),
        (json!({ "type": "refusal", "category": null }), NOTHING),
        (Value::Null, NOTHING),
        (json!({ "type": "refusal", "category": "bio" }), billed),
        (
            json!({ "type": "refusal", "category": "frontier_llm" }),
            billed,
        ),
        (
            json!({ "type": "refusal", "category": "reasoning_extraction" }),
            billed,
        ),
        (
            json!({ "type": "refusal", "category": "one-of-next-year" }),
            billed,
        ),
    ];
    for (stop_details, expected) in categories {
        let answer = json!({
            "id": "msg_1", "type": "message", "role": "assistant", "model": "fake-model",
            "content": [], "stop_reason": "refusal", "stop_sequence": null,
            "stop_details": stop_details,
            "usage": { "input_tokens": 20_000, "output_tokens": 1 },
        });
        let error = failure(
            &AgentModelProviderKind::Anthropic,
            Canned::answering(&answer),
        )
        .await;
        assert_eq!(error.usage(), Some(expected), "{stop_details}");
    }
}

/// A refusal partway through is billed in every category. Rig takes this one,
/// and the adapter refuses it, because all it holds is a thought.
#[tokio::test]
async fn a_refusal_partway_through_an_answer_is_charged() {
    let answer = json!({
        "id": "msg_1", "type": "message", "role": "assistant", "model": "fake-model",
        "content": [{ "type": "thinking", "thinking": "hm", "signature": "s" }],
        "stop_reason": "refusal", "stop_sequence": null,
        "stop_details": { "type": "refusal", "category": "cyber" },
        "usage": { "input_tokens": 10, "output_tokens": 5 },
    });

    let error = failure(
        &AgentModelProviderKind::Anthropic,
        Canned::answering(&answer),
    )
    .await;

    assert_eq!(error.usage(), Some(tokens(10, 5, 0, 0)));
}

/// Google's billing page: "Am I charged for failed, blocked, or canceled
/// requests?".
#[tokio::test]
async fn a_gemini_answer_is_charged_as_its_finish_reason_is_billed() {
    let reasons = [
        ("STOP", tokens(14, 1, 3, 4)),
        ("MAX_TOKENS", tokens(14, 1, 3, 4)),
        ("CONTINUATION", tokens(14, 1, 3, 4)),
        // The prompt, and nothing the model wrote or thought.
        ("SAFETY", tokens(10, 0, 3, 0)),
        ("PROHIBITED_CONTENT", NOTHING),
        ("RECITATION", NOTHING),
        ("MALFORMED_FUNCTION_CALL", NOTHING),
        ("OTHER", NOTHING),
        ("ONE_OF_NEXT_YEAR", NOTHING),
    ];
    let usage = json!({
        "promptTokenCount": 10, "cachedContentTokenCount": 3,
        "candidatesTokenCount": 1, "thoughtsTokenCount": 4, "totalTokenCount": 15,
    });
    for (reason, expected) in reasons {
        let answer = json!({
            "responseId": "r1", "candidates": [{ "finishReason": reason, "index": 0 }],
            "usageMetadata": usage,
        });
        let error = failure(&AgentModelProviderKind::Gemini, Canned::answering(&answer)).await;
        assert_eq!(error.usage(), Some(expected), "{reason}");
    }

    let blocked = json!({
        "responseId": "r1", "candidates": [],
        "promptFeedback": { "blockReason": "SAFETY" }, "usageMetadata": usage,
    });
    let error = failure(&AgentModelProviderKind::Gemini, Canned::answering(&blocked)).await;
    assert_eq!(error.usage(), Some(NOTHING), "the prompt was blocked");

    // Google's rule names no such answer, so it is charged as stated.
    for candidates in [json!([]), Value::Null, json!([{ "index": 0 }])] {
        let answer = json!({
            "responseId": "r1", "candidates": candidates, "usageMetadata": usage,
        });
        let error = failure(&AgentModelProviderKind::Gemini, Canned::answering(&answer)).await;
        assert_eq!(error.usage(), Some(tokens(14, 1, 3, 4)), "{answer}");
    }
}

/// Rig takes this answer, and Rakka's adapter refuses it: it only thinks. What
/// it billed is the same question.
#[tokio::test]
async fn an_answer_the_adapter_refuses_is_charged_by_the_same_rules() {
    for (reason, expected) in [("MAX_TOKENS", tokens(14, 1, 0, 4)), ("OTHER", NOTHING)] {
        let answer = json!({
            "responseId": "r1",
            "candidates": [{
                "content": { "role": "model", "parts": [{ "text": "hm", "thought": true }] },
                "finishReason": reason, "index": 0,
            }],
            "usageMetadata": {
                "promptTokenCount": 10, "candidatesTokenCount": 1, "thoughtsTokenCount": 4,
                "totalTokenCount": 15,
            },
        });
        let error = failure(&AgentModelProviderKind::Gemini, Canned::answering(&answer)).await;
        assert!(
            error.to_string().contains("does not record"),
            "{reason}: the adapter refused it: {error}"
        );
        assert_eq!(error.usage(), Some(expected), "{reason}");
    }
}

/// OpenRouter's "Zero Completion Insurance" page.
#[tokio::test]
async fn an_openrouter_answer_it_insures_is_not_charged() {
    let cases = [
        (json!("error"), 0, NOTHING),
        (json!("error"), 5, NOTHING),
        (Value::Null, 0, NOTHING),
        (json!(""), 0, NOTHING),
        (Value::Null, 5, tokens(10, 5, 0, 0)),
        (json!("length"), 0, tokens(10, 0, 0, 0)),
    ];
    for (finish_reason, output, expected) in cases {
        let answer = json!({
            "id": "gen-1", "object": "chat.completion", "created": 1, "model": "fake-model",
            "choices": [{
                "index": 0, "message": { "role": "assistant", "content": null },
                "finish_reason": finish_reason,
            }],
            "usage": {
                "prompt_tokens": 10, "completion_tokens": output, "total_tokens": 10 + output,
            },
        });
        let error = failure(
            &AgentModelProviderKind::OpenRouter,
            Canned::answering(&answer),
        )
        .await;
        assert_eq!(
            error.usage(),
            Some(expected),
            "{finish_reason} after {output}"
        );
    }
}

/// Rig cannot read these for something beside the counts, or for a count it
/// wants and the provider left out. The tokens are stated all the same.
#[tokio::test]
async fn a_field_rig_cannot_read_does_not_hide_the_counts() {
    let gemini = |usage: Value| {
        let mut answer = json!({
            "responseId": "r1", "candidates": [{ "finishReason": "MAX_TOKENS", "index": 0 }],
        });
        for (key, value) in usage.as_object().expect("an object") {
            answer[key] = value.clone();
        }
        (AgentModelProviderKind::Gemini, answer)
    };
    let cases = [
        gemini(json!({ "usageMetadata": {
            "promptTokenCount": 10, "candidatesTokenCount": 5, "totalTokenCount": 15,
            "trafficType": "ON_DEMAND_PRIORITY",
        }})),
        gemini(json!({ "usageMetadata": {
            "promptTokenCount": 10, "candidatesTokenCount": 5, "totalTokenCount": 15,
        }, "usage": {} })),
        gemini(json!({ "usageMetadata": {
            "promptTokenCount": 10, "candidatesTokenCount": 5,
        }})),
        (
            AgentModelProviderKind::OpenRouter,
            chat_completion(
                json!({ "role": "assistant", "content": null }),
                "length",
                json!({ "prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15, "cost": null }),
            ),
        ),
        (
            AgentModelProviderKind::OpenAiCompletions,
            chat_completion(
                json!({ "role": "assistant", "content": "" }),
                "length",
                json!({ "prompt_tokens": 10, "completion_tokens": 5 }),
            ),
        ),
        (
            AgentModelProviderKind::OpenAiResponses,
            json!({
                "id": "resp_1", "object": "response", "created_at": 1, "status": "incomplete",
                "model": "fake-model", "output": [],
                "usage": { "input_tokens": 10, "output_tokens": 5 },
            }),
        ),
    ];
    for (provider, answer) in cases {
        let error = failure(&provider, Canned::answering(&answer)).await;
        assert_eq!(error.usage(), Some(tokens(10, 5, 0, 0)), "{answer}");

        let (provider, answer) = gemini(json!({ "usageMetadata": {
            "promptTokenCount": 10, "candidatesTokenCount": 1, "thoughtsTokenCount": 4,
        }}));
        let error = failure(&provider, Canned::answering(&answer)).await;
        assert_eq!(
            error.usage(),
            Some(tokens(14, 1, 0, 4)),
            "thoughts, no total"
        );
    }
}

/// Text JSON allows and Rust's strings do not, as when an answer is cut in the
/// middle of an emoji, a number too large, and a text that is not UTF-8. Rig
/// refuses each of them from OpenRouter, and none is in the usage.
#[tokio::test]
async fn an_unreadable_text_does_not_hide_the_counts() {
    let usage = r#""usage":{"prompt_tokens":10,"completion_tokens":5,"total_tokens":15}"#;
    let texts: [&[u8]; 3] = [br#""half an emoji \ud83d""#, b"1e999", b"\"not \xff text\""];
    for text in texts {
        let body = [
            br#"{"id":"1","object":"chat.completion","created":1,"model":"m","choices":[{"index":0,"message":{"role":"assistant","content":"#,
            text,
            br#"},"finish_reason":"length"}],"#,
            usage.as_bytes(),
            b"}",
        ]
        .concat();
        let shown = String::from_utf8_lossy(text).to_string();
        let backend = Canned::then([(200, body)]);
        for provider in [
            AgentModelProviderKind::OpenAiCompletions,
            AgentModelProviderKind::OpenRouter,
        ] {
            let metered = RigMeteredBackend::new(backend.clone());
            exchange(&metered, "one").await.expect("answers");
            assert_eq!(
                stated(&metered, &provider),
                Some((10, 5)),
                "{provider:?}: {shown}"
            );
        }
        let error = failure(&AgentModelProviderKind::OpenRouter, backend).await;
        assert_eq!(error.usage(), Some(tokens(10, 5, 0, 0)), "{shown}");
    }
}

/// Some gateways send `null` for an empty list.
#[tokio::test]
async fn a_list_that_is_null_does_not_hide_the_counts() {
    let cases = [
        (
            AgentModelProviderKind::OpenRouter,
            json!({ "choices": null, "usage": { "prompt_tokens": 10, "total_tokens": 15 } }),
        ),
        (
            AgentModelProviderKind::Anthropic,
            json!({ "content": null, "usage": { "input_tokens": 10, "output_tokens": 5 } }),
        ),
    ];
    for (provider, answer) in cases {
        let error = failure(&provider, Canned::answering(&answer)).await;
        assert_eq!(error.usage(), Some(tokens(10, 5, 0, 0)), "{answer}");
    }
}

/// An application that calls rig itself charges through the same conversion,
/// or it would miss what a provider counts outside its input and output.
#[tokio::test]
async fn the_public_conversion_charges_every_billed_token() {
    let answer = json!({
        "candidates": [{ "finishReason": "MAX_TOKENS" }],
        "usageMetadata": {
            "promptTokenCount": 10, "thoughtsTokenCount": 4000, "totalTokenCount": 4010,
        },
    });
    let metered = RigMeteredBackend::new(Canned::answering(&answer));
    exchange(&metered, "one").await.expect("answers");

    let usage = metered
        .billed_usage(&AgentModelProviderKind::Gemini)
        .expect("the answer states its usage");
    assert_eq!((usage.input_tokens, usage.output_tokens), (10, 0));
    assert_eq!(agent_model_usage(&usage), tokens(4010, 0, 0, 4000));
}

/// A call that no provider billed, or none that says so, claims no bill.
#[tokio::test]
async fn a_failure_with_no_stated_usage_says_nothing() {
    for answers in every_provider() {
        let label = answers.provider.as_label();
        let provider = &answers.provider;

        let mut silent = answers.empty.clone();
        for field in ["usage", "usageMetadata", "prompt_eval_count", "eval_count"] {
            silent.as_object_mut().expect("an object").remove(field);
        }
        let error = failure(provider, Canned::answering(&silent)).await;
        assert_eq!(error.usage(), None, "{label}: no usage in the answer");

        let whole = answers.text.to_string();
        let cut = Canned::then([(200, whole[..whole.len() - 1].to_string())]);
        let error = failure(provider, cut).await;
        assert_eq!(error.usage(), None, "{label}: the response was cut off");

        let refused = Canned::then([(400, answers.empty.to_string())]);
        let error = failure(provider, refused).await;
        assert_eq!(error.usage(), None, "{label}: the request was refused");

        let error = failure(provider, Canned::default()).await;
        assert_eq!(error.usage(), None, "{label}: nothing answered");
    }

    let backend = Canned::default();
    let error = adapter(AgentModelProviderKind::Anthropic, backend.clone())
        .call_with(&request(), None)
        .await
        .expect_err("it needs a credential");
    assert_eq!(error.usage(), None, "nothing was sent");
    assert_eq!(backend.sends(), 0);
}

/// One adapter makes many calls. Each is billed for its own answer.
#[tokio::test]
async fn a_call_is_not_billed_for_the_answer_before_it() {
    let answers = chat_completions(AgentModelProviderKind::OpenAiCompletions);
    let backend = Canned::then([
        (200, answers.empty.to_string()),
        (503, "{}".to_string()),
        (200, answers.text.to_string()),
    ]);
    let adapter = adapter(answers.provider, backend);
    let call = || async { adapter.call_with(&request(), Some(&key())).await };

    let first = call().await.expect_err("the answer is empty");
    assert_eq!(first.usage(), Some(answers.billed));
    let second = call().await.expect_err("the provider is unavailable");
    assert_eq!(second.usage(), None);
    let third = call().await.expect("answers");
    assert_eq!(third.usage, answers.billed);
}

/// Sends `body` through `backend` and reads the whole response, as rig does.
async fn exchange<H: HttpClientExt>(
    backend: &H,
    body: &str,
) -> http_client::Result<(u16, Option<String>, Vec<u8>)> {
    let request = Request::post("http://provider.invalid/v1")
        .body(body.to_string())
        .expect("the request is valid");
    let response = backend.send::<String, Vec<u8>>(request).await?;
    let status = response.status().as_u16();
    let header = response
        .headers()
        .get("x-request-id")
        .and_then(|value| value.to_str().ok())
        .map(str::to_string);
    Ok((status, header, response.into_body().await?))
}

#[tokio::test]
async fn the_wrapper_changes_no_request_and_no_response() {
    let canned = Canned::then([(200, "first".to_string()), (429, "second".to_string())]);
    let metered = RigMeteredBackend::new(canned.clone());

    let first = exchange(&metered, "one").await.expect("answers");
    assert_eq!(first, (200, Some("req-1".to_string()), b"first".to_vec()));
    let second = exchange(&metered, "two").await.expect("answers");
    assert_eq!(second, (429, Some("req-1".to_string()), b"second".to_vec()));
    assert_eq!(*canned.sent.lock().expect("not poisoned"), ["one", "two"]);
}

/// What `metered` says its last answer billed, input and output.
fn stated<H>(
    metered: &RigMeteredBackend<H>,
    provider: &AgentModelProviderKind,
) -> Option<(u64, u64)> {
    metered
        .billed_usage(provider)
        .map(|usage: Usage| (usage.input_tokens, usage.output_tokens))
}

/// Rig clones its backend, so the caller reads the answer through its own copy.
#[tokio::test]
async fn the_wrapper_holds_the_last_answer_and_shares_it_with_its_clones() {
    let provider = AgentModelProviderKind::OpenAiCompletions;
    let usage = |prompt: u64, total: u64| {
        json!({ "usage": { "prompt_tokens": prompt, "total_tokens": total } }).to_string()
    };
    let canned = Canned::then([
        (200, usage(10, 15)),
        (200, usage(20, 26)),
        (500, usage(1, 2)),
    ]);
    let metered = RigMeteredBackend::new(canned);
    let rigs = metered.clone();
    assert_eq!(stated(&metered, &provider), None, "nothing was sent");

    exchange(&rigs, "one").await.expect("answers");
    assert_eq!(stated(&metered, &provider), Some((10, 5)));
    assert_eq!(
        stated(&metered, &AgentModelProviderKind::Gemini),
        None,
        "another provider's shape"
    );
    exchange(&rigs, "two").await.expect("answers");
    assert_eq!(stated(&metered, &provider), Some((20, 6)), "the last one");
    exchange(&rigs, "three").await.expect("answers");
    assert_eq!(stated(&metered, &provider), None, "a refused request");
}

/// A request in flight, or one that never answered, has no bill yet.
#[tokio::test]
async fn a_new_request_of_any_kind_forgets_the_answer_before_it() {
    let answers = chat_completions(AgentModelProviderKind::OpenAiCompletions);
    let canned = Canned::answering(&answers.empty);
    let metered = RigMeteredBackend::new(canned.clone());
    let post = || Request::post("http://provider.invalid/v1");

    exchange(&metered, "one").await.expect("answers");
    assert_eq!(stated(&metered, &answers.provider), Some((10, 5)));
    let request = post().body("two".to_string()).expect("valid");
    drop(metered.send::<String, Vec<u8>>(request));
    assert_eq!(stated(&metered, &answers.provider), None, "in flight");

    exchange(&metered, "three").await.expect("answers");
    assert_eq!(stated(&metered, &answers.provider), Some((10, 5)));
    let form = post().body(MultipartForm::new()).expect("valid");
    assert!(metered.send_multipart::<Vec<u8>>(form).await.is_err());
    assert_eq!(canned.multipart.load(Ordering::SeqCst), 1);
    assert_eq!(stated(&metered, &answers.provider), None, "multipart");

    exchange(&metered, "four").await.expect("answers");
    assert_eq!(stated(&metered, &answers.provider), Some((10, 5)));
    let stream = post().body("five".to_string()).expect("valid");
    assert!(metered.send_streaming(stream).await.is_err());
    assert_eq!(canned.streaming.load(Ordering::SeqCst), 1);
    assert_eq!(stated(&metered, &answers.provider), None, "streamed");
}

/// The counts come from outside. Rig's own arithmetic panics on some of these
/// in a debug build.
#[tokio::test]
async fn counts_that_make_no_sense_do_not_panic() {
    let max = u64::MAX;
    let cases = [
        (
            AgentModelProviderKind::OpenAiCompletions,
            json!({ "usage": { "prompt_tokens": 10, "total_tokens": 4 } }),
            Some((10, 0)),
        ),
        (
            AgentModelProviderKind::OpenRouter,
            json!({
                "choices": [{ "finish_reason": "length" }],
                "usage": { "prompt_tokens": 10, "total_tokens": 4 },
            }),
            Some((10, 0)),
        ),
        (
            AgentModelProviderKind::Anthropic,
            json!({ "usage": { "input_tokens": max, "output_tokens": 5 } }),
            Some((max, 5)),
        ),
        (
            AgentModelProviderKind::Gemini,
            json!({
                "candidates": [{ "finishReason": "STOP" }],
                "usageMetadata": { "promptTokenCount": -1, "candidatesTokenCount": 5 },
            }),
            Some((0, 5)),
        ),
        (
            AgentModelProviderKind::Ollama,
            json!({ "prompt_eval_count": max, "eval_count": 5 }),
            Some((max, 5)),
        ),
        (
            AgentModelProviderKind::Anthropic,
            json!({ "usage": { "input_tokens": -1, "output_tokens": "5" } }),
            None,
        ),
        (AgentModelProviderKind::Anthropic, json!([1, 2]), None),
    ];
    for (provider, body, expected) in cases {
        let metered = RigMeteredBackend::new(Canned::answering(&body));
        exchange(&metered, "one").await.expect("answers");
        assert_eq!(
            stated(&metered, &provider),
            expected,
            "{provider:?} on {body}"
        );
    }
}

/// An answer is the model's own words, and this type is printed by rig's.
#[tokio::test]
async fn the_wrapper_does_not_print_the_answer_it_holds() {
    let metered = RigMeteredBackend::new(Canned::then([(200, "a-private-answer".to_string())]));
    exchange(&metered, "one").await.expect("answers");

    let printed = format!("{metered:?} {metered:#?}");
    assert!(!printed.contains("a-private-answer"), "{printed}");
    assert!(printed.contains("RigMeteredBackend"), "{printed}");
}

/// The whole way: the production dispatcher makes the call, rig refuses the
/// answer, and the run and its task's ledger are charged for it. Ollama is the
/// one provider that needs no credential.
#[tokio::test]
async fn the_run_is_charged_for_an_answer_rig_refuses() {
    let ollama = every_provider().pop().expect("the last is Ollama");
    assert_eq!(ollama.provider, AgentModelProviderKind::Ollama);
    let backend = Canned::answering(&ollama.empty);
    let fx = AuthorityFixture::new(
        DeterministicModelAdapter::new(),
        AgentToolAuthority::new(tool_registry_for_spec(
            "charge-card",
            &AgentEffectSpec::non_idempotent(),
        )),
        None,
    )
    .with_model_adapter(Arc::new(adapter(ollama.provider, backend.clone())));
    fx.start().await;
    fx.pump().await;

    assert_eq!(backend.sends(), 1, "one try by default");
    let run = load_agent_run_state(&fx.fx.runs, &run_scope(), &AgentSchemaPolicy::default())
        .await
        .expect("the run's record reads")
        .and_then(|state| state.run().cloned())
        .expect("the run was assigned");
    assert_eq!(run.status, AgentRunStatus::Failed);
    assert_eq!(run.loop_state.budget().consumption().tokens, 15);

    fx.fx
        .settle_task_at(&task_scope())
        .await
        .expect("the task settles");
    let state = load_agent_task_state(&fx.fx.tasks, &task_scope(), &AgentSchemaPolicy::default())
        .await
        .expect("the task's record reads")
        .expect("the task's record exists");
    let ledger = state
        .task()
        .expect("the task was created")
        .escrow
        .consumed()
        .tokens;
    assert_eq!(ledger, 15, "the task's ledger");
}
