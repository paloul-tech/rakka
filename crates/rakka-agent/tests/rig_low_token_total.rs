//! A token total below its own parts is corrected before rig reads it
//! (issue #365).
//!
//! In the shape of OpenAI's Chat Completions, rig 0.37 takes an answer's output
//! as its total less its prompt, unchecked. A gateway that leaves the total at 0
//! charged a run about 2^64 tokens in a release build, and in a debug build rig
//! panicked inside the call and the run was left waiting.
#![cfg(feature = "rig")]

mod common;
mod rig_answers;

use std::sync::Arc;

use common::*;
use rakka_agent::rig::{RigMeteredBackend, RigProviderAdapter};
use rakka_agent::testkit::DeterministicModelAdapter;
use rakka_agent::{
    load_agent_run_state, AgentEffectSpec, AgentModelAdapter, AgentModelFuture,
    AgentModelProviderKind, AgentModelRequest, AgentModelRetryPolicy, AgentModelUsage,
    AgentRevisionNumber, AgentSchemaPolicy, AgentToolAuthority,
};
use rig_answers::*;
use rig_core::http_client::{HttpClientExt as _, Request};
use serde_json::{json, Value};

/// Every provider that answers in this shape.
fn providers() -> Vec<Answers> {
    let mut all = every_provider();
    all.retain(|answers| answers.text["usage"]["prompt_tokens"].is_u64());
    assert_eq!(
        all.len(),
        4,
        "OpenAI, Azure OpenAI, OpenRouter and a gateway"
    );
    all
}

/// What `provider` is charged for `answer`, whether rig takes it or refuses it.
async fn charged(provider: &AgentModelProviderKind, answer: &Value) -> Option<AgentModelUsage> {
    let adapter = adapter(provider.clone(), Canned::answering(answer));
    match adapter.call_with(&request(), Some(&key())).await {
        Ok(turn) => Some(turn.usage),
        Err(error) => error.usage(),
    }
}

/// 10 in the prompt and 5 in the answer, and a total that misses some of them.
#[tokio::test]
async fn a_total_below_its_parts_charges_the_parts() {
    for answers in providers() {
        for total in [0, 9, 10, 14] {
            for mut answer in [answers.text.clone(), answers.empty.clone()] {
                // OpenRouter's leaves this out.
                answer["usage"]["completion_tokens"] = json!(5);
                answer["usage"]["total_tokens"] = json!(total);
                let charged = charged(&answers.provider, &answer).await;
                let label = answers.provider.as_label();
                assert_eq!(charged, Some(answers.billed), "{label}, total {total}");
            }
        }
    }
}

/// With no count for the answer, the prompt is all there is to charge.
#[tokio::test]
async fn a_total_below_the_prompt_alone_charges_the_prompt() {
    for answers in providers() {
        let mut answer = answers.text;
        answer["usage"] = json!({ "prompt_tokens": 10, "total_tokens": 0 });
        let charged = charged(&answers.provider, &answer).await;
        assert_eq!(charged, Some(tokens(10, 0, 0, 0)), "{:?}", answers.provider);
    }
}

/// A total above its parts can be right: some providers count thinking there
/// alone. It is charged whole, as before.
#[tokio::test]
async fn a_total_above_its_parts_is_charged_whole() {
    for answers in providers() {
        let mut answer = answers.text;
        answer["usage"] = json!({
            "prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 20,
        });
        let charged = charged(&answers.provider, &answer).await;
        assert_eq!(
            charged,
            Some(tokens(10, 10, 0, 0)),
            "{:?}",
            answers.provider
        );
    }
}

/// What rig reads of `body`, answered with `status`.
async fn read(status: u16, body: &str) -> String {
    let metered = RigMeteredBackend::new(Canned::then([(status, body.to_string())]));
    let request = Request::post("http://provider.invalid/v1")
        .body(String::new())
        .expect("the request is valid");
    let response = metered.send::<String, Vec<u8>>(request).await;
    let body = response.expect("it answers").into_body().await;
    String::from_utf8(body.expect("it is read")).expect("it is text")
}

/// Nothing else in the response changes, not its spaces nor a number that this
/// could not write back.
#[tokio::test]
async fn only_the_digits_of_a_low_total_change() {
    let low = r#"{ "x":1e999, "usage" : {"total_tokens" : 0 ,"prompt_tokens":10, "completion_tokens":5 } ,"y":"\u00e9 é"}"#;
    let right = low.replace(r#""total_tokens" : 0 "#, r#""total_tokens" : 15 "#);
    assert_eq!(read(200, low).await, right);

    // An answer's count that is absent or cannot be read adds nothing.
    for completion in [
        "",
        r#","completion_tokens":null"#,
        r#","completion_tokens":"5""#,
    ] {
        let body = |total: u64| {
            format!(r#"{{"usage":{{"total_tokens":{total},"prompt_tokens":10{completion}}}}}"#)
        };
        assert_eq!(read(200, &body(0)).await, body(10));
    }

    // Rig ignores a second count of the answer, and reads an escaped name.
    for (low, right) in [
        (
            r#"{"usage":{"completion_tokens":5,"completion_tokens":5,"prompt_tokens":10,"total_tokens":0}}"#,
            r#"{"usage":{"completion_tokens":5,"completion_tokens":5,"prompt_tokens":10,"total_tokens":15}}"#,
        ),
        (
            r#"{"id":{"usage":1},"us\u0061ge":{"prompt_tokens":10,"total_tokens":0}}"#,
            r#"{"id":{"usage":1},"us\u0061ge":{"prompt_tokens":10,"total_tokens":10}}"#,
        ),
    ] {
        assert_eq!(read(200, low).await, right);
    }

    for untouched in [
        right.as_str(),
        r#"{"usage":{"prompt_tokens":10,"completion_tokens":5,"total_tokens":20}}"#,
        // Nothing says what the total should be.
        r#"{"usage":{"prompt_tokens":10,"completion_tokens":5}}"#,
        r#"{"usage":{"completion_tokens":5,"total_tokens":0}}"#,
        r#"{"usage":{"prompt_tokens":-10,"completion_tokens":5,"total_tokens":0}}"#,
        r#"{"usage":{"prompt_tokens":10,"completion_tokens":5,"total_tokens":"0"}}"#,
        // A count that fits no sum says nothing against the total.
        r#"{"usage":{"prompt_tokens":10,"completion_tokens":18446744073709551615,"total_tokens":15}}"#,
        // Cut off, so rig refuses it.
        r#"{"usage":{"prompt_tokens":10,"completion_tokens":5,"total_tokens":0},"id":1"#,
        // Shapes rig subtracts nothing in.
        r#"{"usage":{"input_tokens":10,"output_tokens":5,"total_tokens":0}}"#,
        r#"{"usageMetadata":{"promptTokenCount":10,"totalTokenCount":0}}"#,
        r#"{"usage":null}"#,
        "not JSON",
    ] {
        assert_eq!(read(200, untouched).await, untouched);
    }
    assert_eq!(read(500, low).await, low, "no answer, so no bill");
}

/// A largest prompt leaves no room to add to, and the total is still below it.
#[tokio::test]
async fn a_sum_that_does_not_fit_is_the_prompt() {
    let max = u64::MAX;
    let body = |total: u64| {
        format!(
            r#"{{"usage":{{"prompt_tokens":{max},"completion_tokens":5,"total_tokens":{total}}}}}"#
        )
    };
    assert_eq!(read(200, &body(0)).await, body(max));
}

/// Gives each call the key these providers need.
struct WithKey(RigProviderAdapter<Canned>);

impl AgentModelAdapter for WithKey {
    fn adapter_version(&self) -> AgentRevisionNumber {
        self.0.adapter_version()
    }

    fn retry_policy(&self) -> AgentModelRetryPolicy {
        self.0.retry_policy()
    }

    fn call<'a>(&'a self, request: &'a AgentModelRequest) -> AgentModelFuture<'a> {
        Box::pin(async move { self.0.call_with(request, Some(&key())).await })
    }
}

/// The whole way: the production dispatcher makes the calls, and the run is
/// charged 15 tokens for each.
#[tokio::test]
async fn the_run_is_charged_the_parts() {
    let answers = chat_completions(AgentModelProviderKind::OpenAiCompletions);
    let mut answer = answers.text;
    answer["usage"]["total_tokens"] = json!(0);
    let backend = Canned::answering(&answer);
    let fx = AuthorityFixture::new(
        DeterministicModelAdapter::new(),
        AgentToolAuthority::new(tool_registry_for_spec(
            "charge-card",
            &AgentEffectSpec::non_idempotent(),
        )),
        None,
    )
    .with_model_adapter(Arc::new(WithKey(adapter(
        answers.provider,
        backend.clone(),
    ))));
    fx.start().await;
    fx.pump().await;

    let run = load_agent_run_state(&fx.fx.runs, &run_scope(), &AgentSchemaPolicy::default())
        .await
        .expect("the run's record reads")
        .and_then(|state| state.run().cloned())
        .expect("the run was assigned");
    let calls = u64::try_from(backend.sends()).expect("it fits");
    assert!(calls > 0);
    assert_eq!(run.loop_state.budget().consumption().tokens, 15 * calls);
}
