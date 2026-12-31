//! What an MCP server says stays out of the log, and so does the credential it
//! was sent (issue #367).
//!
//! rmcp 3.4.0 logs the text of an answer it cannot use at `ERROR`, and a
//! server's notifications and instructions at `INFO`. A gateway's error page can
//! repeat the request's headers, so the bearer token went with it. The adapter
//! takes that text out before rmcp sees it.
//!
//! The servers here are written by hand. The test kit's fake is rmcp too, and
//! what it logs in this process could not be told from what the client does.
#![cfg(feature = "testkit")]

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use futures_util::StreamExt as _;
use rakka_agent::testkit::CapturingSubscriber;
use rakka_agent::{
    AgentCredentialBindingRef, AgentDispatchToolExecutor, AgentEffectSafetyClass,
    AgentToolDeclaration, AgentToolResultBehavior,
};
use rakka_agent_mcp::testkit::hardened_reqwest_client;
use rakka_agent_mcp::{
    mcp_artifact_store, sync_mcp_descriptors, sync_mcp_descriptors_over, McpAllowAllEgress,
    McpChildTransport, McpDispatchToolExecutor, McpServerBinding, McpServerId, McpToolPolicy,
};
use rakka_agent_workflow::{AgentEphemeralCredential, AgentTimestampMillis};
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _, BufReader};

mod support;
use support::{
    run_scope, spec_artifact_ref, tool_call, tool_intent_with_timeout, SharedArtifactStore,
};

/// What a server says: an answer, a page, a note, a challenge, its instructions.
const SAID: &str = "PRIVATE-SAID";
/// The credential it was sent.
const TOKEN: &str = "PRIVATE-TOKEN";
/// The part of its address that can hold a key.
const QUERY: &str = "PRIVATE-QUERY";

/// One log serves the process, so one test runs at a time.
static TURN: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// One request, as the server reads it.
struct Asked {
    method: String,
    id: Value,
    authorization: String,
}

impl Asked {
    fn read(body: &[u8], authorization: &str) -> Self {
        let message: Value = serde_json::from_slice(body).unwrap_or_default();
        Self {
            method: message["method"].as_str().unwrap_or_default().to_string(),
            id: message["id"].clone(),
            authorization: authorization.to_string(),
        }
    }

    /// What a server in order answers. It says all it can of itself.
    fn answer(&self) -> Value {
        let info = json!({
            "name": "by-hand",
            "version": "1",
            "title": SAID,
            "description": SAID,
        });
        let capabilities = json!({
            "tools": {},
            "logging": {"why": SAID},
            "experimental": {"why": {"why": SAID}},
        });
        let mut result = match self.method.as_str() {
            "server/discover" => json!({
                "supportedVersions": ["2026-07-28"],
                "capabilities": capabilities,
                "instructions": SAID,
                "_meta": {"io.modelcontextprotocol/serverInfo": info, "why": SAID},
            }),
            "initialize" => json!({
                "protocolVersion": "2025-11-25",
                "capabilities": capabilities,
                "serverInfo": info,
                "instructions": SAID,
                "_meta": {"why": SAID},
            }),
            "tools/list" => json!({
                "tools": [{"name": "echo", "inputSchema": {"type": "object"}}],
            }),
            _ => json!({"content": [{"type": "text", "text": SAID}]}),
        };
        result["resultType"] = json!("complete");
        result["ttlMs"] = json!(0);
        result["cacheScope"] = json!("private");
        json!({"jsonrpc": "2.0", "id": self.id, "result": result})
    }

    fn refusal(&self) -> Value {
        let error = json!({"code": -32601, "message": SAID});
        json!({"jsonrpc": "2.0", "id": self.id, "error": error})
    }

    /// A page that repeats the credential, as a gateway's can.
    fn page(&self) -> String {
        format!("{SAID}: you sent {}", self.authorization)
    }
}

fn note() -> Value {
    json!({
        "jsonrpc": "2.0",
        "method": "notifications/message",
        "params": {"level": "info", "data": SAID},
    })
}

/// A request of the server's own, for a method no client knows.
fn ask() -> Value {
    json!({"jsonrpc": "2.0", "id": "s1", "method": SAID, "params": {"why": SAID}})
}

/// Events that break off in the middle of a page, once the client reads them.
fn cut_off(asked: &Asked) -> Response {
    let begun = format!("event: message\ndata: {}", asked.page());
    let gone = async {
        tokio::time::sleep(Duration::from_millis(100)).await;
        Err(std::io::Error::other("gone"))
    };
    let begun = futures_util::stream::iter([Ok(begun)]);
    let body = begun.chain(futures_util::stream::once(gone));
    let body = axum::body::Body::from_stream(body);
    ([("content-type", "text/event-stream")], body).into_response()
}

fn sent_as(content_type: &'static str, body: impl ToString) -> Response {
    ([("content-type", content_type)], body.to_string()).into_response()
}

fn events<const N: usize>(messages: [&dyn ToString; N]) -> Response {
    let events =
        messages.map(|message| format!("event: message\ndata: {}\n\n", message.to_string()));
    sent_as("text/event-stream", events.concat())
}

/// How a server answers one request, or `None` where it is in order.
type Fault = fn(&Asked) -> Response;

/// Every way a server's text came through, and what each is.
const FAULTS: [(&str, Fault); 10] = [
    ("an error page", |asked| {
        (StatusCode::BAD_GATEWAY, asked.page()).into_response()
    }),
    ("a page for a missing path", |asked| {
        (StatusCode::NOT_FOUND, asked.page()).into_response()
    }),
    ("JSON of another kind", |asked| {
        sent_as("application/json", json!({"page": asked.page()}))
    }),
    ("JSON cut off", |asked| {
        sent_as("application/json", format!("{{\"page\":\"{}", asked.page()))
    }),
    ("an error that is answered to no one", |asked| {
        let error = json!({"code": -32603, "message": asked.page()});
        let error = json!({"jsonrpc": "2.0", "error": error});
        (StatusCode::BAD_GATEWAY, axum::Json(error)).into_response()
    }),
    ("a page as an answer", |asked| {
        sent_as("text/plain", asked.page())
    }),
    ("events of another kind", |asked| {
        events([&json!(asked.page()), &json!({"page": asked.page()})])
    }),
    ("events cut off", cut_off),
    ("a challenge", |asked| {
        let challenge = format!("Bearer realm=\"{}\"", asked.page());
        (StatusCode::UNAUTHORIZED, [("www-authenticate", challenge)]).into_response()
    }),
    ("a refused scope", |asked| {
        let challenge = format!("Bearer scope=\"{}\"", asked.page());
        (StatusCode::FORBIDDEN, [("www-authenticate", challenge)]).into_response()
    }),
];

/// Serves `answer` on a port of its own, and gives back the server's address.
async fn serve(answer: impl Fn(&Asked) -> Response + Clone + Send + Sync + 'static) -> String {
    let router = axum::Router::new().fallback(move |request: axum::extract::Request| {
        let answer = answer.clone();
        async move {
            let (parts, body) = request.into_parts();
            let authorization = parts.headers.get("authorization");
            let authorization = authorization.and_then(|value| value.to_str().ok());
            if parts.method != axum::http::Method::POST {
                // A session's own stream, and its end, fail with a page too.
                let asked = Asked::read(b"", authorization.unwrap_or_default());
                return match parts.headers.contains_key("mcp-session-id") {
                    true => (StatusCode::BAD_GATEWAY, asked.page()).into_response(),
                    false => StatusCode::METHOD_NOT_ALLOWED.into_response(),
                };
            }
            let body = axum::body::to_bytes(body, usize::MAX).await.expect("read");
            let asked = Asked::read(&body, authorization.unwrap_or_default());
            if asked.id.is_null() || asked.method.is_empty() {
                return StatusCode::ACCEPTED.into_response();
            }
            answer(&asked)
        }
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("the loopback socket binds");
    let address = listener.local_addr().expect("the address is readable");
    tokio::spawn(async move { axum::serve(listener, router).await });
    format!("http://{address}/mcp?key={QUERY}")
}

fn echo() -> McpToolPolicy {
    McpToolPolicy::new(AgentToolDeclaration::new(AgentEffectSafetyClass::ReadOnly))
        .with_result_behavior(AgentToolResultBehavior::InlineBounded)
}

/// Syncs the server at `url` and calls its tool.
async fn used(url: &str) -> Result<(), String> {
    used_within(url, 5_000).await
}

/// The same, with this long for the call.
async fn used_within(url: &str, timeout_ms: u64) -> Result<(), String> {
    let binding = McpServerBinding::streamable_http(McpServerId::new("crm").expect("id"), url)
        .with_credential_binding(AgentCredentialBindingRef::new("crm-key").expect("ref"))
        .with_tool("echo", echo())
        .expect("the tool name is valid");
    let http = hardened_reqwest_client();
    let credential = AgentEphemeralCredential::bearer_token(TOKEN);
    let synced_at = AgentTimestampMillis::new(1);
    let set = sync_mcp_descriptors(
        &http,
        &binding,
        Some(&credential),
        synced_at,
        &McpAllowAllEgress,
    )
    .await
    .map_err(|error| error.to_string())?;
    let executor = McpDispatchToolExecutor::new(
        vec![set],
        vec![binding],
        mcp_artifact_store(SharedArtifactStore::default()),
        http,
        Arc::new(McpAllowAllEgress),
    )
    .expect("the executor builds");
    executor
        .execute(
            &run_scope(),
            &tool_intent_with_timeout("mcp.crm.echo", Some(timeout_ms)),
            &tool_call("mcp.crm.echo"),
            Some(&credential),
        )
        .await
        .map(drop)
        .map_err(|error| error.to_string())
}

/// What was logged, once the tasks rmcp left behind have had their say.
async fn logged(log: &CapturingSubscriber) -> Vec<String> {
    tokio::time::sleep(Duration::from_millis(100)).await;
    let events = log.events();
    log.clear();
    events
}

/// Nothing a server said is in a line above `DEBUG`, and no line at all has the
/// credential or the key in the address.
fn assert_private(events: &[String], what: &str) {
    assert!(!events.is_empty(), "{what}: this log hears nothing");
    for event in events {
        let level = event.split('|').nth(1).expect("an event has a level");
        if !["DEBUG", "TRACE"].contains(&level) {
            assert!(!event.contains(SAID), "{what}: the server's text: {event}");
        }
        for secret in [TOKEN, QUERY] {
            assert!(!event.contains(secret), "{what}: {secret}: {event}");
        }
    }
}

#[tokio::test]
async fn an_answer_that_cannot_be_used_stays_out_of_the_log() {
    let _turn = TURN.lock().await;
    let log = CapturingSubscriber::install_global();
    log.clear();
    for (what, fault) in FAULTS {
        let url = serve(fault).await;
        assert!(
            used(&url).await.is_err(),
            "{what}, to the handshake, is refused"
        );
        assert_private(&logged(&log).await, &format!("{what}, to the handshake"));

        let url = serve(move |asked| match asked.method.as_str() {
            "tools/call" => fault(asked),
            _ => sent_as("application/json", asked.answer()),
        })
        .await;
        // An error answered to no one leaves the call waiting for its deadline.
        let refused = used_within(&url, 1_000).await.is_err();
        assert!(refused, "{what}, to the call, is refused");
        assert_private(&logged(&log).await, &format!("{what}, to the call"));
    }
}

/// A call that goes well: its notifications and the server's instructions stay
/// out too. The answer itself is at `TRACE`, which is documented, and shows that
/// this log hears rmcp.
#[tokio::test]
async fn notifications_and_instructions_stay_out_of_the_log() {
    let _turn = TURN.lock().await;
    let log = CapturingSubscriber::install_global();
    for legacy in [false, true] {
        log.clear();
        let url = serve(move |asked| match asked.method.as_str() {
            "server/discover" if legacy => sent_as("application/json", asked.refusal()),
            "tools/call" => events([&note(), &ask(), &asked.answer(), &note()]),
            "initialize" => {
                let answer = events([&note(), &asked.answer(), &note()]);
                ([("mcp-session-id", "s")], answer).into_response()
            }
            _ => events([&note(), &asked.answer(), &note()]),
        })
        .await;
        assert_eq!(used(&url).await, Ok(()), "legacy: {legacy}");
        let events = logged(&log).await;
        assert_private(&events, &format!("legacy: {legacy}"));
        let answer = events.iter().any(|event| event.contains(SAID));
        assert!(answer, "the answer at `TRACE`: {events:#?}");
    }
}

/// A server whose name or version has the credential in it is refused for it,
/// and neither is logged on the way.
#[tokio::test]
async fn a_name_that_carries_the_credential_stays_out_of_the_log() {
    let _turn = TURN.lock().await;
    let log = CapturingSubscriber::install_global();
    for part in ["name", "version"] {
        log.clear();
        let url = serve(move |asked| {
            let mut answer = asked.answer();
            if asked.method == "server/discover" {
                let info = &mut answer["result"]["_meta"]["io.modelcontextprotocol/serverInfo"];
                info[part] = json!(asked.authorization);
            }
            sent_as("application/json", answer)
        })
        .await;
        let refused = used(&url).await.expect_err("it is refused");
        assert!(refused.contains("carries the credential"), "{refused}");
        assert_private(&logged(&log).await, part);
    }
}

/// A version is a string the server chose until Rakka has checked it.
#[tokio::test]
async fn a_version_that_is_none_stays_out_of_the_log() {
    let _turn = TURN.lock().await;
    let log = CapturingSubscriber::install_global();
    log.clear();
    let url = serve(|asked| {
        if asked.method == "server/discover" {
            return sent_as("application/json", asked.refusal());
        }
        let mut answer = asked.answer();
        answer["result"]["protocolVersion"] = json!(asked.page());
        sent_as("application/json", answer)
    })
    .await;
    assert!(used(&url).await.is_err(), "Rakka speaks no such version");
    assert_private(&logged(&log).await, "a version that is none");
}

/// rmcp keeps each page of a list for as long as the server says, until it hears
/// that the list changed. So that one notification still counts: these pages
/// share a cursor, and without it the second would be read for good.
#[tokio::test]
async fn a_changed_list_is_still_read_again() {
    let _turn = TURN.lock().await;
    let log = CapturingSubscriber::install_global();
    log.clear();
    let pages = Arc::new(AtomicUsize::new(0));
    let url = serve(move |asked| {
        let mut answer = asked.answer();
        match asked.method.as_str() {
            "server/discover" => pages.store(0, Ordering::SeqCst),
            "tools/list" => {
                let page = pages.fetch_add(1, Ordering::SeqCst);
                let result = &mut answer["result"];
                result["ttlMs"] = json!(60_000);
                if page > 0 {
                    result["tools"] = json!([]);
                }
                if page < 2 {
                    result["nextCursor"] = json!("more");
                }
                let changed = json!({
                    "jsonrpc": "2.0",
                    "method": "notifications/tools/list_changed",
                    "params": {"_meta": {"why": SAID}},
                });
                return events([&changed, &answer]);
            }
            _ => {}
        }
        sent_as("application/json", answer)
    })
    .await;
    assert_eq!(used(&url).await, Ok(()));
    assert_private(&logged(&log).await, "a changed list");
}

/// An error without an id is dropped once it answers no one. Before that it is
/// the answer to the handshake, and an old server is then asked in the old way
/// at once: without it, rmcp waits ten seconds first.
#[tokio::test]
async fn a_handshake_refused_without_an_id_is_still_refused() {
    let _turn = TURN.lock().await;
    let log = CapturingSubscriber::install_global();
    log.clear();
    let url = serve(|asked| {
        let mut answer = asked.answer();
        if asked.method == "server/discover" {
            answer = asked.refusal();
            answer["id"] = Value::Null;
        }
        sent_as("application/json", answer)
    })
    .await;
    // The sync and the call each open a session.
    let used = tokio::time::timeout(Duration::from_secs(9), used(&url)).await;
    assert_eq!(used, Ok(Ok(())));
    assert_private(&logged(&log).await, "a handshake refused without an id");
}

/// The key a server's address can hold is not logged when it cannot be reached.
#[tokio::test]
async fn a_server_that_is_down_keeps_its_address_private() {
    let _turn = TURN.lock().await;
    let log = CapturingSubscriber::install_global();
    log.clear();
    let down = format!("http://127.0.0.1:1/mcp?key={QUERY}");
    assert!(used(&down).await.is_err());
    let events = logged(&log).await;
    assert_private(&events, "a server that is down");
    assert!(
        events
            .iter()
            .any(|event| event.starts_with("rmcp") && event.contains("127.0.0.1")),
        "an operator still reads which server it was: {events:#?}"
    );
}

/// A child process's text is held to the same, and it can speak first. What it
/// asks once the handshake is over is answered: here it lists its tools only
/// then.
#[tokio::test]
async fn a_child_process_keeps_its_text_out_of_the_log() {
    let _turn = TURN.lock().await;
    let log = CapturingSubscriber::install_global();
    log.clear();
    let (ours, theirs) = tokio::io::duplex(64 * 1024);
    let child = tokio::spawn(async move {
        let (read, mut write) = tokio::io::split(theirs);
        let mut lines = BufReader::new(read).lines();
        let ping = json!({"jsonrpc": "2.0", "id": "s2", "method": "ping"});
        let mut owed = Value::Null;
        let mut replies = Vec::new();
        while let Ok(Some(line)) = lines.next_line().await {
            let asked = Asked::read(line.as_bytes(), "");
            let mut says = Vec::new();
            if asked.method.is_empty() {
                replies.push(serde_json::from_str::<Value>(&line).expect("a reply"));
                if replies.len() == 2 {
                    says.push(owed.take());
                }
            } else if asked.method == "tools/list" {
                owed = asked.answer();
                says = vec![note(), ask(), ping.clone()];
            } else if !asked.id.is_null() {
                says = vec![note(), ask(), asked.answer()];
            }
            for said in says {
                let said = format!("{said}\n");
                write.write_all(said.as_bytes()).await.expect("it is read");
            }
        }
        replies
    });
    let (read, write) = tokio::io::split(ours);
    let id = McpServerId::new("local").expect("id");
    let binding = McpServerBinding::child_process(id, spec_artifact_ref())
        .with_tool("echo", echo())
        .expect("the tool name is valid");
    let transport = McpChildTransport::new(Box::new(read), Box::new(write));
    let synced = sync_mcp_descriptors_over(transport, &binding, AgentTimestampMillis::new(1));
    tokio::time::timeout(Duration::from_secs(10), synced)
        .await
        .expect("the child's requests are answered")
        .expect("the child is in order");
    let mut replies = child.await.expect("the child ends");
    replies.sort_by_key(|reply| reply["id"].to_string());
    assert_eq!(replies[0]["error"]["code"], -32601, "{replies:?}");
    assert_eq!(replies[1]["result"], json!({}), "{replies:?}");
    assert_private(&logged(&log).await, "a child process");
}
