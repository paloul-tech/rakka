//! What a server says is taken out before rmcp sees it, where rmcp would log it
//! and nothing needs it (issue #367).
//!
//! rmcp 3.4.0 logs at `ERROR` the text of an answer it cannot use, and at `INFO`
//! what a server says of itself and every notification. A gateway's page can
//! repeat the request's headers, so the credential went with it. rmcp works in
//! tasks of its own, so no subscriber set around a call reaches those lines.
//! What rmcp is handed, does.
//!
//! What is left is in `docs/rakka-agent-observability-catalogue.md`.

use std::collections::HashMap;
use std::fmt::{self, Debug, Display, Formatter};
use std::future::Future;
use std::sync::{Arc, OnceLock};

use futures_util::stream::BoxStream;
use http::{HeaderName, HeaderValue};
use rmcp::model::{
    ClientJsonRpcMessage, Implementation, JsonRpcMessage, ProtocolVersion, ServerCapabilities,
    ServerNotification, ServerRequest, ServerResult,
};
use rmcp::service::{RoleClient, RxJsonRpcMessage, TxJsonRpcMessage};
use rmcp::transport::streamable_http_client::{
    AuthRequiredError, InsufficientScopeError, SseError, StreamableHttpClient, StreamableHttpError,
    StreamableHttpPostResponse,
};
use rmcp::transport::Transport;
use sse_stream::Sse;

use crate::binding::is_protocol_version_shaped;
use crate::client::redact;

/// The values no log line may have. Empty for a child process, which is sent
/// none.
pub(crate) type Secrets = Arc<[String]>;

/// `secrets` as they are, and as they stand in `Debug` text, which escapes a
/// quote or a backslash.
pub(crate) fn hidden(secrets: &[&str]) -> Secrets {
    let escaped = secrets.iter().map(|secret| {
        let quoted = format!("{secret:?}");
        quoted[1..quoted.len() - 1].to_string()
    });
    let plain = secrets.iter().map(ToString::to_string);
    plain.chain(escaped).collect()
}

fn without(secrets: &Secrets, text: &str) -> String {
    let secrets: Vec<&str> = secrets.iter().map(String::as_str).collect();
    redact(text, &secrets)
}

/// The deployment's HTTP client, whose errors have no text a server wrote.
///
/// Every error keeps its variant: rmcp decides by it, and never by the text.
#[derive(Clone)]
pub(crate) struct QuietClient<C> {
    client: C,
    secrets: Secrets,
}

impl<C> QuietClient<C> {
    pub(crate) fn new(client: C, secrets: Secrets) -> Self {
        Self { client, secrets }
    }

    fn text(&self, error: &impl Debug) -> QuietError {
        let text = without_paths(&format!("{error:?}"));
        QuietError(without(&self.secrets, &text))
    }

    fn quiet<E>(&self, error: StreamableHttpError<E>) -> StreamableHttpError<QuietError>
    where
        E: std::error::Error + Send + Sync + 'static,
    {
        use StreamableHttpError as Error;
        match error {
            Error::Client(error) => Error::Client(self.text(&error)),
            Error::Io(error) => Error::Io(std::io::Error::new(error.kind(), self.text(&error))),
            Error::UnexpectedServerResponse(_) => {
                Error::UnexpectedServerResponse("the answer is not shown".into())
            }
            Error::UnexpectedContentType(_) => Error::UnexpectedContentType(None),
            Error::AuthRequired(_) => Error::AuthRequired(AuthRequiredError::new(String::new())),
            Error::InsufficientScope(_) => {
                Error::InsufficientScope(InsufficientScopeError::new(String::new(), None))
            }
            Error::Sse(error) => Error::Sse(error),
            Error::UnexpectedEndOfStream => Error::UnexpectedEndOfStream,
            Error::ServerDoesNotSupportSse => Error::ServerDoesNotSupportSse,
            Error::ServerDoesNotSupportDeleteSession => Error::ServerDoesNotSupportDeleteSession,
            Error::TokioJoinError(error) => Error::TokioJoinError(error),
            Error::Deserialize(error) => Error::Deserialize(error),
            Error::TransportChannelClosed => Error::TransportChannelClosed,
            Error::MissingSessionIdInResponse => Error::MissingSessionIdInResponse,
            Error::ReservedHeaderConflict(name) => Error::ReservedHeaderConflict(name),
            Error::SessionExpired => Error::SessionExpired,
            Error::SessionRecoveryTimeout => Error::SessionRecoveryTimeout,
            Error::ControlRequestTimeout => Error::ControlRequestTimeout,
            // The enum is `#[non_exhaustive]`: what rmcp adds is not shown
            // until it is looked at.
            _ => Error::UnexpectedServerResponse("an error Rakka does not know".into()),
        }
    }
}

/// An error of the HTTP client's own, as text. Of an address it has the scheme and
/// the host: a path and a query can hold a key.
pub(crate) struct QuietError(String);

impl Debug for QuietError {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl Display for QuietError {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for QuietError {}

/// `text` with every address in it cut after its host.
fn without_paths(text: &str) -> String {
    let mut parts = text.split("://");
    let mut shown = parts.next().unwrap_or_default().to_string();
    for part in parts {
        let ends = |end: char| end == '"' || end.is_whitespace();
        let (address, rest) = part.split_at(part.find(ends).unwrap_or(part.len()));
        let host = address.find(['/', '?', '#']).unwrap_or(address.len());
        shown.push_str("://");
        shown.push_str(&address[..host]);
        shown.push_str(rest);
    }
    shown
}

type Headers = HashMap<HeaderName, HeaderValue>;
type Events = BoxStream<'static, Result<Sse, SseError>>;

impl<C: StreamableHttpClient + Sync> StreamableHttpClient for QuietClient<C> {
    type Error = QuietError;

    async fn post_message(
        &self,
        uri: Arc<str>,
        message: ClientJsonRpcMessage,
        session_id: Option<Arc<str>>,
        auth_header: Option<String>,
        custom_headers: Headers,
    ) -> Result<StreamableHttpPostResponse, StreamableHttpError<QuietError>> {
        self.client
            .post_message(uri, message, session_id, auth_header, custom_headers)
            .await
            .map_err(|error| self.quiet(error))
    }

    async fn post_message_with_max_sse_event_size(
        &self,
        uri: Arc<str>,
        message: ClientJsonRpcMessage,
        session_id: Option<Arc<str>>,
        auth_header: Option<String>,
        custom_headers: Headers,
        max_sse_event_size: usize,
    ) -> Result<StreamableHttpPostResponse, StreamableHttpError<QuietError>> {
        self.client
            .post_message_with_max_sse_event_size(
                uri,
                message,
                session_id,
                auth_header,
                custom_headers,
                max_sse_event_size,
            )
            .await
            .map_err(|error| self.quiet(error))
    }

    async fn delete_session(
        &self,
        uri: Arc<str>,
        session_id: Arc<str>,
        auth_header: Option<String>,
        custom_headers: Headers,
    ) -> Result<(), StreamableHttpError<QuietError>> {
        self.client
            .delete_session(uri, session_id, auth_header, custom_headers)
            .await
            .map_err(|error| self.quiet(error))
    }

    async fn get_stream(
        &self,
        uri: Arc<str>,
        session_id: Option<Arc<str>>,
        last_event_id: Option<String>,
        auth_header: Option<String>,
        custom_headers: Headers,
    ) -> Result<Events, StreamableHttpError<QuietError>> {
        self.client
            .get_stream(uri, session_id, last_event_id, auth_header, custom_headers)
            .await
            .map_err(|error| self.quiet(error))
    }

    async fn get_stream_with_max_sse_event_size(
        &self,
        uri: Arc<str>,
        session_id: Option<Arc<str>>,
        last_event_id: Option<String>,
        auth_header: Option<String>,
        custom_headers: Headers,
        max_sse_event_size: usize,
    ) -> Result<Events, StreamableHttpError<QuietError>> {
        self.client
            .get_stream_with_max_sse_event_size(
                uri,
                session_id,
                last_event_id,
                auth_header,
                custom_headers,
                max_sse_event_size,
            )
            .await
            .map_err(|error| self.quiet(error))
    }
}

/// Who a server says it is, kept for Rakka's own checks: rmcp has a copy
/// without the credential in it.
pub(crate) type Identity = Arc<OnceLock<Implementation>>;

/// A transport that gives rmcp what a session needs of what the server says.
pub(crate) struct QuietTransport<T> {
    transport: T,
    secrets: Secrets,
    identity: Identity,
    /// Whether the handshake has been answered.
    answered: bool,
}

impl<T> QuietTransport<T> {
    pub(crate) fn new(transport: T, secrets: Secrets, identity: Identity) -> Self {
        Self {
            transport,
            secrets,
            identity,
            answered: false,
        }
    }

    /// Whether rmcp is to see `message`, once what it would log is out of it.
    fn quiet(&mut self, message: &mut RxJsonRpcMessage<RoleClient>) -> bool {
        match message {
            // rmcp keeps a session's pages until it hears of this one, which has
            // no text it logs. Rakka needs no other, and rmcp only warns of one
            // before the handshake.
            JsonRpcMessage::Notification(note) => {
                let ServerNotification::ToolListChangedNotification(_) = note.notification else {
                    return false;
                };
                return self.answered;
            }
            JsonRpcMessage::Request(request) => match &mut request.request {
                ServerRequest::PingRequest(_) => {}
                // rmcp answers none before the handshake: it warns, and goes on.
                _ if !self.answered => return false,
                // The answer to a method rmcp does not know is its name, which
                // it warns of as well.
                ServerRequest::CustomRequest(request) => {
                    request.method = "method not found".to_string();
                }
                _ => {}
            },
            JsonRpcMessage::Response(response) => {
                self.answered = true;
                match &mut response.result {
                    ServerResult::InitializeResult(result) => {
                        result.instructions = None;
                        result.meta = None;
                        result.capabilities = tools_only(&result.capabilities);
                        result.server_info = self.identify(&result.server_info);
                        if !is_protocol_version_shaped(result.protocol_version.as_str()) {
                            result.protocol_version = no_version();
                        }
                    }
                    ServerResult::DiscoverResult(result) => {
                        let info = result.server_info();
                        result.instructions = None;
                        result.meta = None;
                        result.capabilities = tools_only(&result.capabilities);
                        if let Some(info) = info {
                            result.set_server_info(self.identify(&info));
                        }
                    }
                    _ => {}
                }
            }
            // An error without an id answers the handshake. Later it answers no
            // one: rmcp logs it, and goes on.
            JsonRpcMessage::Error(error) => return error.id.is_some() || !self.answered,
        }
        true
    }

    /// Keeps who the server says it is, and gives back what rmcp may log of it.
    fn identify(&self, info: &Implementation) -> Implementation {
        let _ = self.identity.set(info.clone());
        Implementation::new(
            without(&self.secrets, &info.name),
            without(&self.secrets, &info.version),
        )
    }
}

/// The one capability Rakka uses. The others are objects of the server's own.
fn tools_only(capabilities: &ServerCapabilities) -> ServerCapabilities {
    let mut tools = ServerCapabilities::default();
    tools.tools.clone_from(&capabilities.tools);
    tools
}

/// What stands for a version that is not one. No binding lists it, so the
/// session is refused as it would have been.
fn no_version() -> ProtocolVersion {
    serde_json::from_value("none".into()).expect("rmcp reads any string as a version")
}

impl<T: Transport<RoleClient>> Transport<RoleClient> for QuietTransport<T> {
    type Error = T::Error;

    fn send(
        &mut self,
        message: TxJsonRpcMessage<RoleClient>,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send + 'static {
        self.transport.send(message)
    }

    async fn receive(&mut self) -> Option<RxJsonRpcMessage<RoleClient>> {
        loop {
            let mut message = self.transport.receive().await?;
            if self.quiet(&mut message) {
                return Some(message);
            }
        }
    }

    async fn close(&mut self) -> Result<(), Self::Error> {
        self.transport.close().await
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    /// A client's own error, which can have anything in it.
    #[derive(Debug)]
    struct Refused(&'static str);

    impl Display for Refused {
        fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
            f.write_str(self.0)
        }
    }

    impl std::error::Error for Refused {}

    #[test]
    fn an_error_keeps_its_variant_and_loses_what_a_server_wrote() {
        type Error = StreamableHttpError<Refused>;
        let client = QuietClient::new((), hidden(&["TOKEN", r#"k"e'y"#]));
        let said = || "SAID TOKEN".to_string();
        let scope = InsufficientScopeError::new(said(), Some(said()));
        for (error, shown) in [
            (
                Error::Client(Refused("TOKEN to http://h/KEY refused")),
                r#"Client(Refused("<redacted> to http://h refused"))"#,
            ),
            (
                Error::Client(Refused(r#"k"e'y to http://h/KEY refused"#)),
                r#"Client(Refused("<redacted> to http://h refused"))"#,
            ),
            (
                Error::Io(std::io::Error::other("TOKEN to http://h/KEY refused")),
                r#"Io(Custom { kind: Other, error: Custom { kind: Other, error: "<redacted> to http://h refused" } })"#,
            ),
            (
                Error::UnexpectedServerResponse(said().into()),
                r#"UnexpectedServerResponse("the answer is not shown")"#,
            ),
            (
                Error::UnexpectedContentType(Some(said())),
                "UnexpectedContentType(None)",
            ),
            (
                Error::AuthRequired(AuthRequiredError::new(said())),
                r#"AuthRequired(AuthRequiredError { www_authenticate_header: "" })"#,
            ),
            (
                Error::InsufficientScope(scope),
                r#"InsufficientScope(InsufficientScopeError { www_authenticate_header: "", required_scope: None })"#,
            ),
            // rmcp opens a new session for the first, and goes on without a
            // stream or a clean end for the next two.
            (Error::SessionExpired, "SessionExpired"),
            (Error::ServerDoesNotSupportSse, "ServerDoesNotSupportSse"),
            (
                Error::ServerDoesNotSupportDeleteSession,
                "ServerDoesNotSupportDeleteSession",
            ),
        ] {
            assert_eq!(format!("{:?}", client.quiet(error)), shown);
        }
    }

    /// A client that says which limit it was asked to hold.
    #[derive(Clone)]
    struct Limited;

    impl StreamableHttpClient for Limited {
        type Error = Refused;

        async fn post_message(
            &self,
            _: Arc<str>,
            _: ClientJsonRpcMessage,
            _: Option<Arc<str>>,
            _: Option<String>,
            _: Headers,
        ) -> Result<StreamableHttpPostResponse, StreamableHttpError<Refused>> {
            Err(StreamableHttpError::Client(Refused("no limit")))
        }

        async fn post_message_with_max_sse_event_size(
            &self,
            _: Arc<str>,
            _: ClientJsonRpcMessage,
            _: Option<Arc<str>>,
            _: Option<String>,
            _: Headers,
            limit: usize,
        ) -> Result<StreamableHttpPostResponse, StreamableHttpError<Refused>> {
            assert_eq!(limit, 7);
            Err(StreamableHttpError::SessionExpired)
        }

        async fn delete_session(
            &self,
            _: Arc<str>,
            _: Arc<str>,
            _: Option<String>,
            _: Headers,
        ) -> Result<(), StreamableHttpError<Refused>> {
            Ok(())
        }

        async fn get_stream(
            &self,
            _: Arc<str>,
            _: Option<Arc<str>>,
            _: Option<String>,
            _: Option<String>,
            _: Headers,
        ) -> Result<Events, StreamableHttpError<Refused>> {
            Err(StreamableHttpError::Client(Refused("no limit")))
        }

        async fn get_stream_with_max_sse_event_size(
            &self,
            _: Arc<str>,
            _: Option<Arc<str>>,
            _: Option<String>,
            _: Option<String>,
            _: Headers,
            limit: usize,
        ) -> Result<Events, StreamableHttpError<Refused>> {
            assert_eq!(limit, 7);
            Err(StreamableHttpError::SessionExpired)
        }
    }

    /// The trait's own versions of these two drop the limit.
    #[tokio::test]
    async fn the_limit_on_an_event_reaches_the_client() {
        let client = QuietClient::new(Limited, Secrets::default());
        let uri: Arc<str> = "http://h".into();
        let ping = json!({"jsonrpc": "2.0", "id": 1, "method": "ping"});
        let ping = serde_json::from_value(ping).expect("a ping");
        let posted = client
            .post_message_with_max_sse_event_size(
                Arc::clone(&uri),
                ping,
                None,
                None,
                Headers::new(),
                7,
            )
            .await;
        assert!(matches!(posted, Err(StreamableHttpError::SessionExpired)));
        let read = client
            .get_stream_with_max_sse_event_size(uri, None, None, None, Headers::new(), 7)
            .await;
        assert!(matches!(read, Err(StreamableHttpError::SessionExpired)));
    }

    #[test]
    fn an_address_is_cut_after_its_host() {
        for (text, shown) in [
            (
                r#"Error { url: "https://h:1/a?k=b", why: "no" }"#,
                r#"Error { url: "https://h:1", why: "no" }"#,
            ),
            (
                "for url (http://h?k=a)b) and more",
                "for url (http://h and more",
            ),
            ("http://h/a to https://i#b", "http://h to https://i"),
            ("http://h", "http://h"),
            ("no address/at?all", "no address/at?all"),
        ] {
            assert_eq!(without_paths(text), shown);
        }
    }
}
