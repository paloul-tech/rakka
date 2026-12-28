//! Remote request/reply correlation for ask-style interactions.

use std::collections::BTreeMap;
use std::error::Error;
use std::fmt::{self, Debug, Display, Formatter};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::Duration;

use tokio::sync::oneshot;

use crate::{
    RemoteDestination, RemoteEndpointError, RemoteEndpointResult, RemoteEnvelope,
    RemoteEnvelopeHandler, RemoteError, SerializationRegistry,
};

/// Convenient result alias for remote request operations.
pub type RemoteRequestResult<T> = Result<T, RemoteRequestError>;

/// Failure returned by remote request/reply correlation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RemoteRequestError {
    /// A pending request already exists for this id.
    DuplicateRequestId {
        /// Request id.
        request_id: String,
    },
    /// No pending request exists for this id.
    UnknownRequestId {
        /// Request id.
        request_id: String,
    },
    /// Reply envelope did not target a reply destination.
    UnexpectedDestination {
        /// Destination carried by the envelope.
        destination: RemoteDestination,
    },
    /// Reply envelope had no request id metadata.
    MissingRequestId,
    /// Reply destination and envelope metadata carried different request ids.
    RequestIdMismatch {
        /// Request id in the reply destination.
        destination_request_id: String,
        /// Request id in envelope metadata.
        envelope_request_id: String,
    },
    /// Reply payload could not be decoded.
    Decode {
        /// Decode failure reported by the serialization registry.
        error: RemoteError,
    },
    /// Pending reply receiver was dropped before completion.
    ReplyDropped,
    /// Timed out waiting for the reply.
    Timeout,
    /// The owner answered with a typed failure instead of a reply payload.
    Rejected {
        /// Stable failure code carried by the owner's failure reply.
        code: String,
        /// Human-readable message carried by the owner's failure reply.
        message: String,
    },
}

impl Display for RemoteRequestError {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::DuplicateRequestId { request_id } => {
                write!(f, "remote request {request_id} is already pending")
            }
            Self::UnknownRequestId { request_id } => {
                write!(f, "remote request {request_id} is not pending")
            }
            Self::UnexpectedDestination { destination } => {
                write!(f, "remote reply handler cannot accept {destination:?}")
            }
            Self::MissingRequestId => f.write_str("remote reply envelope is missing request_id"),
            Self::RequestIdMismatch {
                destination_request_id,
                envelope_request_id,
            } => write!(
                f,
                "remote reply destination request {destination_request_id} does not match envelope request {envelope_request_id}"
            ),
            Self::Decode { error } => write!(f, "remote reply decode failed: {error}"),
            Self::ReplyDropped => f.write_str("remote reply receiver was dropped"),
            Self::Timeout => f.write_str("remote request timed out"),
            Self::Rejected { code, message } => {
                write!(f, "remote request rejected by owner ({code}): {message}")
            }
        }
    }
}

impl Error for RemoteRequestError {}

/// Registry of pending remote replies for one local endpoint.
#[derive(Clone)]
pub struct RemoteRequestRegistry {
    registry: SerializationRegistry,
    pending: Arc<Mutex<BTreeMap<String, Arc<dyn PendingRemoteReply>>>>,
    sequence: Arc<AtomicU64>,
}

impl RemoteRequestRegistry {
    /// Creates an empty request registry backed by a serialization registry.
    #[must_use]
    pub fn new(registry: SerializationRegistry) -> Self {
        Self {
            registry,
            pending: Arc::new(Mutex::new(BTreeMap::new())),
            sequence: Arc::new(AtomicU64::new(1)),
        }
    }

    /// Returns the serialization registry used to decode reply payloads.
    #[must_use]
    pub const fn registry(&self) -> &SerializationRegistry {
        &self.registry
    }

    /// Allocates a monotonically increasing request id with a stable prefix.
    #[must_use]
    pub fn next_request_id(&self, prefix: impl AsRef<str>) -> String {
        let sequence = self.sequence.fetch_add(1, Ordering::Relaxed);
        format!("{}-{sequence}", prefix.as_ref())
    }

    /// Registers a typed pending reply.
    pub fn register<R>(
        &self,
        request_id: impl Into<String>,
    ) -> RemoteRequestResult<RemotePendingReply<R>>
    where
        R: Send + Sync + 'static,
    {
        let request_id = request_id.into();
        let (sender, receiver) = oneshot::channel();
        let pending = Arc::new(TypedPendingRemoteReply::<R> {
            sender: Mutex::new(Some(sender)),
        });
        let entry = Arc::downgrade(&pending);
        let mut pending_replies = self
            .pending
            .lock()
            .expect("remote request registry mutex poisoned");

        if pending_replies.contains_key(&request_id) {
            return Err(RemoteRequestError::DuplicateRequestId { request_id });
        }

        pending_replies.insert(request_id.clone(), pending);
        Ok(RemotePendingReply {
            request_id,
            registry: self.clone(),
            entry,
            receiver,
        })
    }

    /// Completes a pending reply from an inbound reply envelope.
    pub fn complete_reply(&self, envelope: RemoteEnvelope) -> RemoteRequestResult<()> {
        let request_id = reply_request_id(&envelope)?;
        let pending = self
            .pending
            .lock()
            .expect("remote request registry mutex poisoned")
            .remove(&request_id)
            .ok_or_else(|| RemoteRequestError::UnknownRequestId {
                request_id: request_id.clone(),
            })?;
        pending.complete(&self.registry, &envelope)
    }

    /// Removes a pending request without completing it.
    #[must_use]
    pub fn remove(&self, request_id: &str) -> bool {
        self.pending
            .lock()
            .expect("remote request registry mutex poisoned")
            .remove(request_id)
            .is_some()
    }

    /// Number of currently pending replies.
    #[must_use]
    pub fn pending_count(&self) -> usize {
        self.pending
            .lock()
            .expect("remote request registry mutex poisoned")
            .len()
    }
}

/// Completes pending replies from inbound reply envelopes.
///
/// A reply nobody waits for is late, not malformed: the request is no longer
/// pending (it timed out, was removed, was already answered, or the asker's
/// future was dropped before its timeout). Such a reply is dropped and the
/// envelope counts as handled, so it is not reported as an inbound failure.
/// [`RemoteRequestRegistry::complete_reply`] still reports it, as
/// [`RemoteRequestError::UnknownRequestId`], or as
/// [`RemoteRequestError::ReplyDropped`] when the waiter went away while the
/// reply was being completed. Every other failure rejects the envelope.
impl RemoteEnvelopeHandler for RemoteRequestRegistry {
    fn handle(&self, envelope: RemoteEnvelope) -> RemoteEndpointResult<()> {
        let destination = envelope.destination.clone();
        match self.complete_reply(envelope) {
            Ok(()) => Ok(()),
            Err(RemoteRequestError::UnknownRequestId { .. } | RemoteRequestError::ReplyDropped) => {
                tracing::debug!("remote reply nobody waits for dropped");
                Ok(())
            }
            Err(error) => Err(RemoteEndpointError::HandlerRejected {
                destination,
                message: error.to_string(),
            }),
        }
    }
}

impl Debug for RemoteRequestRegistry {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("RemoteRequestRegistry")
            .field("pending_count", &self.pending_count())
            .finish_non_exhaustive()
    }
}

/// Future-like handle for one pending remote reply.
///
/// Dropping it, or a [`Self::wait`] future part-way through, removes the request
/// if it is still pending. A reply that arrives later is one nobody waits for.
pub struct RemotePendingReply<R>
where
    R: Send + Sync + 'static,
{
    request_id: String,
    registry: RemoteRequestRegistry,
    /// This request's own entry. Its id may name a later request by the time this
    /// is dropped, and that one must stay. Weak, because a strong handle would
    /// keep the reply's sender alive after the registry let go of it.
    entry: Weak<TypedPendingRemoteReply<R>>,
    receiver: oneshot::Receiver<RemoteRequestResult<R>>,
}

impl<R> RemotePendingReply<R>
where
    R: Send + Sync + 'static,
{
    /// Request id associated with this pending reply.
    #[must_use]
    pub fn request_id(&self) -> &str {
        &self.request_id
    }

    /// Waits for the reply and removes the request on timeout.
    pub async fn wait(mut self, timeout: Duration) -> RemoteRequestResult<R> {
        // Every way out of here drops `self`, and with it a request still pending.
        match tokio::time::timeout(timeout, &mut self.receiver).await {
            Ok(Ok(result)) => result,
            Ok(Err(_closed)) => Err(RemoteRequestError::ReplyDropped),
            Err(_elapsed) => Err(RemoteRequestError::Timeout),
        }
    }
}

/// Removes the request if it is still pending: nobody is left to take its reply.
impl<R> Drop for RemotePendingReply<R>
where
    R: Send + Sync + 'static,
{
    fn drop(&mut self) {
        // No `expect`: a panic here, during another panic, would abort.
        let mut pending = self
            .registry
            .pending
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let is_own = pending
            .get(&self.request_id)
            .is_some_and(|entry| std::ptr::addr_eq(Arc::as_ptr(entry), self.entry.as_ptr()));
        let own = is_own.then(|| pending.remove(&self.request_id)).flatten();
        // The entry's sender wakes the receiver's task when it goes: not under
        // the lock.
        drop(pending);
        drop(own);
    }
}

impl<R> Debug for RemotePendingReply<R>
where
    R: Send + Sync + 'static,
{
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("RemotePendingReply")
            .field("request_id", &self.request_id)
            .finish_non_exhaustive()
    }
}

trait PendingRemoteReply: Send + Sync {
    fn complete(
        &self,
        registry: &SerializationRegistry,
        envelope: &RemoteEnvelope,
    ) -> RemoteRequestResult<()>;
}

struct TypedPendingRemoteReply<R>
where
    R: Send + Sync + 'static,
{
    sender: Mutex<Option<oneshot::Sender<RemoteRequestResult<R>>>>,
}

impl<R> PendingRemoteReply for TypedPendingRemoteReply<R>
where
    R: Send + Sync + 'static,
{
    fn complete(
        &self,
        registry: &SerializationRegistry,
        envelope: &RemoteEnvelope,
    ) -> RemoteRequestResult<()> {
        if let Some(failure) = &envelope.failure {
            let sender = self
                .sender
                .lock()
                .expect("remote pending reply mutex poisoned")
                .take()
                .ok_or(RemoteRequestError::ReplyDropped)?;
            return sender
                .send(Err(RemoteRequestError::Rejected {
                    code: failure.code().to_string(),
                    message: failure.message().to_string(),
                }))
                .map_err(|_reply| RemoteRequestError::ReplyDropped);
        }
        let reply = registry
            .decode_envelope::<R>(envelope)
            .map_err(|error| RemoteRequestError::Decode { error });
        let result_for_endpoint = reply.as_ref().map(|_reply| ()).map_err(Clone::clone);
        let sender = self
            .sender
            .lock()
            .expect("remote pending reply mutex poisoned")
            .take()
            .ok_or(RemoteRequestError::ReplyDropped)?;
        sender
            .send(reply)
            .map_err(|_reply| RemoteRequestError::ReplyDropped)?;
        result_for_endpoint
    }
}

fn reply_request_id(envelope: &RemoteEnvelope) -> RemoteRequestResult<String> {
    let destination_request_id = match &envelope.destination {
        RemoteDestination::Reply { request_id } => request_id,
        destination => {
            return Err(RemoteRequestError::UnexpectedDestination {
                destination: destination.clone(),
            });
        }
    };
    let envelope_request_id = envelope
        .request_id
        .as_ref()
        .ok_or(RemoteRequestError::MissingRequestId)?;

    if destination_request_id != envelope_request_id {
        return Err(RemoteRequestError::RequestIdMismatch {
            destination_request_id: destination_request_id.clone(),
            envelope_request_id: envelope_request_id.clone(),
        });
    }

    Ok(destination_request_id.clone())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::RemoteFailure;

    /// The waiter can go away after the reply took its entry and before the reply
    /// reaches it. The entry here has lost its receiver, as in that window.
    #[test]
    fn a_reply_whose_waiter_goes_away_while_it_is_completed_is_dropped_not_rejected() {
        let requests = RemoteRequestRegistry::new(SerializationRegistry::new());
        let leave_an_entry_with_no_receiver = || {
            let (sender, receiver) = oneshot::channel::<RemoteRequestResult<()>>();
            drop(receiver);
            requests.pending.lock().unwrap().insert(
                "racing".to_string(),
                Arc::new(TypedPendingRemoteReply {
                    sender: Mutex::new(Some(sender)),
                }),
            );
        };
        let reply =
            || RemoteEnvelope::failure_reply("racing", RemoteFailure::new("entity-rejected", "no"));

        leave_an_entry_with_no_receiver();
        assert_eq!(
            requests.complete_reply(reply()),
            Err(RemoteRequestError::ReplyDropped)
        );

        leave_an_entry_with_no_receiver();
        assert_eq!(
            RemoteEnvelopeHandler::handle(&requests, reply()),
            Ok(()),
            "a reply nobody waits for is not an inbound failure"
        );
        assert_eq!(requests.pending_count(), 0);
    }
}
