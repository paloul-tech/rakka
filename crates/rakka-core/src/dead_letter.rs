//! Dead-letter telemetry for local messages that were not delivered to, or not
//! handled by, their recipient.

use serde::{Deserialize, Serialize};

use crate::ActorPath;

/// Reason a local message was not delivered to, or not handled by, its
/// recipient.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum DeadLetterReason {
    /// Destination mailbox was full.
    MailboxFull,
    /// Destination actor was already stopped or its mailbox was closed.
    MailboxClosed,
    /// The recipient took the message and answered that it does not handle it,
    /// as an event-sourced or durable-state effect's `unhandled()` does.
    Unhandled,
    /// The recipient tried to stash the message while its stash was full, so
    /// the message was dropped.
    StashFull,
    /// The message was stashed and never handled: its recipient stopped or
    /// restarted first, which discards the stash.
    StashDiscarded,
}

/// Metadata for a local message that was not delivered to, or not handled by,
/// its recipient.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeadLetter {
    /// Destination actor path.
    pub recipient: ActorPath,
    /// Rust type name of the attempted message.
    pub message_type: String,
    /// Delivery failure reason.
    pub reason: DeadLetterReason,
}
