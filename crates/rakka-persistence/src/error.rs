//! Durable state error types.

use std::error::Error;
use std::fmt::{self, Display, Formatter};

use rakka_core::{RakkaError, Subsystem};

use crate::store::{PersistenceId, Revision, SequenceNr};

/// Convenient result alias for durable state operations.
pub type DurableResult<T> = Result<T, DurableError>;

/// Durable state operation failure.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DurableError {
    /// Store revision differed from the caller's expected revision.
    RevisionConflict {
        /// Durable identity being written.
        persistence_id: PersistenceId,
        /// Revision expected by the caller.
        expected: Revision,
        /// Revision observed in the store.
        actual: Revision,
    },
    /// Journal sequence number differed from the caller's expected sequence number.
    SequenceConflict {
        /// Durable identity being written.
        persistence_id: PersistenceId,
        /// Sequence number expected by the caller.
        expected: SequenceNr,
        /// Sequence number observed in the journal.
        actual: SequenceNr,
    },
    /// Persistence id construction failed validation.
    InvalidPersistenceId {
        /// Human-readable validation failure detail.
        message: String,
    },
    /// Underlying store failed or was unavailable.
    Store {
        /// Store backend name.
        backend: &'static str,
        /// Human-readable failure detail.
        message: String,
    },
    /// State encoding or decoding failed.
    Codec {
        /// Human-readable failure detail.
        message: String,
    },
    /// Durable actor received a command before recovery completed.
    NotRecovered {
        /// Durable identity that was not recovered.
        persistence_id: PersistenceId,
    },
    /// An event-sourced effect stashed a value that is not the actor's command
    /// type. The effect is refused: nothing in it is persisted or run.
    StashCommandType {
        /// Type name of the command type the stash holds.
        expected: &'static str,
        /// Type name of the value the effect stashed.
        actual: &'static str,
    },
    /// One event-sourced effect both stashed a command and unstashed. The
    /// effect is refused: nothing in it is persisted or run.
    StashConflict,
}

impl DurableError {
    /// Creates a revision conflict error.
    #[must_use]
    pub fn revision_conflict(
        persistence_id: PersistenceId,
        expected: Revision,
        actual: Revision,
    ) -> Self {
        Self::RevisionConflict {
            persistence_id,
            expected,
            actual,
        }
    }

    /// Creates a journal sequence conflict error.
    #[must_use]
    pub fn sequence_conflict(
        persistence_id: PersistenceId,
        expected: SequenceNr,
        actual: SequenceNr,
    ) -> Self {
        Self::SequenceConflict {
            persistence_id,
            expected,
            actual,
        }
    }

    /// Creates an invalid persistence id error.
    #[must_use]
    pub fn invalid_persistence_id(message: impl Into<String>) -> Self {
        Self::InvalidPersistenceId {
            message: message.into(),
        }
    }

    /// Creates a store error.
    #[must_use]
    pub fn store(backend: &'static str, message: impl Into<String>) -> Self {
        Self::Store {
            backend,
            message: message.into(),
        }
    }

    /// Creates a codec error.
    #[must_use]
    pub fn codec(message: impl Into<String>) -> Self {
        Self::Codec {
            message: message.into(),
        }
    }

    /// Converts this error to a core framework error.
    #[must_use]
    pub fn into_rakka_error(self) -> RakkaError {
        RakkaError::new(Subsystem::Persistence, self.code(), self.to_string())
    }

    /// Stable machine-readable error code.
    #[must_use]
    pub const fn code(&self) -> &'static str {
        match self {
            Self::RevisionConflict { .. } => "revision-conflict",
            Self::SequenceConflict { .. } => "sequence-conflict",
            Self::InvalidPersistenceId { .. } => "invalid-persistence-id",
            Self::Store { .. } => "store-error",
            Self::Codec { .. } => "codec-error",
            Self::NotRecovered { .. } => "not-recovered",
            Self::StashCommandType { .. } => "stash-command-type",
            Self::StashConflict => "stash-conflict",
        }
    }
}

impl Display for DurableError {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::RevisionConflict {
                persistence_id,
                expected,
                actual,
            } => write!(
                f,
                "revision conflict for {persistence_id}: expected {expected}, actual {actual}"
            ),
            Self::SequenceConflict {
                persistence_id,
                expected,
                actual,
            } => write!(
                f,
                "sequence conflict for {persistence_id}: expected {expected}, actual {actual}"
            ),
            Self::InvalidPersistenceId { message } => {
                write!(f, "invalid persistence id: {message}")
            }
            Self::Store { backend, message } => write!(f, "{backend} store error: {message}"),
            Self::Codec { message } => write!(f, "state codec error: {message}"),
            Self::NotRecovered { persistence_id } => {
                write!(f, "durable actor {persistence_id} has not recovered")
            }
            Self::StashCommandType { expected, actual } => {
                write!(
                    f,
                    "a stashed value is a {actual}, not the actor's command type {expected}"
                )
            }
            Self::StashConflict => {
                f.write_str("one effect cannot both stash a command and unstash")
            }
        }
    }
}

impl Error for DurableError {}
