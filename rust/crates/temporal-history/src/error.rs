//! Errors of the history service, one variant per Go type that callers distinguish.

use temporal_chasm::transition_history::StalenessError;
use thiserror::Error;

pub type Result<T, E = Error> = std::result::Result<T, E>;

#[derive(Clone, Debug, Error, PartialEq)]
pub enum Error {
    // go.temporal.io/api/serviceerror
    #[error("{0}")]
    Internal(String),
    #[error("{0}")]
    InvalidArgument(String),
    #[error("{0}")]
    NotFound(String),
    #[error("{0}")]
    FailedPrecondition(String),
    #[error("{0}")]
    Unavailable(String),
    #[error("{0}")]
    ResourceExhausted(String),
    #[error("{0}")]
    WorkflowNotReady(String),

    #[error(transparent)]
    Stale(#[from] StalenessError),

    /// A blob that cannot be decoded. Retrying does not help.
    #[error("{0}")]
    Deserialization(String),
    /// Behaviour of the Go server that is not ported yet, see `doc/memory/history.md`.
    #[error("not implemented in the Rust server: {0}")]
    NotPorted(&'static str),
}

impl Error {
    pub fn internal(msg: impl Into<String>) -> Self {
        Self::Internal(msg.into())
    }

    pub fn invalid_argument(msg: impl Into<String>) -> Self {
        Self::InvalidArgument(msg.into())
    }

    pub fn not_found(msg: impl Into<String>) -> Self {
        Self::NotFound(msg.into())
    }
}
