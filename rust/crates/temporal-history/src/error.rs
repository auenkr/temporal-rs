//! Errors of the history service.

use temporal_chasm::transition_history::StalenessError;
use temporal_common::error::ServiceError;
use thiserror::Error;

pub type Result<T, E = Error> = std::result::Result<T, E>;

#[derive(Clone, Debug, Error, PartialEq)]
pub enum Error {
    /// An error that clients and other services can see.
    #[error(transparent)]
    Service(#[from] ServiceError),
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
        ServiceError::internal(msg).into()
    }

    pub fn invalid_argument(msg: impl Into<String>) -> Self {
        ServiceError::invalid_argument(msg).into()
    }

    pub fn not_found(msg: impl Into<String>) -> Self {
        ServiceError::not_found(msg).into()
    }

    pub fn unavailable(msg: impl Into<String>) -> Self {
        ServiceError::unavailable(msg).into()
    }
}
