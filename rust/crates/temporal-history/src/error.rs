//! Errors of the history service.

use std::fmt;

use temporal_chasm::hsm;
use temporal_chasm::transition_history::StalenessError;
use temporal_common::error::ServiceError;
use temporal_persistence::PersistenceError;
use thiserror::Error;

pub type Result<T, E = Error> = std::result::Result<T, E>;

#[derive(Clone, Debug, Error, PartialEq)]
pub enum Error {
    /// An error that clients and other services can see.
    #[error(transparent)]
    Service(#[from] ServiceError),
    #[error(transparent)]
    Stale(#[from] StalenessError),
    /// A state machine that is missing, unknown or in the wrong state.
    #[error(transparent)]
    Machine(hsm::Error),
    #[error(transparent)]
    Persistence(#[from] PersistenceError),
    /// Mutable state needs a namespace that the caller did not provide. It is not known whether it
    /// exists. Load it with the registry, provide it and repeat the operation from clean state.
    #[error("namespace {0} has to be loaded before this operation")]
    NamespaceNotLoaded(NamespaceKey),
    /// Go's `serviceerrors.ObsoleteDispatchBuildId`: matching sent a task to a worker whose build
    /// ID the workflow no longer uses.
    #[error("{0}")]
    ObsoleteDispatchBuildId(&'static str),
    /// A blob that cannot be decoded. Retrying does not help.
    #[error("{0}")]
    Deserialization(String),
    /// Behaviour of the Go server that is not ported yet, see `doc/memory/history.md`.
    #[error("not implemented in the Rust server: {0}")]
    NotPorted(&'static str),
}

impl From<hsm::Error> for Error {
    fn from(error: hsm::Error) -> Self {
        match error {
            hsm::Error::Service(error) => error.into(),
            hsm::Error::StaleReference(message) => StalenessError::StaleReference(message).into(),
            hsm::Error::WorkflowCompleted => Self::not_found(error.to_string()),
            _ => Self::Machine(error),
        }
    }
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum NamespaceKey {
    Id(String),
    Name(String),
}

impl fmt::Display for NamespaceKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Id(value) | Self::Name(value) => f.write_str(value),
        }
    }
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
