//! The error type of matching: the service errors that all services exchange.

pub use temporal_common::error::{ErrorKind, ServiceError as Error};

pub type Result<T, E = Error> = std::result::Result<T, E>;
