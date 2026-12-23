//! The server configuration file: loading, templating, required fields and validation
//! (`common/config`).
//!
//! [`load`] reads the same files, with the same precedence and templating, as the Go server.
//! [`Config::validate`] then checks relations between settings.

mod archival;
mod authorization;
mod config;
pub mod elasticsearch;
mod fault_injection;
mod global;
mod listen_ip;
mod loader;
mod persistence;
mod required;
mod rpc;
pub mod telemetry;

pub use archival::*;
pub use config::*;
pub use fault_injection::*;
pub use global::*;
pub use listen_ip::listen_ip;
pub use loader::*;
pub use persistence::*;
pub use rpc::*;

/// An invalid configuration, described for the operator.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct Error(String);

impl Error {
    pub fn new(message: impl Into<String>) -> Self {
        Self(message.into())
    }
}
