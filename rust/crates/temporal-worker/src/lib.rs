//! Shared pieces of the system worker service. See `doc/memory/worker.md`.

pub mod archival;
#[cfg(feature = "sdk")]
mod batch;
pub mod batcher;
pub mod components;
pub mod delete_namespace;
pub mod deployment;
pub mod dlq;
pub mod dummy;
pub mod global;
pub mod migration;
pub mod parent_close;
pub mod per_namespace;
pub mod replicator;
#[cfg(feature = "sdk")]
pub mod reservation;
pub mod restore_namespace;
pub mod runtime;
pub mod scanner;
pub mod scheduler;
#[cfg(feature = "sdk")]
pub mod sdk;

/// An error of the server as the Go SDK records it: with the name of its type, but without a name
/// for those that only have a text.
fn service_error(error: &temporal_common::error::ServiceError) -> temporal_workflow::Error {
    let name = error.type_name();
    let name = name.rsplit('.').next().unwrap_or_default();
    let name = if name == "errorString" { "" } else { name };
    temporal_workflow::Error::application(error.to_string(), name, false)
}
