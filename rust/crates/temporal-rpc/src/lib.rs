//! gRPC listeners and connections of the server (`common/rpc`).
//!
//! - [`tls`] gives out TLS configurations that follow certificate files as they change.
//! - [`server`] accepts connections for `tonic`.
//! - [`client`] connects to other services.
//! - [`factory`] shares the connections of a process.
//! - [`inbound`], [`errors`] and [`trailers`] do what the interceptors of the history and matching
//!   services do.

pub mod client;
pub mod deadline;
pub mod errors;
pub mod factory;
pub mod inbound;
pub mod query_timeout;
pub mod server;
pub mod tls;
pub mod trailers;

#[cfg(test)]
mod testing;
