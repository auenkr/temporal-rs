//! gRPC listeners and connections of the server (`common/rpc`).
//!
//! - [`tls`] gives out TLS configurations that follow certificate files as they change.
//! - [`server`] accepts connections for `tonic`.
//! - [`client`] connects to other services.
//! - [`factory`] shares the connections of a process.

pub mod client;
pub mod factory;
pub mod server;
pub mod tls;

#[cfg(test)]
mod testing;
