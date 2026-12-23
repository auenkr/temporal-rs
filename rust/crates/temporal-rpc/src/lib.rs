//! gRPC listeners and connections of the server (`common/rpc`).
//!
//! - [`tls`] gives out TLS configurations that follow certificate files as they change.
//! - [`server`] accepts connections for `tonic`.
//! - [`client`] connects to other services.

pub mod client;
pub mod server;
pub mod tls;
