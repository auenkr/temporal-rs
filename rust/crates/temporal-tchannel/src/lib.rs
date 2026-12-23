//! The subset of the TChannel protocol that ringpop uses, compatible with tchannel-go v1.22.1.
//!
//! A [`Channel`] is client and server at once. Connections carry calls in both directions and are reused:
//! a connection opened by a peer also serves our calls to that peer.
//!
//! Not implemented: relaying, streaming of arguments, retries, health checks, idle sweeps, the Thrift and
//! HTTP argument schemes, and the farmhash checksum (which tchannel-go does not implement either).
//! See `doc/memory/membership.md` for the wire format.

mod channel;
mod checksum;
mod connection;
mod error;
mod fragment;
mod frame;
mod handshake;
mod json;
mod message;

pub use channel::{Channel, ChannelOptions, Handler, InboundCall, Response, TlsOptions};
pub use checksum::ChecksumType;
pub use error::{Error, ErrorCode, SystemError};
pub use json::JsonError;
