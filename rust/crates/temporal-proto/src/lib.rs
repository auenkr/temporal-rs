//! Messages, gRPC clients and gRPC servers for the public Temporal API, the internal server APIs
//! and the CHASM components.
//!
//! Modules follow the protobuf packages, for example [`temporal::api::common::v1`],
//! [`temporal::server::api::historyservice::v1`] and
//! [`temporal::server::chasm::lib::scheduler::proto::v1`].
//!
//! Decoding drops unknown fields, unlike Go. Read `doc/memory/protobuf.md` before decoding,
//! modifying and re-encoding anything that is persisted or forwarded.

// The rest of this crate is generated.
#![allow(clippy::all, deprecated, rustdoc::all)]

include!(concat!(env!("OUT_DIR"), "/includes.rs"));

/// Encoded `google.protobuf.FileDescriptorSet` of every compiled file and its imports, including
/// custom options.
pub const FILE_DESCRIPTOR_SET: &[u8] =
    include_bytes!(concat!(env!("OUT_DIR"), "/descriptors.binpb"));
