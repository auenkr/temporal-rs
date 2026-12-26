//! Temporal persistence: store traits over opaque blobs and their database implementations.
//!
//! The Go equivalents live in `go/common/persistence`. A Go and a Rust node may work on the same
//! rows at the same time, so lock order, transaction boundaries and conditional writes follow Go.

pub mod archival;
pub mod blob;
pub mod error;
pub mod manager;
pub mod queue_v2_util;
pub mod serialization;
pub mod sql;
pub mod store;
pub mod tasks;
pub mod time;
pub mod token;
pub mod types;
pub mod uuid_bytes;
pub mod version_history;
pub mod wire;

pub use blob::{DataBlob, EncodingType};
pub use error::{PersistenceError, Result};
pub use serialization::Stored;
