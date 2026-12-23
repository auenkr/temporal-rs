//! FarmHash with the functions the server persists or shares between hosts. The crate is a port of
//! the C++ library, as is the Go module; `tests/reference.rs` compares them over random keys.

pub use farmhash::{fingerprint32, fingerprint64, hash32};
