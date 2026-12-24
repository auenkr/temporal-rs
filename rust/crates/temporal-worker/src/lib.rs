//! Shared pieces of the system worker service. See `doc/memory/worker.md`.

pub mod deployment;
pub mod per_namespace;
#[cfg(feature = "sdk")]
pub mod reservation;
pub mod runtime;
#[cfg(feature = "sdk")]
pub mod sdk;
