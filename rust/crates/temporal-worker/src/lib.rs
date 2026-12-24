//! Shared pieces of the system worker service. See `doc/memory/worker.md`.

pub mod deployment;
pub mod per_namespace;
pub mod runtime;
#[cfg(feature = "sdk")]
pub mod sdk;
#[cfg(feature = "sdk")]
pub mod reservation;
