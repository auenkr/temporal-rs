//! Shared pieces of the system worker service. See `doc/memory/worker.md`.

#[cfg(feature = "sdk")]
mod batch;
pub mod deployment;
pub mod per_namespace;
#[cfg(feature = "sdk")]
pub mod reservation;
pub mod runtime;
pub mod scheduler;
#[cfg(feature = "sdk")]
pub mod sdk;
