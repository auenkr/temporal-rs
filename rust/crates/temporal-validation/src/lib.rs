//! Checks and defaults for what clients send, shared by the services. Clients see the error texts, so
//! they are the same as in Go.

pub mod callbacks;
pub mod defaults;
pub mod histories;
pub mod links;
pub mod priorities;
pub mod search_attributes;
pub mod size;
pub mod start;
#[cfg(test)]
mod testing;
pub mod time_skipping;
pub mod workflow;

/// Lengths and sizes are limited by signed settings, like in Go.
fn len(n: usize) -> i64 {
    i64::try_from(n).unwrap_or(i64::MAX)
}
