//! The history service (`go/service/history`). See `doc/memory/history.md` for the architecture,
//! the stages of the port and what is missing.

// The Temporal API keeps deprecated fields in use for compatibility.
#![allow(deprecated)]

pub mod checksum;
pub mod constants;
pub mod effect;
pub mod engine;
pub mod error;
pub mod events;
pub mod handler;
pub mod history_builder;
pub mod queues;
pub mod scheduler;
pub mod shard;
pub mod tasks;
pub mod time;
pub mod workflow;
