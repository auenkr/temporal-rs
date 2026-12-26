//! The Temporal matching service, interchangeable with `go/service/matching`.
//!
//! The design, and the rules that keep tasks from getting lost, are in `doc/memory/matching.md`.
// Older workers and nodes still use the deprecated fields.
#![allow(deprecated)]

pub mod backlog;
pub mod backlog_age;
pub mod bits;
pub mod call;
pub mod client;
pub mod clock;
pub mod compact8;
pub mod config;
pub mod counter;
mod deployment_sync;
mod describe;
mod dispatch;
mod eager;
pub mod engine;
pub mod error;
pub mod fair_level;
pub mod fairness;
pub mod fc;
pub mod fc_manager;
mod force_load;
pub mod forwarder;
pub mod handler;
pub mod hlc;
pub mod hooks;
pub mod inbound;
pub mod lease_turns;
pub mod limiter;
pub mod liveness;
pub mod matcher;
pub mod matcher_data;
mod nexus;
pub mod nexus_endpoints;
mod outstanding;
pub mod partition_counts;
pub mod partition_engine;
mod partition_jobs;
pub mod partition_routing;
pub mod partition_scaler;
mod pending;
pub mod persistence;
pub mod physical_queue;
pub mod poll;
pub mod poller_history;
mod query;
pub mod queue_key;
pub mod rate_limits;
mod reachability;
pub mod scale_manager;
mod scaling;
pub mod services;
mod sessions;
pub mod stats;
pub mod task;
pub mod task_tracker;
#[cfg(test)]
mod testing;
pub mod unload;
pub mod user_data;
pub mod user_data_merge;
mod replication_events;
mod user_data_replication;
mod user_data_rpc;
pub mod validator;
pub mod version_rules;
pub mod version_sets;
mod worker_polls;
pub mod workers;

use std::sync::{Mutex, MutexGuard, PoisonError};

/// Locks a mutex whose holders do not leave its value inconsistent when they panic.
pub(crate) fn lock<T: ?Sized>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}
