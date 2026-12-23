//! The Temporal matching service, interchangeable with `go/service/matching`.
//!
//! The design, and the rules that keep tasks from getting lost, are in `doc/memory/matching.md`.

pub mod backlog_age;
pub mod bits;
pub mod clock;
pub mod compact8;
pub mod counter;
pub mod error;
pub mod fair_level;
pub mod fairness;
pub mod hlc;
pub mod limiter;
pub mod liveness;
pub mod poller_history;
pub mod queue_key;
pub mod task_tracker;
pub mod tqid;
pub mod user_data_merge;
pub mod version_rules;
pub mod version_sets;
