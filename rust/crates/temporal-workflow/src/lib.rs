//! Runs workflows that a Go worker can take over, and the other way round.
//!
//! The system workflows of the Go server run on the Go SDK. Its histories hold markers, command IDs and
//! flags that Temporal's SDK Core neither reads nor writes, so a workflow that runs while a Go worker is
//! replaced by a Rust one can only go on if the Rust side follows the Go SDK exactly. This crate does
//! that for the parts that the server uses: see `doc/memory/workflow-runtime.md`.

pub mod command;
mod context;
mod env;
mod events;
mod execution;
mod failure;
mod flags;
mod history;
mod local;
mod markers;
mod matching;
mod registry;
mod replay;
mod task;
mod update;
pub mod value;
pub mod worker;

pub use context::{
    ActivityOptions, CancelHandle, ChildFuture, ChildOptions, Context, Future,
    LocalActivityOptions, Lock, ReceiveChannel, Selector, Settable,
};
pub use env::Info;
pub use failure::{Error, FailedActivity, FailedChild};
pub use history::HistoryPages;
pub use local::{ActivityContext, ActivityInfo};
pub use registry::{ContinueAsNew, Exit, Registry, WorkflowResult};
pub use replay::replay;
pub use task::{Completion, Heartbeat, Responder, Run, TaskError, WorkerOptions, WorkflowTask};
pub use temporal_common::go::Duration;
pub use update::UpdateInfo;
