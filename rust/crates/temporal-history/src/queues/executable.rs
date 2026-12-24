//! A task in memory, from loading until it is done.

use std::sync::Arc;

use crate::tasks::{Task, TaskState};

pub trait Executable: Send + Sync {
    fn task(&self) -> &Task;

    fn state(&self) -> TaskState;

    /// Makes this task do nothing from now on. Its slice loads it again.
    fn cancel(&self);
}

pub trait ExecutableFactory: Send + Sync {
    fn create(&self, task: Task, reader_id: i64) -> Arc<dyn Executable>;
}
