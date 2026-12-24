//! A task in memory, from loading until it is done.

use std::sync::Arc;

use super::TaskError;
use crate::scheduler::{self, Priority};
use crate::tasks::{Task, TaskState};
use crate::time::Time;

pub trait Executable: scheduler::Task<Error = TaskError> {
    fn task(&self) -> &Task;

    fn state(&self) -> TaskState;

    /// Makes this task do nothing from now on. Its slice loads it again.
    fn cancel(&self);

    /// The number of the current attempt, starting with 1.
    fn attempt(&self) -> i64;

    fn priority(&self) -> Priority;

    /// When the task was last given to the scheduler.
    fn scheduled_time(&self) -> Time;

    fn set_scheduled_time(&self, time: Time);

    /// Whether a [`super::ThrottleState`] gave a token for the next attempt.
    fn set_throttle_admitted(&self, admitted: bool);
}

pub trait ExecutableFactory: Send + Sync {
    fn create(&self, task: Task, reader_id: i64) -> Arc<dyn Executable>;
}
