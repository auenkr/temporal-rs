//! Activities that the server starts with its answer to the workflow task that scheduled them, so
//! that they do not go through Matching (`eagerActivityExecutor` in the Go SDK).
//!
//! The server takes such an activity for started, so whoever asks for one has to run it.

use std::sync::Arc;

use temporal_proto::temporal::api::{
    command::v1::{Command, command::Attributes},
    workflowservice::v1::PollActivityTaskQueueResponse,
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use super::Shared;

/// `defaultMaxEagerActivityReservationsPerWorkflowTask`
const MAX_PER_WORKFLOW_TASK: usize = 3;

pub(super) struct EagerActivity {
    task: PollActivityTaskQueueResponse,
    slot: OwnedSemaphorePermit,
}

/// Leaves the request for eager execution only on activities that this worker has room for.
fn reserve(
    commands: &mut [Command],
    task_queue: &str,
    slots: Option<&Arc<Semaphore>>,
) -> Vec<OwnedSemaphorePermit> {
    let mut reserved = Vec::new();
    for command in commands {
        let Some(Attributes::ScheduleActivityTaskCommandAttributes(activity)) =
            &mut command.attributes
        else {
            continue;
        };
        let here = (activity.task_queue.as_ref()).is_some_and(|queue| queue.name == task_queue);
        let slot = slots
            .filter(|_| {
                activity.request_eager_execution && here && reserved.len() < MAX_PER_WORKFLOW_TASK
            })
            .and_then(|slots| slots.clone().try_acquire_owned().ok());
        activity.request_eager_execution = slot.is_some();
        reserved.extend(slot);
    }
    reserved
}

impl Shared {
    pub(super) fn reserve_eager(&self, commands: &mut [Command]) -> Vec<OwnedSemaphorePermit> {
        let slots = (self.registry.has_activities()).then_some(&self.activity_slots);
        reserve(commands, &self.config.task_queue, slots)
    }

    /// Gives back the slots that the server has no activity for.
    pub(super) fn start_eager(
        &self,
        tasks: Vec<PollActivityTaskQueueResponse>,
        slots: Vec<OwnedSemaphorePermit>,
    ) {
        if tasks.len() > slots.len() {
            tracing::error!(
                activities = tasks.len(),
                requested = slots.len(),
                "the server started more eager activities than were requested"
            );
        }
        for (task, slot) in tasks.into_iter().zip(slots) {
            // The receiver only goes away with the worker.
            let _ = self.eager_activities.send(EagerActivity { task, slot });
        }
    }

    pub(super) async fn run_eager(self: Arc<Self>, activity: EagerActivity) {
        self.process_activity_task(activity.task).await;
        drop(activity.slot);
    }
}

#[cfg(test)]
mod tests {
    use temporal_proto::temporal::api::{
        command::v1::ScheduleActivityTaskCommandAttributes, taskqueue::v1::TaskQueue,
    };

    use super::*;

    fn schedule(task_queue: &str, request_eager_execution: bool) -> Command {
        Command {
            attributes: Some(Attributes::ScheduleActivityTaskCommandAttributes(
                ScheduleActivityTaskCommandAttributes {
                    task_queue: Some(TaskQueue {
                        name: task_queue.to_owned(),
                        ..Default::default()
                    }),
                    request_eager_execution,
                    ..Default::default()
                },
            )),
            ..Default::default()
        }
    }

    fn requested(commands: &[Command]) -> Vec<bool> {
        let request = |command: &Command| match &command.attributes {
            Some(Attributes::ScheduleActivityTaskCommandAttributes(activity)) => {
                activity.request_eager_execution
            }
            _ => false,
        };
        commands.iter().map(request).collect()
    }

    #[test]
    fn only_activities_with_a_slot_are_requested() {
        let commands = [
            Command::default(),
            schedule("other", true),
            schedule("own", false),
            schedule("own", true),
            schedule("own", true),
            schedule("own", true),
            schedule("own", true),
        ];
        let run = |slots: Option<usize>| {
            let slots = slots.map(|slots| Arc::new(Semaphore::new(slots)));
            let mut commands = commands.clone();
            let reserved = reserve(&mut commands, "own", slots.as_ref());
            (reserved.len(), requested(&commands))
        };
        let (no, yes) = (false, true);
        assert_eq!(run(None), (0, vec![no; 7]));
        assert_eq!(run(Some(10)), (3, vec![no, no, no, yes, yes, yes, no]));
        assert_eq!(run(Some(2)), (2, vec![no, no, no, yes, yes, no, no]));
    }
}
