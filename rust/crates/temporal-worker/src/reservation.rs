//! Go's schedule ID reservation uses the command event ID as its durable timer ID.
//! SDK Core exposes the sequence field that the high-level timer API does not.

use anyhow::{Context, bail, ensure};
use prost::Message;
use std::collections::HashMap;
use temporalio_client::Connection;
use temporalio_common::{
    protos::{
        coresdk::{
            workflow_activation::{
                WorkflowActivation, remove_from_cache::EvictionReason,
                workflow_activation_job::Variant as Job,
            },
            workflow_commands::{CancelTimer, StartTimer, workflow_command::Variant as Command},
            workflow_completion::WorkflowActivationCompletion,
        },
        temporal::api::history::v1::History,
    },
    worker::WorkerTaskTypes,
};
use temporalio_sdk_core::{
    CoreRuntime, PollError, Worker, WorkerConfig, WorkerVersioningStrategy, init_replay_worker,
    init_worker,
    replay::{HistoryForReplay, ReplayWorkerInput},
};
use tokio_util::sync::CancellationToken;

const WORKFLOW: &str = "temporal-sys-dummy-workflow";

fn config(namespace: &str, queue: &str) -> anyhow::Result<WorkerConfig> {
    ensure!(
        !queue.is_empty() && !queue.starts_with("temporal-sys-"),
        "use an isolated queue"
    );
    WorkerConfig::builder()
        .namespace(namespace.to_owned())
        .task_queue(queue.to_owned())
        .task_types(WorkerTaskTypes::workflow_only())
        .versioning_strategy(WorkerVersioningStrategy::None {
            build_id: "schedule-reservation".into(),
        })
        .build()
        .map_err(anyhow::Error::msg)
}

#[derive(Default)]
struct Reservations {
    timers: HashMap<String, u32>,
    initialized: bool,
}

impl Reservations {
    fn activate(
        &mut self,
        activation: WorkflowActivation,
    ) -> anyhow::Result<WorkflowActivationCompletion> {
        let id = activation.run_id;
        let mut commands = Vec::new();
        for job in activation.jobs {
            match job.variant.context("missing activation job")? {
                Job::InitializeWorkflow(start) => {
                    ensure!(
                        start.workflow_type == WORKFLOW,
                        "unexpected workflow type {}",
                        start.workflow_type
                    );
                    // WorkflowTaskCompleted follows WorkflowTaskStarted. The first command
                    // is the next event after that, including after a task timeout/retry.
                    let seq = activation
                        .history_length
                        .checked_add(2)
                        .context("timer ID overflow")?;
                    ensure!(
                        self.timers.insert(id.clone(), seq).is_none(),
                        "duplicate initialization"
                    );
                    self.initialized = true;
                    commands.push(Command::StartTimer(StartTimer {
                        seq,
                        start_to_fire_timeout: Some(
                            std::time::Duration::from_secs(900).try_into()?,
                        ),
                    }));
                }
                Job::FireTimer(timer) => {
                    ensure!(
                        self.timers.remove(&id) == Some(timer.seq),
                        "unexpected timer firing"
                    );
                    commands.push(Command::CompleteWorkflowExecution(Default::default()));
                }
                Job::CancelWorkflow(_) => {
                    let seq = self
                        .timers
                        .remove(&id)
                        .context("no reservation timer to cancel")?;
                    commands.push(Command::CancelTimer(CancelTimer { seq }));
                    commands.push(Command::CancelWorkflowExecution(Default::default()));
                }
                Job::RemoveFromCache(remove) => {
                    self.timers.remove(&id);
                    ensure!(
                        matches!(
                            remove.reason(),
                            EvictionReason::CacheFull | EvictionReason::LangRequested
                        ),
                        "workflow evicted: {:?}: {}",
                        remove.reason(),
                        remove.message
                    );
                }
                Job::UpdateRandomSeed(_) | Job::SignalWorkflow(_) => {}
                other => bail!("unsupported schedule reservation activation: {other:?}"),
            }
        }
        Ok(WorkflowActivationCompletion::from_cmds(id, commands))
    }
}

async fn poll(worker: &Worker, replay: bool) -> anyhow::Result<()> {
    let mut state = Reservations::default();
    loop {
        match worker.poll_workflow_activation().await {
            Ok(activation) => {
                worker
                    .complete_workflow_activation(state.activate(activation)?)
                    .await?
            }
            Err(PollError::ShutDown) => break,
            Err(error) => return Err(error.into()),
        }
    }
    ensure!(
        !replay || state.initialized,
        "replay did not initialize the workflow"
    );
    Ok(())
}

pub async fn replay(bytes: &[u8]) -> anyhow::Result<()> {
    let history = History::decode(bytes)?;
    let input = HistoryForReplay::new(history, "reservation");
    let worker = init_replay_worker(ReplayWorkerInput::new(
        config("replay", "reservation")?,
        futures::stream::iter([input]),
    ))?;
    poll(&worker, true).await?;
    worker.finalize_shutdown().await;
    Ok(())
}

pub async fn run(
    connection: Connection,
    namespace: &str,
    queue: &str,
    stop: CancellationToken,
) -> anyhow::Result<()> {
    let runtime = CoreRuntime::new_assume_tokio(Default::default())?;
    let worker = init_worker(&runtime, config(namespace, queue)?, connection)?;
    worker.validate().await?;
    {
        let polling = poll(&worker, false);
        tokio::pin!(polling);
        tokio::select! {
            result = &mut polling => result?,
            () = stop.cancelled() => {
                worker.initiate_shutdown();
                polling.await?;
            }
        }
    }
    worker.finalize_shutdown().await;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use temporalio_common::protos::coresdk::{
        workflow_activation::{InitializeWorkflow, WorkflowActivationJob},
        workflow_completion::workflow_activation_completion::Status,
    };

    fn commands(state: &mut Reservations, length: u32, job: Job) -> Vec<Command> {
        let result = state
            .activate(WorkflowActivation {
                run_id: "run".into(),
                history_length: length,
                jobs: vec![WorkflowActivationJob { variant: Some(job) }],
                ..Default::default()
            })
            .unwrap();
        let Some(Status::Successful(success)) = result.status else {
            panic!("failed activation")
        };
        success
            .commands
            .into_iter()
            .map(|command| command.variant.unwrap())
            .collect()
    }

    #[test]
    fn timer_uses_event_number_and_cancels_before_execution() {
        for length in [3, 6, 17] {
            let mut state = Reservations::default();
            let start = Job::InitializeWorkflow(InitializeWorkflow {
                workflow_type: WORKFLOW.into(),
                ..Default::default()
            });
            let started = commands(&mut state, length, start);
            assert!(
                matches!(started.as_slice(), [Command::StartTimer(timer)] if timer.seq==length+2)
            );
            let canceled = commands(
                &mut state,
                length + 5,
                Job::CancelWorkflow(Default::default()),
            );
            assert!(
                matches!(canceled.as_slice(), [Command::CancelTimer(timer), Command::CancelWorkflowExecution(_)] if timer.seq==length+2)
            );
            assert!(state.timers.is_empty());
        }
    }
}
