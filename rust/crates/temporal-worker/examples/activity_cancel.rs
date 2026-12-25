//! The worker on the public Rust SDK for `evals/worker/testdata/activity_cancel_test.go`: a workflow that
//! cancels a running activity, or with `--replay` the replay of a history on the standard input.
use std::{env, io::Read, time::Duration};

use anyhow::{Result, bail};
use prost::Message;
use serde::{Deserialize, Serialize};
use temporalio_client::{
    Client, ClientOptions, Connection, ConnectionOptions, Url, WorkflowHistory,
};
use temporalio_common::error::ApplicationFailure;
use temporalio_macros::{activities, workflow, workflow_methods};
use temporalio_protos::temporal::api::history::v1::History;
use temporalio_sdk::{
    ActivityCancellationType, ActivityExecutionError, ActivityOptions, Runtime,
    SyncWorkflowContext, Worker, WorkerOptions, WorkflowCancellationToken, WorkflowContext,
    WorkflowContextView, WorkflowResult,
    activities::{ActivityContext, ActivityError},
    workflow_replayer::{WorkflowReplayer, WorkflowReplayerOptions},
};

#[derive(Serialize, Deserialize)]
pub struct Input {
    mode: String,
    millis: u64,
}

pub struct Activities;

#[activities]
impl Activities {
    /// Never sends a heartbeat, so that only a command to the worker can tell it to stop.
    #[activity(name = "work")]
    pub async fn work(ctx: ActivityContext, input: Input) -> Result<String, ActivityError> {
        let millis = match input.mode.as_str() {
            "finish" => input.millis,
            _ => 20_000,
        };
        let told = tokio::select! {
            () = ctx.cancelled() => true,
            () = tokio::time::sleep(Duration::from_millis(millis)) => false,
        };
        match (input.mode.as_str(), told) {
            ("ignore", true) | ("finish", false) => Ok("done".to_owned()),
            (_, true) => Err(ActivityError::cancelled()),
            (_, false) => {
                let error = anyhow::anyhow!("the worker was not told");
                let failure = ApplicationFailure::non_retryable(error);
                Err(ActivityError::application(failure))
            }
        }
    }
}

#[workflow]
#[derive(Default)]
pub struct ActivityCancel {
    cancel: bool,
    outcome: String,
}

#[workflow_methods]
impl ActivityCancel {
    #[run(name = "activity-cancel")]
    pub async fn run(ctx: &mut WorkflowContext<Self>, input: Input) -> WorkflowResult<String> {
        let token = WorkflowCancellationToken::new();
        let options = ActivityOptions::with_start_to_close_timeout(Duration::from_secs(60))
            .cancellation_type(ActivityCancellationType::WaitCancellationCompleted)
            .cancellation_token(token.clone())
            .build();
        let activity = ctx.execute_activity(Activities::work, input, options);
        let request = async {
            let requested = ctx.wait_condition(|state| state.cancel).await;
            token.cancel();
            requested
        };
        let (result, requested) = temporalio_sdk::workflows::join!(activity, request);
        requested?;
        let outcome = match result {
            Ok(value) => value,
            Err(ActivityExecutionError::Cancelled(_)) => "canceled".to_owned(),
            Err(error) => format!("{error:?}"),
        };
        ctx.state_mut(|state| state.outcome.clone_from(&outcome));
        Ok(outcome)
    }

    #[signal]
    pub fn cancel(&mut self, _ctx: &mut SyncWorkflowContext<Self>) {
        self.cancel = true;
    }

    #[query]
    pub fn outcome(&self, _ctx: &WorkflowContextView) -> String {
        self.outcome.clone()
    }
}

async fn replay() -> Result<()> {
    let mut history = Vec::new();
    std::io::stdin().read_to_end(&mut history)?;
    let history = History::decode(&history[..])?;
    let options = WorkflowReplayerOptions::new()
        .register_workflow::<ActivityCancel>()?
        .build();
    let replayer = WorkflowReplayer::new(options)?;
    replayer
        .replay_workflow(WorkflowHistory::from(history))
        .await?;
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    if env::args().nth(1).as_deref() == Some("--replay") {
        return replay().await;
    }
    let endpoint = Url::parse(&format!("http://{}", env::var("TEMPORAL_ADDRESS")?))?;
    let namespace = env::var("TEMPORAL_NAMESPACE")?;
    let runtime = Runtime::from_current_tokio(Default::default())?;
    let connection = Connection::connect(ConnectionOptions::new(endpoint).build()).await?;
    let workers = connection.workers();
    let client = Client::new(connection, ClientOptions::new(namespace.clone()).build())?;
    let options = WorkerOptions::new(env::var("TASK_QUEUE")?)
        .register_workflow::<ActivityCancel>()?
        .register_activities(Activities)
        .build();
    let mut worker = Worker::new(&runtime, client, options)?;
    // Polls from before the SDK knows that the server supports commands do not name a control queue.
    for _ in 0..300 {
        if workers.worker_control_task_queue_enabled(&namespace) {
            println!("ready");
            worker.run().await?;
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    bail!("the SDK has not turned its control queue on")
}
