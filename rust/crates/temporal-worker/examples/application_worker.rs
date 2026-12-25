//! Official SDK counterpart to the general Go application worker.
//! Workflow names, signals, queries and JSON payloads are shared with the Go driver.
#[path = "application_worker/driver.rs"]
mod driver;
use anyhow::{Result, ensure};
use std::{env, process, time::Duration};
use temporalio_client::{Client, ClientOptions, Connection, ConnectionOptions, Url};
use temporalio_macros::{activities, workflow, workflow_methods};
use temporalio_sdk::{
    ActivityCancellationType, ActivityExecutionError, ActivityOptions, Runtime,
    SyncWorkflowContext, TimerResult, Worker, WorkerOptions, WorkflowCancellationToken,
    WorkflowContext, WorkflowContextView, WorkflowResult, WorkflowTermination,
    activities::{ActivityContext, ActivityError},
};

#[workflow]
#[derive(Default)]
pub struct Complete {}

#[workflow_methods]
impl Complete {
    #[run(name = "completeWorkflow")]
    pub async fn run(_ctx: &mut WorkflowContext<Self>, input: String) -> WorkflowResult<String> {
        Ok(format!("completed:{input}"))
    }
}

pub struct EchoActivities;
#[activities]
impl EchoActivities {
    #[activity(name = "checkpointActivity")]
    pub async fn checkpoint(ctx: ActivityContext) -> Result<String, ActivityError> {
        let saved: Option<String> = ctx.heartbeat_details().deserialize()?;
        match (ctx.info().attempt, saved) {
            (1, None) => {
                ctx.record_heartbeat(uuid::Uuid::new_v4().to_string())
                    .await?;
                Err(ActivityError::WillCompleteAsync)
            }
            (2, Some(value)) => Ok(value),
            other => Err(anyhow::anyhow!("unexpected checkpoint attempt {other:?}").into()),
        }
    }

    #[activity(name = "heartbeatWork")]
    pub async fn heartbeat_work(
        ctx: ActivityContext,
        marker: String,
    ) -> Result<String, ActivityError> {
        loop {
            ctx.record_heartbeat(marker.clone()).await?;
            tokio::select! {
                () = ctx.cancelled() => return Err(ActivityError::cancelled()),
                () = tokio::time::sleep(Duration::from_millis(100)) => {}
            }
        }
    }

    #[activity(name = "echo")]
    pub async fn echo(_ctx: ActivityContext, value: String) -> Result<String, ActivityError> {
        Ok(value)
    }
}

#[workflow]
#[derive(Default)]
pub struct WithActivity {}

#[workflow_methods]
impl WithActivity {
    #[run(name = "activityWorkflow")]
    pub async fn run(ctx: &mut WorkflowContext<Self>, input: String) -> WorkflowResult<String> {
        let options = ActivityOptions::with_start_to_close_timeout(Duration::from_secs(10)).build();
        Ok(ctx
            .execute_activity(EchoActivities::echo, input, options)
            .await?)
    }
}

#[workflow]
#[derive(Default)]
pub struct Wait {
    value: Option<String>,
}

#[workflow_methods]
impl Wait {
    #[run(name = "waitWorkflow")]
    pub async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<String> {
        ctx.wait_condition(|state| state.value.is_some()).await?;
        Ok(ctx.state(|state| state.value.clone().expect("finish signal received")))
    }

    #[signal]
    pub fn finish(&mut self, _ctx: &mut SyncWorkflowContext<Self>, value: String) {
        self.value = Some(value);
    }

    #[query]
    pub fn state(&self, _ctx: &WorkflowContextView) -> String {
        self.value
            .as_ref()
            .map_or_else(|| "waiting".to_owned(), |value| format!("finished:{value}"))
    }
}

#[workflow]
#[derive(Default)]
pub struct CancelWait {}

#[workflow_methods]
impl CancelWait {
    #[run(name = "cancelWorkflow")]
    pub async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<()> {
        let timer = ctx.timer(Duration::from_secs(3600)).await;
        assert_eq!(timer, TimerResult::Cancelled);
        // Mirror Go's disconnected cleanup after the parent token is cancelled.
        let options = ActivityOptions::with_start_to_close_timeout(Duration::from_secs(10))
            .cancellation_token(WorkflowCancellationToken::new())
            .build();
        let value = ctx
            .execute_activity(EchoActivities::echo, "cleanup".to_string(), options)
            .await?;
        assert_eq!(value, "cleanup");
        Err(WorkflowTermination::cancelled())
    }
}

#[workflow]
#[derive(Default)]
pub struct HeartbeatCancel {}

#[workflow_methods]
impl HeartbeatCancel {
    #[run(name = "heartbeatCancelWorkflow")]
    pub async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<()> {
        let options = ActivityOptions::with_start_to_close_timeout(Duration::from_secs(60))
            .heartbeat_timeout(Duration::from_secs(2))
            .cancellation_type(ActivityCancellationType::WaitCancellationCompleted)
            .build();
        let result = ctx
            .execute_activity(EchoActivities::heartbeat_work, "ready".to_string(), options)
            .await;
        assert!(
            matches!(result, Err(ActivityExecutionError::Cancelled(_))),
            "expected canceled activity, got {result:?}"
        );
        let cleanup = ActivityOptions::with_start_to_close_timeout(Duration::from_secs(10))
            .cancellation_token(WorkflowCancellationToken::new())
            .build();
        let value = ctx
            .execute_activity(EchoActivities::echo, "cleanup".to_string(), cleanup)
            .await?;
        assert_eq!(value, "cleanup");
        Err(WorkflowTermination::cancelled())
    }
}

#[workflow]
#[derive(Default)]
pub struct HeartbeatRetry {}

#[workflow_methods]
impl HeartbeatRetry {
    #[run(name = "heartbeatRetryWorkflow")]
    pub async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<String> {
        let policy = temporalio_common::RetryPolicy::builder()
            .initial_interval(Duration::from_millis(100))
            .maximum_attempts(2)
            .build();
        let options = ActivityOptions::with_start_to_close_timeout(Duration::from_secs(60))
            .heartbeat_timeout(Duration::from_secs(2))
            .retry_policy(policy)
            .build();
        Ok(ctx
            .execute_activity(EchoActivities::checkpoint, (), options)
            .await?)
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let namespace = env::var("TEMPORAL_NAMESPACE")?;
    ensure!(
        namespace.starts_with("evals-"),
        "expected an isolated eval namespace"
    );
    let endpoint = Url::parse(&env::var("TEMPORAL_ADDRESS")?)?;
    if env::args().nth(1).as_deref() == Some("--driver") {
        return driver::run(endpoint, namespace).await;
    }
    let runtime = Runtime::from_current_tokio(Default::default())?;
    let identity = format!("rust-sdk-{}@{namespace}", process::id());
    let connection =
        Connection::connect(ConnectionOptions::new(endpoint).identity(identity).build()).await?;
    let client = Client::new(connection, ClientOptions::new(namespace).build())?;
    let options = WorkerOptions::new(env::var("TASK_QUEUE")?)
        .register_workflow::<Complete>()?
        .register_workflow::<WithActivity>()?
        .register_workflow::<Wait>()?
        .register_workflow::<CancelWait>()?
        .register_workflow::<HeartbeatCancel>()?
        .register_workflow::<HeartbeatRetry>()?
        .register_activities(EchoActivities)
        .build();
    let mut worker = Worker::new(&runtime, client, options)?;
    worker.run().await?;
    Ok(())
}
