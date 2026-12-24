//! Active transfer processing. Leave unimplemented tasks pending for recovery.
use std::sync::{Arc, Weak};
use std::time::Duration;

use crate::startup::Shared;
use async_trait::async_trait;
use temporal_client::{HistoryClient, MatchingClient};
use temporal_common::clock::RealTimeSource;
use temporal_common::error::ServiceError;
use temporal_dynamicconfig::keys;
use temporal_history::engine::child::{ChildTransfer, CloseTransfer};
use temporal_history::queues::{
    DlqOptions, DlqWriter, Executable, ExecuteResponse, Executor, Monitor, MonitorOptions,
    PriorityAssigner, QueueContext, QueueEngineFactory, QueueOptions, Rescheduler, TaskError,
    ThrottleState,
};
use temporal_history::scheduler::{FifoScheduler, Priority};
use temporal_history::shard::{EngineFactory, ShardContext};
use temporal_history::tasks::{CategoryType, TaskKind};

pub type Workers = FifoScheduler<dyn Executable>;

struct Transfer {
    shard: Weak<dyn ShardContext>,
    matching: Arc<dyn MatchingClient>,
    history: Arc<dyn HistoryClient>,
}

impl Transfer {
    async fn dispatch(&self, executable: &dyn Executable) -> Result<(), TaskError> {
        let task = executable.task();
        if !matches!(
            task.kind,
            TaskKind::Workflow { .. }
                | TaskKind::StartChildExecution { .. }
                | TaskKind::Activity { .. }
                | TaskKind::CloseExecution {
                    delete_after_close: false,
                    ..
                }
        ) {
            return Err(TaskError::DependencyNotCompleted);
        }
        let shard = self.shard.upgrade().ok_or(TaskError::Retry)?;
        let engine = shard.engine().await?;
        let api = engine.workflows().ok_or(TaskError::Retry)?;
        if matches!(task.kind, TaskKind::StartChildExecution { .. }) {
            let next = match api.prepare_child_transfer(task).await? {
                None => return Ok(()),
                Some(ChildTransfer::Schedule(request)) => Some(request),
                Some(ChildTransfer::Start(request)) => {
                    let response = match self
                        .history
                        .start_workflow_execution(tonic::Request::new(*request))
                        .await
                    {
                        Ok(response) => response,
                        Err(status) if status.code() == tonic::Code::AlreadyExists => {
                            api.child_already_exists(task).await?;
                            return Ok(());
                        }
                        Err(status) => return Err(ServiceError::from(status).into()),
                    };
                    api.child_started(task, response.into_inner()).await?
                }
            };
            if let Some(request) = next {
                self.history
                    .schedule_workflow_task(tonic::Request::new(request))
                    .await
                    .map_err(ServiceError::from)?;
            }
            return Ok(());
        }
        if matches!(task.kind, TaskKind::CloseExecution { .. }) {
            for action in api.prepare_parent_notification(task).await? {
                let result = match action {
                    CloseTransfer::Notify(req) => self
                        .history
                        .record_child_execution_completed(tonic::Request::new(*req))
                        .await
                        .map(drop),
                    CloseTransfer::Terminate(req) => self
                        .history
                        .terminate_workflow_execution(tonic::Request::new(*req))
                        .await
                        .map(drop),
                    CloseTransfer::Cancel(req) => self
                        .history
                        .request_cancel_workflow_execution(tonic::Request::new(*req))
                        .await
                        .map(drop),
                };
                match result {
                    Ok(()) => {}
                    Err(status) if status.code() == tonic::Code::NotFound => {}
                    Err(status) => return Err(ServiceError::from(status).into()),
                }
            }
            return Ok(());
        }
        if matches!(task.kind, TaskKind::Activity { .. }) {
            if let Some(request) = api.prepare_activity_transfer(task).await? {
                self.matching
                    .add_activity_task(tonic::Request::new(request))
                    .await
                    .map_err(ServiceError::from)?;
            }
            return Ok(());
        }
        if let Some(request) = api.prepare_workflow_transfer(task).await? {
            self.matching
                .add_workflow_task(tonic::Request::new(request))
                .await
                .map_err(ServiceError::from)?;
        }
        Ok(())
    }
}

#[async_trait]
impl Executor for Transfer {
    async fn execute(&self, executable: &dyn Executable) -> ExecuteResponse {
        ExecuteResponse {
            metric_tags: Vec::new(),
            executed_as_active: true,
            result: self.dispatch(executable).await,
        }
    }
}

pub fn build(
    shared: &Shared,
    visibility: Arc<dyn temporal_persistence_visibility_manager::VisibilityManager>,
) -> Result<(Arc<Workers>, Arc<dyn EngineFactory>), String> {
    let matching = shared.matching().map_err(|e| e.to_string())?;
    let callbacks = Arc::new(super::callback::Delivery::new(shared)?);
    let history = shared.clients.history();
    let workers = Arc::new(Workers::new(
        1024,
        keys::TRANSFER_PROCESSOR_SCHEDULER_WORKER_COUNT.get(&shared.dynamic_config),
    ));
    let scheduler = workers.clone();
    let settings = keys::TASK_THROTTLE_CONTROLLER.get(&shared.dynamic_config);
    let throttle = Arc::new(ThrottleState::new(
        Arc::new(move || settings.get()),
        Arc::new(RealTimeSource),
        shared.metrics.clone(),
    ));
    let writer = Arc::new(DlqWriter::new(
        shared
            .persistence
            .history_task_queue_manager()
            .map_err(|e| e.to_string())?,
        shared.namespaces.clone(),
        Arc::new(()),
        shared.metrics.clone(),
    ));
    let factory = QueueEngineFactory(move |shard: &Arc<dyn ShardContext>| {
        let services = shard.services();
        let time = services.time_source.clone();
        let metrics = services.metrics.clone();
        let (monitor, _) = Monitor::new(
            CategoryType::Immediate,
            time.clone(),
            metrics.clone(),
            MonitorOptions {
                pending_tasks_critical_count: Arc::new(|| 0),
                reader_stuck_critical_attempts: Arc::new(|| 0),
                reader_stuck_shadow_mode: Arc::new(|| false),
                slice_count_critical_threshold: Arc::new(|| 0),
            },
        );
        let context = Arc::new(QueueContext {
            executor: Arc::new(Transfer {
                shard: Arc::downgrade(shard),
                matching: matching.clone(),
                history: history.clone(),
            }),
            scheduler: scheduler.clone(),
            rescheduler: Arc::new(Rescheduler::new(
                scheduler.clone(),
                time.clone(),
                metrics.clone(),
                throttle.clone(),
            )),
            priorities: PriorityAssigner::Fixed(Priority::High),
            time,
            metrics,
            namespaces: services.namespaces.clone(),
            clusters: services.clusters.clone(),
            names: Arc::new(()),
            throttle: throttle.clone(),
            dlq: DlqOptions {
                writer: writer.clone(),
                enabled: Arc::new(|| false),
                max_unexpected_attempts: Arc::new(|| 10),
                internal_errors: Arc::new(|| false),
                rules: Default::default(),
            },
        });
        let transfer = QueueOptions {
            context,
            monitor: Arc::new(monitor),
            batch_size: 100.try_into().unwrap(),
            max_pending: 2048.try_into().unwrap(),
            poll_interval: Duration::from_secs(1),
            compact: true,
        };
        super::background::queues(shard, transfer, visibility.clone(), callbacks.clone())
    });
    Ok((workers, Arc::new(factory)))
}
