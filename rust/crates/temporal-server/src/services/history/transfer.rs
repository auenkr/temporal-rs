//! Active transfer processing. A kind without code here ends in the dead letter queue.
use std::sync::{Arc, Weak};

use crate::startup::Shared;
use async_trait::async_trait;
use temporal_client::{HistoryClient, MatchingClient};
use temporal_common::error::ServiceError;
use temporal_history::engine::child::{ChildTransfer, CloseTransfer};
use temporal_history::error::Error;
use temporal_history::queues::{
    Executable, ExecuteResponse, Executor, QueueEngineFactory, TaskError,
};
use temporal_history::shard::{EngineFactory, ShardContext};
use temporal_history::tasks::TaskKind;

use super::dispatch;
use super::queues::Host;
use super::schedulers::Schedulers;

struct Transfer {
    shard: Weak<dyn ShardContext>,
    /// Like Go, tasks of workflows use clients that do not repeat requests, because the queue repeats
    /// the task. CHASM and the limiters use those that do.
    raw_matching: Arc<dyn MatchingClient>,
    matching: Arc<dyn MatchingClient>,
    raw_history: Arc<dyn HistoryClient>,
    history: Arc<dyn HistoryClient>,
    frontend:Arc<dyn temporal_proto::temporal::api::workflowservice::v1::workflow_service_server::WorkflowService>,
    config:Arc<temporal_dynamicconfig::Collection>,
}

impl Transfer {
    async fn dispatch(&self, executable: &dyn Executable) -> Result<(), TaskError> {
        let task = executable.task();
        if let TaskKind::ReleaseLimiter { limiters } = &task.kind {
            return temporal_history::queues::release_limiters(
                &task.workflow_key.namespace_id,
                limiters,
                |request| async {
                    self.history
                        .batch(tonic::Request::new(request))
                        .await
                        .map(drop)
                        .map_err(ServiceError::from)
                },
            )
            .await;
        }
        if temporal_history::engine::WorkflowApi::is_scheduler_reattach(task) {
            let shard = self.shard.upgrade().ok_or(TaskError::Retry)?;
            let engine = shard.engine().await?;
            let api = engine.workflows().ok_or(TaskError::Retry)?;
            return api
                .check_scheduler_reattach(task)
                .await
                .map_err(TaskError::from);
        }
        if temporal_history::engine::WorkflowApi::is_schedule_export(task) {
            let shard = self.shard.upgrade().ok_or(TaskError::Retry)?;
            let engine = shard.engine().await?;
            let api = engine.workflows().ok_or(TaskError::Retry)?;
            return api
                .export_schedule(task, self.history.as_ref())
                .await
                .map_err(TaskError::from);
        }
        if temporal_history::engine::WorkflowApi::is_namespace_apply(task) {
            let shard = self.shard.upgrade().ok_or(TaskError::Retry)?;
            let engine = shard.engine().await?;
            let api = engine.workflows().ok_or(TaskError::Retry)?;
            api.process_namespace_apply(task).await?;
            return Ok(());
        }
        if temporal_history::engine::WorkflowApi::is_standalone_dispatch(task) {
            let shard = self.shard.upgrade().ok_or(TaskError::Retry)?;
            let engine = shard.engine().await?;
            let api = engine.workflows().ok_or(TaskError::Retry)?;
            if let Some(request) = api.prepare_standalone_dispatch(task).await? {
                dispatch::activity_task(api, self.matching.as_ref(), request).await?;
            }
            return Ok(());
        }
        if matches!(&task.kind,TaskKind::Chasm(c) if c.info.path == ["Invoker"] && c.destination.is_empty())
        {
            let shard = self.shard.upgrade().ok_or(TaskError::Retry)?;
            let engine = shard.engine().await?;
            let api = engine.workflows().ok_or(TaskError::Retry)?;
            api.process_scheduler_outbound(
                task,
                Some(self.frontend.as_ref()),
                #[cfg(feature = "eval-scheduler-chain")]
                Some(self.history.as_ref()),
            )
            .await
            .map_err(TaskError::from)?;
            // The scheduler write has finished. Keep the physical task
            // unacknowledged until a new queue reader takes ownership.
            #[cfg(feature = "eval-scheduler-chain")]
            if let Ok(probe) = std::env::var("EVALS_SCHEDULER_QUEUE")
                && let Some((mode, run)) = probe.split_once(':')
                && run == task.workflow_key.run_id
            {
                eprintln!(
                    "scheduler queue {mode} {run} {} {}",
                    task.task_id,
                    executable.attempt()
                );
                if mode == "hold" {
                    return Err(TaskError::Retry);
                }
            }
            return Ok(());
        }
        if !matches!(
            task.kind,
            TaskKind::Workflow { .. }
                | TaskKind::StartChildExecution { .. }
                | TaskKind::Activity { .. }
                | TaskKind::CloseExecution { .. }
                | TaskKind::CancelExecution { .. }
                | TaskKind::SignalExecution { .. }
                | TaskKind::DeleteExecution { .. }
                | TaskKind::ResetWorkflow { .. }
        ) {
            return Err(Error::NotPorted("transfer task kind").into());
        }
        let shard = self.shard.upgrade().ok_or(TaskError::Retry)?;
        let engine = shard.engine().await?;
        let api = engine.workflows().ok_or(TaskError::Retry)?;
        if matches!(task.kind, TaskKind::ResetWorkflow { .. }) {
            return api.auto_reset(task).await;
        }
        if matches!(task.kind, TaskKind::StartChildExecution { .. }) {
            let next = match api.prepare_child_transfer(task).await? {
                None => return Ok(()),
                Some(ChildTransfer::Schedule(request)) => Some(request),
                Some(ChildTransfer::Start(request)) => {
                    let response = match self
                        .raw_history
                        .start_workflow_execution(tonic::Request::new(*request))
                        .await
                    {
                        Ok(response) => response,
                        Err(status) => {
                            api.child_start_failed(task, ServiceError::from(status))
                                .await?;
                            return Ok(());
                        }
                    };
                    api.child_started(task, response.into_inner()).await?
                }
            };
            if let Some(request) = next {
                self.raw_history
                    .schedule_workflow_task(tonic::Request::new(request))
                    .await
                    .map_err(ServiceError::from)?;
            }
            return Ok(());
        }
        if matches!(task.kind, TaskKind::CancelExecution { .. }) {
            if let Some(transfer) = api.prepare_cancel_transfer(task).await? {
                let request = tonic::Request::new(transfer.request.clone());
                let answer = self
                    .raw_history
                    .request_cancel_workflow_execution(request)
                    .await;
                let answer = answer.map(drop).map_err(ServiceError::from);
                api.finish_cancel(task, transfer, answer).await?;
            }
            return Ok(());
        }
        if matches!(task.kind, TaskKind::SignalExecution { .. }) {
            if let Some(transfer) = api.prepare_signal_transfer(task).await? {
                let request = tonic::Request::new(transfer.request.clone());
                let answer = self.raw_history.signal_workflow_execution(request).await;
                let answer = answer.map(drop).map_err(ServiceError::from);
                if api.finish_signal(task, &transfer, answer).await? {
                    self.raw_history
                        .remove_signal_mutable_state(tonic::Request::new(transfer.forget_request()))
                        .await
                        .map_err(ServiceError::from)?;
                }
            }
            return Ok(());
        }
        if matches!(task.kind, TaskKind::DeleteExecution { .. }) {
            return api.delete_execution(task, true).await;
        }
        if let TaskKind::CloseExecution {
            delete_after_close, ..
        } = task.kind
        {
            for action in api.prepare_parent_notification(task).await? {
                let result = match action {
                    CloseTransfer::Processor(parent, children) => {
                        let mut batch = Vec::with_capacity(children.len());
                        for mut child in children {
                            if child.namespace_id.is_empty() {
                                match shard.services().namespaces.by_name(&child.namespace).await {
                                    Ok(ns) => child.namespace_id = ns.id().to_owned(),
                                    Err(e)
                                        if matches!(
                                            e.kind(),
                                            temporal_common::error::ErrorKind::NamespaceNotFound(_)
                                        ) =>
                                    {
                                        continue;
                                    }
                                    Err(e) => return Err(e.into()),
                                }
                            }
                            batch.push(child);
                        }
                        if !batch.is_empty() {
                            #[cfg(feature = "eval-parent-routing")]
                            {
                                let ns = shard
                                    .services()
                                    .namespaces
                                    .by_id(&task.workflow_key.namespace_id)
                                    .await?;
                                if ns.is_global()
                                    || ns.id() != task.workflow_key.namespace_id
                                    || batch.iter().any(|c| {
                                        c.namespace != ns.name() || c.namespace_id != ns.id()
                                    })
                                {
                                    return Err(TaskError::Retry);
                                }
                            }
                            temporal_worker::parent_close::dispatch(
                                self.frontend.as_ref(),
                                &self.config,
                                parent,
                                batch,
                            )
                            .await?;
                        }
                        continue;
                    }
                    CloseTransfer::Notify(req) => self
                        .raw_history
                        .record_child_execution_completed(tonic::Request::new(*req))
                        .await
                        .map(drop),
                    CloseTransfer::Terminate(req) => self
                        .raw_history
                        .terminate_workflow_execution(tonic::Request::new(*req))
                        .await
                        .map(drop),
                    CloseTransfer::Cancel(req) => self
                        .raw_history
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
            if delete_after_close {
                return api.delete_execution(task, false).await;
            }
            return Ok(());
        }
        if matches!(task.kind, TaskKind::Activity { .. }) {
            if let Some(request) = api.prepare_activity_transfer(task).await? {
                dispatch::activity_task(api, self.raw_matching.as_ref(), request).await?;
            }
            return Ok(());
        }
        if let Some(request) = api.prepare_workflow_transfer(task).await? {
            dispatch::workflow_task(api, self.raw_matching.as_ref(), request).await?;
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

/// Creates the queues of each shard. The caller starts and stops the schedulers.
pub fn build(
    shared: &Shared,
    host: Host,
    visibility: Arc<dyn temporal_persistence_visibility_manager::VisibilityManager>,
) -> Result<(Arc<Schedulers>, Arc<dyn EngineFactory>), String> {
    #[cfg(feature = "eval-parent-routing")]
    {
        let stores = &shared.config.persistence;
        let local = stores
            .data_stores
            .get(&stores.default_store)
            .and_then(|s| s.sql.as_ref())
            .is_some_and(|s| {
                matches!(s.plugin_name.as_str(), "postgres12" | "postgres12_pgx")
                    && s.connect_protocol == "tcp"
                    && s.connect_addr == "127.0.0.1:5432"
                    && s.connect_attributes.is_empty()
                    && matches!(
                        s.database_name.as_str(),
                        "temporal_parent_rh_go_go"
                            | "temporal_parent_rh_go_rust"
                            | "temporal_parent_rh_rust_go"
                    )
            });
        if !local
            || shared.cluster.is_global_namespace_enabled()
            || !shared.host.address().starts_with("127.0.0.1:")
            || !temporal_worker::parent_close::valid_eval_route()
        {
            return Err("parent routing requires a disposable local History fixture".into());
        }
    }
    let raw_matching = shared.raw_matching().map_err(|e| e.to_string())?;
    let matching = shared.matching().map_err(|e| e.to_string())?;
    let callbacks = Arc::new(super::callback::Delivery::new(shared)?);
    let endpoints = shared
        .persistence
        .nexus_endpoint_manager()
        .map_err(|err| err.to_string())?;
    let raw_history = shared.clients.history();
    let history = shared.history();
    let frontend = shared.frontend();
    let config = shared.dynamic_config.clone();
    let schedulers = host.schedulers.clone();
    let factory = QueueEngineFactory(move |shard: &Arc<dyn ShardContext>| {
        let transfer = Arc::new(Transfer {
            shard: Arc::downgrade(shard),
            raw_matching: raw_matching.clone(),
            matching: matching.clone(),
            raw_history: raw_history.clone(),
            history: history.clone(),
            frontend: frontend.clone(),
            config: config.clone(),
        });
        super::background::queues(
            &host,
            shard,
            transfer,
            raw_matching.clone(),
            matching.clone(),
            visibility.clone(),
            callbacks.clone(),
            endpoints.clone(),
        )
    });
    Ok((schedulers, Arc::new(factory)))
}
