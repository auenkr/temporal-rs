use crate::{
    call::CallContext,
    client::rpc::call,
    engine::{Engine, Manager},
    error::{Error, Result},
    task::{QueryTask, Task, reprocess_error},
};
use prost::Message;
use std::sync::Arc;
use temporal_common::tqid::Partition;
use temporal_dynamicconfig::keys;
use temporal_proto::temporal::api::{
    enums::v1::TaskQueueType, history::v1::History, workflowservice::v1 as workflow,
};
use temporal_proto::temporal::server::api::{
    historyservice::v1 as history, matchingservice::v1::*, persistence::v1::TaskInfo,
    token::v1::QueryTask as Token,
};

impl Engine {
    pub(crate) fn timestamp(&self) -> prost_types::Timestamp {
        let now = self.services.queues.time.now();
        prost_types::Timestamp {
            seconds: now.timestamp(),
            nanos: now.timestamp_subsec_nanos() as i32,
        }
    }

    pub(crate) async fn query(
        self: &Arc<Self>,
        r: QueryWorkflowRequest,
        ctx: CallContext,
    ) -> Result<QueryWorkflowResponse> {
        let p = Partition::from_proto(
            r.task_queue
                .as_ref()
                .ok_or_else(|| Error::invalid_argument("missing task queue"))?,
            &r.namespace_id,
            TaskQueueType::Workflow as i32,
        )?;
        let execution = r
            .query_request
            .as_ref()
            .and_then(|q| q.execution.as_ref())
            .ok_or_else(|| Error::invalid_argument("missing query execution"))?;
        // The query of a session waits for its worker, if that is not gone.
        let session = r.session_directive.as_ref();
        let manager = self.load_for_task(&p, session, ctx.deadline).await?;
        let _counts = manager.report_counts();
        manager.check_counts(true)?;
        if r.forward_info.is_none() {
            manager.count_added_task();
        }
        let info = TaskInfo {
            workflow_id: execution.workflow_id.clone(),
            run_id: execution.run_id.clone(),
            version_directive: r.version_directive.clone(),
            ..Default::default()
        };
        let wait = self.queries.register(&r.namespace_id);
        let created = self.timestamp();
        loop {
            // A forwarded query waits longer than other tasks, so a version chosen from old user
            // data would hold it up. Each partition chooses again.
            manager.check_query_answerable(&info)?;
            let route = manager.route(&info, None).await?;
            let queue = manager.physical(route.queues.dispatch).await?;
            let (mut task, reply) = Task::query(wait.id(), r.clone(), created);
            manager.default_priority(&mut task);
            let dispatched = queue.dispatch_query(Arc::new(task), reply, ctx.clone());
            match dispatched.await {
                Ok(Some(response)) => return Ok(*response),
                Ok(None) => {
                    let id = wait.id();
                    let response = wait.receive(&ctx).await;
                    if ctx.error().is_some() && response.is_err() {
                        self.log_unanswered(&manager, &info, &id);
                    }
                    return response;
                }
                // The user data changed while the query waited.
                Err(error) if error == reprocess_error() => {}
                Err(error) => return Err(error),
            }
        }
    }

    /// Logs some of the queries that a worker got but did not answer in time.
    fn log_unanswered(&self, manager: &Manager, info: &TaskInfo, id: &str) {
        let namespace = manager.config.namespace();
        let task_queue = manager.partition.task_queue().name();
        let args = (namespace, task_queue, TaskQueueType::Workflow);
        let rate = keys::MATCHING_QUERY_WORKFLOW_TASK_TIMEOUT_LOG_RATE
            .get(&self.config)
            .value(args);
        if rand::random::<f64>() < rate {
            tracing::info!(
                namespace,
                task_queue,
                workflow_id = info.workflow_id,
                run_id = info.run_id,
                task_id = id,
                "Workflow Query Task timed out"
            );
        }
    }

    pub(crate) async fn query_poll(
        &self,
        task: &QueryTask,
        p: &Partition,
        ctx: &CallContext,
    ) -> Result<PollWorkflowTaskQueueResponse> {
        let req = &task.request;
        let query = req
            .query_request
            .as_ref()
            .ok_or_else(|| Error::invalid_argument("missing query"))?;
        let history = &self.services.history.0;
        let state = call(
            history::GetMutableStateRequest {
                namespace_id: req.namespace_id.clone(),
                execution: query.execution.clone(),
                ..Default::default()
            },
            ctx.deadline,
            |r| history.get_mutable_state(r),
        )
        .await?
        .into_inner();
        let sticky = state
            .sticky_task_queue
            .as_ref()
            .is_some_and(|q| q.name == p.rpc_name());
        let mut events = History::default();
        let mut next_page_token = Default::default();
        if !sticky {
            let ns = self
                .services
                .queues
                .namespaces
                .by_id(&req.namespace_id)
                .await?;
            let response = call(
                history::GetWorkflowExecutionHistoryRequest {
                    namespace_id: req.namespace_id.clone(),
                    request: Some(workflow::GetWorkflowExecutionHistoryRequest {
                        namespace: ns.name().into(),
                        execution: query.execution.clone(),
                        skip_archival: true,
                        maximum_page_size: keys::MATCHING_HISTORY_MAX_PAGE_SIZE
                            .get(&self.config)
                            .value(ns.name()) as i32,
                        ..Default::default()
                    }),
                },
                ctx.deadline,
                |r| history.get_workflow_execution_history(r),
            )
            .await?
            .into_inner();
            let page = response.response.unwrap_or_default();
            // Only the internal raw field bypasses History's search attribute processing.
            // Query polls return processed history, so Frontend won't translate it again.
            if let Some(mut raw) = response.history {
                self.services
                    .search_attributes
                    .outgoing_events(&mut raw.events, ns.name())
                    .await?;
                events = raw;
            } else {
                events = page.history.unwrap_or_default();
            }
            for blob in page.raw_history {
                events
                    .merge(&blob.data[..])
                    .map_err(|e| Error::data_loss(e.to_string()))?;
            }
            next_page_token = page.next_page_token;
        }
        let token = Token {
            namespace_id: req.namespace_id.clone(),
            task_queue: req
                .task_queue
                .as_ref()
                .map(|q| q.name.clone())
                .unwrap_or_default(),
            task_id: task.id.clone(),
        };
        Ok(PollWorkflowTaskQueueResponse {
            task_token: token.encode_to_vec().into(),
            workflow_execution: query.execution.clone(),
            query: query.query.clone(),
            workflow_type: state.workflow_type,
            previous_started_event_id: state.previous_started_event_id,
            next_event_id: state.next_event_id,
            sticky_execution_enabled: sticky,
            workflow_execution_task_queue: state.task_queue,
            branch_token: state.current_branch_token,
            attempt: 1,
            history: Some(events),
            next_page_token,
            ..Default::default()
        })
    }
}
