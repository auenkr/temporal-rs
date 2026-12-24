//! Dispatch of ordinary workflow and activity tasks on the unversioned queue.
use crate::call::CallContext;
use crate::engine::Engine;
use crate::error::{Error, Result};
use crate::lock;
use crate::matcher_data::{PollMatch, SyncMatchOutcome};
use crate::poll::{PollMetadata, StartedTask};
use crate::task::{DropReason, Task};
use std::sync::Arc;
use temporal_common::tqid::Partition;
use temporal_proto::temporal::api::workflowservice::v1 as workflow;
use temporal_proto::temporal::server::api::persistence::v1::TaskInfo;
use temporal_proto::temporal::server::api::taskqueue::v1::{LimiterHint, TaskForwardInfo};

pub enum Poll {
    Workflow(workflow::PollWorkflowTaskQueueRequest),
    Activity(workflow::PollActivityTaskQueueRequest),
}

struct Registration<'a>(&'a Engine, String);

impl Drop for Registration<'_> {
    fn drop(&mut self) {
        lock(&self.0.polls).remove(&self.1);
    }
}

impl Engine {
    pub async fn add(
        self: &Arc<Self>,
        p: Partition,
        mut info: TaskInfo,
        timeout: Option<prost_types::Duration>,
        forward: Option<TaskForwardInfo>,
        call: CallContext,
    ) -> Result<Vec<LimiterHint>> {
        let now = crate::clock::unix_nanos(self.services.queues.time.as_ref());
        let timestamp = |n: i64| prost_types::Timestamp {
            seconds: n.div_euclid(1_000_000_000),
            nanos: n.rem_euclid(1_000_000_000) as i32,
        };
        info.create_time = Some(timestamp(now));
        info.expiry_time = timeout
            .and_then(|t| std::time::Duration::try_from(t).ok())
            .filter(|t| !t.is_zero())
            .map(|t| timestamp(now.saturating_add(crate::clock::duration_nanos(t))));
        let sticky = p.sticky_name().is_some();
        if sticky
            && !self
                .partitions
                .lookup(&p)
                .is_some_and(|m| m.queue().has_poller_after(now - 10_000_000_000))
        {
            return Err(Error::sticky_worker_unavailable());
        }
        let (m, _) = self.load(&p).await?;
        m.check_config()?;
        let user_data = m.user_data.user_data()?;
        let versions = user_data
            .as_ref()
            .and_then(|d| d.data.as_ref()?.versioning_data.as_ref());
        let route = crate::partition_routing::build_id_route(
            sticky,
            info.version_directive
                .as_ref()
                .and_then(|v| v.build_id.as_ref()),
            forward.as_ref(),
            versions.unwrap_or(&Default::default()),
            &info.run_id,
        )?;
        if route.dispatch.is_versioned()
            || route.spool.as_ref().is_some_and(|q| q.is_versioned())
            || info.session_directive.is_some()
            || info.version_directive.as_ref().is_some_and(|v| {
                v.behavior != 0 || v.deployment_version.is_some() || v.deployment.is_some()
            })
        {
            return Err(Error::unimplemented("versioned and session queues"));
        }
        let (task, reply) = Task::for_sync_match(info.clone(), forward);
        let offered = m.queue().try_sync_match(Arc::new(task), reply, call).await;
        if offered.outcome != SyncMatchOutcome::Success || offered.error.is_some() {
            if route.spool.is_none() {
                return Err(offered.error.unwrap_or_else(crate::call::canceled));
            }
            m.queue().spool_task(info).await?;
        }
        Ok(offered.hints)
    }

    pub(crate) async fn poll(
        self: &Arc<Self>,
        p: Partition,
        meta: PollMetadata,
        poll: Poll,
        call: CallContext,
    ) -> Result<Option<StartedTask>> {
        if meta.session_options.is_some()
            || meta
                .worker_version_capabilities
                .as_ref()
                .is_some_and(|c| c.use_versioning)
            || temporal_worker_versioning::capabilities::deployment_version(
                meta.deployment_options.as_ref(),
            )
            .is_some()
        {
            return Err(Error::unimplemented("versioned and session polls"));
        }
        let start = crate::clock::unix_nanos(self.services.queues.time.as_ref());
        let _registration = if !meta.forwarded_from.is_empty() || meta.poller_id.is_empty() {
            None
        } else {
            let mut polls = lock(&self.polls);
            if polls.contains_key(&meta.poller_id) {
                return Err(Error::invalid_argument("duplicate poller ID"));
            }
            polls.insert(meta.poller_id.clone(), call.canceled.clone());
            Some(Registration(self, meta.poller_id.clone()))
        };
        let (m, _) = self.load(&p).await?;
        m.check_config()?;
        let q = m.queue();
        let meta = Arc::new(meta);
        if meta.forwarded_from.is_empty() {
            q.update_poller(&meta.identity, meta.clone());
        }
        loop {
            let mut matched = match q.poll(meta.clone(), call.clone()).await? {
                None => return Ok(None),
                Some(PollMatch::Started(response)) => return Ok(Some(response)),
                Some(PollMatch::Task(matched)) => matched,
            };
            let task = matched.task().clone();
            let refs = if let Some(tx) = matched.tx() {
                if let Err(e) = tx.reserve(call.deadline).await {
                    matched.finish(Err(e.clone()));
                    return Err(e);
                }
                tx.limiter_refs()
            } else {
                vec![]
            };
            let history = &self.services.history;
            let result = match &poll {
                Poll::Workflow(request) => history
                    .start_workflow(&task, request.clone(), refs, call.deadline)
                    .await
                    .map(|mut r| {
                        r.backlog_count_hint = q.backlog_count_hint();
                        StartedTask::Workflow(Box::new(r))
                    }),
                Poll::Activity(request) => history
                    .record_activity_task_started(&task, request.clone(), refs, call.deadline)
                    .await
                    .and_then(|started| {
                        let data = task
                            .event_data()
                            .ok_or_else(|| Error::internal("missing activity event"))?;
                        crate::client::activity::poll_response(data, started, None)
                            .map(|r| StartedTask::Activity(Box::new(r)))
                    }),
            };
            let mut response = match result {
                Ok(r) => r,
                Err(e)
                    if matches!(e.code(), tonic::Code::NotFound | tonic::Code::AlreadyExists) =>
                {
                    matched.discard(DropReason::NotFound);
                    continue;
                }
                Err(e) => {
                    matched.finish(Err(e.clone()));
                    return Err(e);
                }
            };
            if let Some(tx) = matched.tx()
                && let Err(e) = tx.commit(call.deadline).await
            {
                matched.discard(DropReason::FlowControlCommitFailed);
                return Err(e);
            }
            matched.finish(Ok(()));
            let decision = q.poller_scaling_decision(start, task.as_ref().into()).await;
            match &mut response {
                StartedTask::Workflow(r) => r.poller_scaling_decision = decision,
                StartedTask::Activity(r) => r.poller_scaling_decision = decision,
                StartedTask::Nexus(_) => unreachable!(),
            }
            return Ok(Some(response));
        }
    }
}
