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
    Nexus,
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
    ) -> Result<(Vec<LimiterHint>, String)> {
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
        if info.session_directive.is_some() {
            return Err(Error::unimplemented("session queues"));
        }
        let route = m.route(&info, forward.as_ref())?;
        let dispatch = m.physical(route.queues.dispatch.clone()).await?;
        let (mut task, reply) = Task::for_sync_match(info.clone(), forward);
        route.apply(&mut task, None);
        m.default_priority(&mut task);
        let offered = dispatch.try_sync_match(Arc::new(task), reply, call).await;
        let mut assigned = String::new();
        if offered.outcome != SyncMatchOutcome::Success || offered.error.is_some() {
            let Some(version) = route.queues.spool else {
                return Err(offered.error.unwrap_or_else(crate::call::canceled));
            };
            if matches!(info.version_directive.as_ref().and_then(|d|d.build_id.as_ref()),Some(temporal_proto::temporal::server::api::taskqueue::v1::task_version_directive::BuildId::UseAssignmentRules(_))) {
                assigned=version.v2_build_id().into();
            }
            m.physical(version).await?.spool_task(info).await?;
        }
        Ok((offered.hints, assigned))
    }

    pub(crate) async fn poll(
        self: &Arc<Self>,
        p: Partition,
        meta: PollMetadata,
        poll: Poll,
        call: CallContext,
    ) -> Result<Option<StartedTask>> {
        if meta.session_options.is_some() {
            return Err(Error::unimplemented("session polls"));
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
        let worker = &meta.worker_instance_key.clone();
        let _worker_poll = if worker.is_empty() {
            None
        } else {
            let Some(poll) = self.worker_polls.register(worker, &call.canceled) else {
                return Ok(None);
            };
            Some(poll)
        };
        m.check_config()?;
        let q = m.physical(m.poll_version(&meta).await?).await?;
        m.rates.set_worker_rps(
            meta.task_queue_metadata
                .as_ref()
                .and_then(|v| v.max_tasks_per_second),
        );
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
            if let crate::task::Payload::Nexus(nexus) = &task.payload {
                matched.finish(Ok(()));
                let mut response = crate::nexus::poll_response(nexus, &p);
                if let Some(r) = response.response.as_mut() {
                    r.poller_scaling_decision =
                        q.poller_scaling_decision(start, task.as_ref().into()).await;
                }
                return Ok(Some(StartedTask::Nexus(Box::new(response))));
            }
            if let crate::task::Payload::Query(query) = &task.payload {
                matched.finish(Ok(()));
                match self.query_poll(query, &p, &call).await {
                    Ok(mut response) => {
                        response.backlog_count_hint = q.backlog_count_hint();
                        response.poller_scaling_decision =
                            q.poller_scaling_decision(start, task.as_ref().into()).await;
                        return Ok(Some(StartedTask::Workflow(Box::new(response))));
                    }
                    Err(error) => {
                        let _ = self.queries.deliver(
                            &query.request.namespace_id,
                            &query.id,
                            Err(error),
                        );
                        return Ok(None);
                    }
                }
            }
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
                Poll::Nexus => Err(Error::internal("unexpected event on Nexus queue")),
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
