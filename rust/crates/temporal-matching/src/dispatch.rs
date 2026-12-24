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
use tokio::time::Instant;

/// How much of the interval of a poll is random.
const JITTER_RATIO: f64 = 1.0 / 6.0;
/// Below that, intervals are not random.
const MIN_INTERVAL: std::time::Duration = std::time::Duration::from_secs(10);
/// What a poll leaves of the time of its request.
const RETURN_BUDGET: std::time::Duration = std::time::Duration::from_secs(1);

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
        m.check_config()?;
        let q = m.physical(m.poll_version(&meta).await?).await?;
        let meta = Arc::new(meta);
        if meta.forwarded_from.is_empty() {
            q.update_poller(&meta.identity, meta.clone());
        }
        loop {
            let wait = CallContext {
                deadline: Some(poll_deadline(
                    m.config.long_poll_expiration_interval().to_std(),
                    !meta.forwarded_from.is_empty(),
                    call.deadline,
                    Instant::now(),
                    rand::random(),
                )),
                ..call.clone()
            };
            let mut matched = match q.poll(meta.clone(), wait).await? {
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

/// When a poll gives up. It ends before the request does, so that the worker gets an empty answer and
/// no error. `random` is at least 0 and less than 1; it keeps the workers that came at the same time
/// from coming back at the same time. Forwarded polls end with the original ones.
fn poll_deadline(
    mut interval: std::time::Duration,
    is_forwarded: bool,
    request_deadline: Option<Instant>,
    now: Instant,
    random: f64,
) -> Instant {
    if !is_forwarded {
        let jitter = interval.mul_f64(JITTER_RATIO);
        let jitter = jitter.min(interval.saturating_sub(MIN_INTERVAL));
        interval = interval.saturating_sub(jitter.mul_f64(random));
    }
    let end = now + interval;
    request_deadline.map_or(end, |deadline| {
        let latest = deadline.checked_sub(RETURN_BUDGET).unwrap_or(now);
        latest.clamp(now, end)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration as StdDuration;

    #[test]
    fn polls_end_before_the_request_and_spread() {
        let now = Instant::now();
        let secs = StdDuration::from_secs;
        let wait = |interval, is_forwarded, request: Option<u64>, random| {
            let request = request.map(|s| now + secs(s));
            poll_deadline(secs(interval), is_forwarded, request, now, random) - now
        };
        assert_eq!(wait(60, true, None, 0.5), secs(60));
        assert_eq!(wait(60, false, None, 0.0), secs(60));
        let half = wait(60, false, None, 0.5);
        assert!(half > StdDuration::from_millis(54_990) && half < StdDuration::from_millis(55_010));
        // Not below ten seconds because of the jitter.
        assert!(wait(11, false, None, 0.999) >= secs(10));
        assert_eq!(wait(9, false, None, 0.999), secs(9));
        // A second is left for the answer.
        assert_eq!(wait(60, true, Some(30), 0.0), secs(29));
        assert_eq!(wait(60, true, Some(1), 0.0), secs(0));
    }
}
