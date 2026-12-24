//! Dispatch of ordinary workflow and activity tasks on the unversioned queue.
use crate::call::CallContext;
use crate::engine::{Engine, Manager, partition_tags};
use crate::error::{Error, ErrorKind, Result};
use crate::fc_manager::send_hints;
use crate::lock;
use crate::matcher_data::{PollMatch, SyncMatchOutcome};
use crate::poll::{PollMetadata, StartedTask};
use crate::task::{DropReason, Payload, Task};
use std::sync::Arc;
use temporal_common::go::Duration;
use temporal_common::metrics::{defs, tags};
use temporal_common::tqid::Partition;
use temporal_proto::temporal::api::common::v1::WorkerVersionCapabilities;
use temporal_proto::temporal::api::enums::v1::{ResourceExhaustedCause, TaskQueueType};
use temporal_proto::temporal::api::workflowservice::v1 as workflow;
use temporal_proto::temporal::server::api::persistence::v1::TaskInfo;
use temporal_proto::temporal::server::api::taskqueue::v1::{LimiterRef, TaskForwardInfo};
use temporal_worker_versioning::capabilities;
use temporal_worker_versioning::version::to_string_v32;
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
    ) -> Result<String> {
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
        let _counts = m.report_counts();
        m.check_counts(true)?;
        if forward.is_none() {
            m.count_added_task();
        }
        m.refresh_config()?;
        if info.session_directive.is_some() {
            return Err(Error::unimplemented("session queues"));
        }
        let route = m.route(&info, forward.as_ref())?;
        let dispatch = m.physical(route.queues.dispatch.clone()).await?;
        let (mut task, reply) = Task::for_sync_match(info.clone(), forward);
        route.apply(&mut task, None);
        m.default_priority(&mut task);
        let offered = dispatch.try_sync_match(Arc::new(task), reply, call).await;
        send_hints(offered.hints);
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
        Ok(assigned)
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
        let worker = &meta.worker_instance_key.clone();
        let _worker_poll = if worker.is_empty() {
            None
        } else {
            let Some(poll) = self.worker_polls.register(worker, &call.canceled) else {
                return Ok(None);
            };
            Some(poll)
        };
        let meta = Arc::new(meta);
        loop {
            if call.canceled.is_cancelled() {
                // The worker does not want the poll any more.
                return Ok(None);
            }
            if let Some(error) = call.error() {
                return Err(error);
            }
            let (m, _) = self.load(&p).await?;
            let _counts = m.report_counts();
            m.check_counts(false)?;
            let start = crate::clock::unix_nanos(self.services.queues.time.as_ref());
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
            m.refresh_config()?;
            let (version, hides_build_id) = m.poll_version(&meta).await?;
            let q = m.physical(version).await?;
            let update_poller = || {
                if !meta.identity.is_empty() {
                    q.update_poller(&meta.identity, meta.clone());
                }
            };
            update_poller();
            m.rates.set_worker_rps(
                meta.task_queue_metadata
                    .as_ref()
                    .and_then(|v| v.max_tasks_per_second),
            );
            let polled = q.poll(meta.clone(), wait).await;
            // A poller that was removed on shutdown must not come back.
            if !call.canceled.is_cancelled() {
                update_poller();
            }
            let mut matched = match polled? {
                None => return Ok(None),
                Some(PollMatch::Started(mut response)) => {
                    // Workers compare the hints of their sticky and normal queue, so it has to be
                    // that of the queue they polled.
                    if let StartedTask::Workflow(response) = &mut response {
                        response.backlog_count_hint = q.backlog_count_hint();
                    }
                    return Ok(Some(response));
                }
                Some(PollMatch::Task(matched)) => matched,
            };
            let task = matched.task().clone();
            let decision = q.poller_scaling_decision(start, task.as_ref().into()).await;
            if let Payload::Nexus(nexus) = &task.payload {
                matched.finish(Ok(()));
                let mut response = crate::nexus::poll_response(nexus, &p);
                if let Some(r) = response.response.as_mut() {
                    r.poller_scaling_decision = decision;
                }
                self.emit_dispatch_latency(&m, &task, &meta);
                return Ok(Some(StartedTask::Nexus(Box::new(response))));
            }
            if let Payload::Query(query) = &task.payload {
                matched.finish(Ok(()));
                match self.query_poll(query, &p, &call).await {
                    Ok(mut response) => {
                        response.backlog_count_hint = q.backlog_count_hint();
                        response.poller_scaling_decision = decision;
                        self.emit_dispatch_latency(&m, &task, &meta);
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
                if let Err(error) = tx.reserve(call.deadline).await {
                    matched.finish(Err(error));
                    continue;
                }
                tx.limiter_refs()
            } else {
                vec![]
            };
            let result = self
                .start_task(&task, &poll, hides_build_id, refs, call.deadline)
                .await;
            let mut response = match result {
                Ok(response) => response,
                Err(error) => {
                    match AfterFailure::of(&error) {
                        AfterFailure::Drop(reason) => {
                            self.log_dropped(&task, &p, reason, &error);
                            matched.discard(reason);
                        }
                        AfterFailure::KeepPolling => matched.finish(Err(error)),
                        AfterFailure::Return => {
                            matched.finish(Err(error.clone()));
                            return Err(error);
                        }
                    }
                    continue;
                }
            };
            if let Some(tx) = matched.tx()
                && let Err(error) = tx.commit(call.deadline).await
            {
                // History has started the task, but it may run without a slot. It times out.
                self.log_commit_failed(&task, &m, &error);
                matched.discard(DropReason::FlowControlCommitFailed);
                continue;
            }
            matched.finish(Ok(()));
            match &mut response {
                StartedTask::Workflow(r) => {
                    r.backlog_count_hint = q.backlog_count_hint();
                    r.poller_scaling_decision = decision;
                }
                StartedTask::Activity(r) => r.poller_scaling_decision = decision,
                StartedTask::Nexus(_) => {}
            }
            self.emit_dispatch_latency(&m, &task, &meta);
            return Ok(Some(response));
        }
    }

    /// Records in history that a worker got the task.
    #[allow(deprecated)]
    async fn start_task(
        &self,
        task: &Task,
        poll: &Poll,
        hides_build_id: bool,
        limiters: Vec<LimiterRef>,
        deadline: Option<Instant>,
    ) -> Result<StartedTask> {
        let history = &self.services.history;
        let hide = |capabilities: &mut Option<WorkerVersionCapabilities>| {
            if hides_build_id && let Some(capabilities) = capabilities {
                capabilities.build_id.clear();
            }
        };
        match poll {
            Poll::Nexus => Err(Error::internal("unexpected event on Nexus queue")),
            Poll::Workflow(request) => {
                let mut request = request.clone();
                hide(&mut request.worker_version_capabilities);
                let started = history.start_workflow(task, request, limiters, deadline);
                Ok(StartedTask::Workflow(Box::new(started.await?)))
            }
            Poll::Activity(request) => {
                let data = task
                    .event_data()
                    .ok_or_else(|| Error::internal("missing activity event"))?;
                let mut request = request.clone();
                hide(&mut request.worker_version_capabilities);
                let started =
                    history.record_activity_task_started(task, request, limiters, deadline);
                let response =
                    crate::client::activity::poll_response(data, started.await?, None)?;
                Ok(StartedTask::Activity(Box::new(response)))
            }
        }
    }

    fn log_dropped(&self, task: &Task, p: &Partition, reason: DropReason, error: &Error) {
        let data = task.event_data();
        let workflow_id = data.map_or("", |d| &d.workflow_id);
        let run_id = data.map_or("", |d| &d.run_id);
        let task_queue = p.task_queue().name();
        if !matches!(reason, DropReason::InternalError | DropReason::DataLoss) {
            tracing::info!(
                task_queue,
                workflow_id,
                run_id,
                reason = reason.as_str(),
                %error,
                "dropping task that history does not need"
            );
            return;
        }
        // The task would be tried forever otherwise.
        tracing::error!(
            task_queue,
            workflow_id,
            run_id,
            %error,
            "dropping task due to non-nonretryable errors"
        );
        defs::NON_RETRYABLE_TASKS
            .with(&self.services.queues.metrics)
            .record_with(1, &[tags::service_error_type(&error.type_name())]);
    }

    fn log_commit_failed(&self, task: &Task, m: &Manager, error: &Error) {
        let data = task.event_data();
        tracing::error!(
            task_queue = m.partition.task_queue().name(),
            workflow_id = data.map_or("", |d| &d.workflow_id),
            run_id = data.map_or("", |d| &d.run_id),
            %error,
            "flow control commit failed"
        );
        defs::FLOW_CONTROL_COMMIT_FAILED
            .with(&self.services.queues.metrics)
            .record_with(
                1,
                &[
                    tags::namespace(m.config.namespace()),
                    tags::service_error_type(&error.type_name()),
                ],
            );
    }

    /// Unlike the metric of the matcher, this one includes the time to start the task, and tells the
    /// version of the worker. It replaces the other one if it is turned on.
    fn emit_dispatch_latency(&self, m: &Manager, task: &Task, meta: &PollMetadata) {
        let config = &m.config;
        if !config.emit_dispatch_latency_at_poll() {
            return;
        }
        let created = match task.event_data() {
            Some(data) => data.create_time,
            None => task.create_time(),
        };
        let Some(created) = created else { return };
        // Where the task came from, if another partition forwarded it.
        let origin = task
            .forward_info()
            .filter(|info| !info.origin_partition.is_empty())
            .and_then(|info| {
                let kind = TaskQueueType::try_from(m.partition.task_type()).ok()?;
                let namespace_id = m.partition.namespace_id();
                Partition::from_rpc_name(&info.origin_partition, namespace_id, kind).ok()
            });
        let queues = &self.services.queues;
        let mut scope = vec![tags::operation(defs::names::MATCHING_ENGINE_SCOPE)];
        scope.extend(partition_tags(
            origin.as_ref().unwrap_or(&m.partition),
            config,
        ));
        let now = crate::clock::unix_nanos(queues.time.as_ref());
        let latency = Duration(now.saturating_sub(crate::clock::proto_nanos(&created)));
        let version = capabilities::deployment_version(meta.deployment_options.as_ref());
        let breakdown = config.breakdown_metrics_by_build_id();
        let (name, build_id) = version.as_ref().map_or(("", ""), |version| {
            (version.deployment_name.as_str(), version.build_id.as_str())
        });
        defs::TASK_DISPATCH_LATENCY_PER_TASK_QUEUE
            .with(&queues.metrics.with_tags(&scope))
            .record_with(
                latency,
                &[
                    tags::task_source(task.source),
                    tags::forwarded(task.is_forwarded()),
                    tags::matching_task_priority(task.priority().map_or(0, |p| p.priority_key)),
                    tags::worker_version(&to_string_v32(version.as_ref()), breakdown),
                    tags::worker_deployment_name(name, breakdown),
                    tags::worker_deployment_build_id(build_id, breakdown),
                ],
            );
    }
}

/// What to do with a task that history did not start, and with the poll that got it.
#[derive(Debug, Clone, Copy, PartialEq)]
enum AfterFailure {
    /// The task is not needed, or would fail again and again. The poll gets another one.
    Drop(DropReason),
    /// The task goes back, and the poll goes on.
    KeepPolling,
    /// The task goes back. Other tasks would fail too, so the worker gets the error and waits.
    Return,
}

impl AfterFailure {
    fn of(error: &Error) -> Self {
        match error.kind() {
            ErrorKind::Internal => Self::Drop(DropReason::InternalError),
            ErrorKind::DataLoss => Self::Drop(DropReason::DataLoss),
            ErrorKind::NotFound(_) => Self::Drop(DropReason::NotFound),
            // In the last three cases history has scheduled another task.
            ErrorKind::TaskAlreadyStarted
            | ErrorKind::ObsoleteDispatchBuildId
            | ErrorKind::ObsoleteMatchingTask
            | ErrorKind::ActivityStartDuringTransition => Self::Drop(DropReason::Invalid),
            // Only one workflow is busy.
            ErrorKind::ResourceExhausted(detail)
                if detail.cause() == ResourceExhaustedCause::BusyWorkflow =>
            {
                Self::KeepPolling
            }
            ErrorKind::ResourceExhausted(_) => Self::Return,
            _ if error.is_namespace_handover() => Self::Return,
            _ => Self::KeepPolling,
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
    use temporal_proto::temporal::api::enums::v1::ResourceExhaustedScope;

    #[test]
    fn failed_tasks_are_dropped_only_if_trying_again_does_not_help() {
        use AfterFailure::*;
        let exhausted =
            |cause| Error::resource_exhausted(cause, ResourceExhaustedScope::Namespace, "busy");
        let empty = |kind| Error::new(kind, "message");
        for (error, expected) in [
            (Error::internal("bug"), Drop(DropReason::InternalError)),
            (Error::data_loss("lost"), Drop(DropReason::DataLoss)),
            (Error::not_found("gone"), Drop(DropReason::NotFound)),
            (
                empty(ErrorKind::TaskAlreadyStarted),
                Drop(DropReason::Invalid),
            ),
            (
                empty(ErrorKind::ObsoleteDispatchBuildId),
                Drop(DropReason::Invalid),
            ),
            (
                empty(ErrorKind::ObsoleteMatchingTask),
                Drop(DropReason::Invalid),
            ),
            (
                empty(ErrorKind::ActivityStartDuringTransition),
                Drop(DropReason::Invalid),
            ),
            (
                exhausted(ResourceExhaustedCause::BusyWorkflow),
                KeepPolling,
            ),
            (exhausted(ResourceExhaustedCause::RpsLimit), Return),
            (
                Error::unavailable("Namespace replication in Handover state."),
                Return,
            ),
            (Error::unavailable("starting"), KeepPolling),
            (Error::deadline_exceeded("slow"), KeepPolling),
            // Types of their own in Go, not the general ones with the same code.
            (Error::namespace_not_found("ns"), KeepPolling),
            (Error::already_exists("other"), KeepPolling),
        ] {
            assert_eq!(AfterFailure::of(&error), expected, "{error}");
        }
    }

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
