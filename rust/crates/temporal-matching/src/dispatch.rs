//! Dispatch of workflow and activity tasks.
use crate::call::CallContext;
use crate::engine::{Engine, Manager, partition_tags};
use crate::error::{Error, ErrorKind, Result};
use crate::fc_manager::send_hints;
use crate::matcher_data::{PollMatch, SyncMatchOutcome};
use crate::poll::{PollMetadata, StartedTask};
use crate::task::{DropReason, Payload, Task, reprocess_error};
use std::sync::Arc;
use temporal_common::go::Duration;
use temporal_common::metrics::{defs, tags};
use temporal_common::tqid::Partition;
use temporal_proto::temporal::api::common::v1::WorkerVersionCapabilities;
use temporal_proto::temporal::api::enums::v1::{
    ResourceExhaustedCause, TaskQueueKind, TaskQueueType,
};
use temporal_proto::temporal::api::workflowservice::v1 as workflow;
use temporal_proto::temporal::server::api::persistence::v1::TaskInfo;
use temporal_proto::temporal::server::api::taskqueue::v1::task_version_directive::BuildId;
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

/// Whether a matched task that was not started should wait in the backlog. After other errors history
/// adds the task again.
fn goes_to_backlog(error: &Error) -> bool {
    match error.kind() {
        ErrorKind::ResourceExhausted(detail) => {
            detail.cause() == ResourceExhaustedCause::BusyWorkflow
        }
        ErrorKind::FlowControlBlocked => true,
        _ => false,
    }
}

// Both Matching add RPCs use durationpb.AsDuration in Go. Only zero means
// no expiry. An already elapsed timeout must stay expired when spooled.
fn task_expiry(now: i64, timeout: Option<prost_types::Duration>) -> Option<prost_types::Timestamp> {
    let timeout = timeout?;
    let second = i128::from(crate::clock::NANOS_PER_SECOND);
    let delta = (i128::from(timeout.seconds) * second + i128::from(timeout.nanos))
        .clamp(i128::from(i64::MIN), i128::from(i64::MAX));
    let expiry = i128::from(now) + delta;
    (delta != 0).then(|| prost_types::Timestamp {
        seconds: expiry.div_euclid(second) as i64,
        nanos: expiry.rem_euclid(second) as i32,
    })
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
        let started = Instant::now();
        let now = crate::clock::unix_nanos(self.services.queues.time.as_ref());
        let timestamp = |n: i64| prost_types::Timestamp {
            seconds: n.div_euclid(1_000_000_000),
            nanos: n.rem_euclid(1_000_000_000) as i32,
        };
        info.create_time = Some(timestamp(now));
        info.expiry_time = task_expiry(now, timeout);
        let session = info.session_directive.as_ref();
        let m = self.load_for_task(&p, session, call.deadline).await?;
        if session.is_some_and(|session| session.is_exclusive_worker_assigned)
            && p.sticky_name().is_some()
            && p.task_type() == TaskQueueType::Workflow as i32
        {
            m.ensure_exclusive_worker(&info.workflow_id).await?;
        }
        let _counts = m.report_counts();
        m.check_counts(true)?;
        if m.is_session_draining() {
            return Err(Error::sticky_worker_unavailable());
        }
        if forward.is_none() {
            m.count_added_task();
        }
        m.refresh_config()?;
        let directive = info.version_directive.as_ref();
        let behavior = directive.map_or_else(Default::default, |d| d.behavior());
        let assigns_build_id =
            directive.is_some_and(|d| matches!(d.build_id, Some(BuildId::UseAssignmentRules(_))));
        let queues = &self.services.queues;
        let namespace = queues.namespaces.by_id(p.namespace_id()).await?;
        let mut was_forwarded = false;
        let version = loop {
            let route = m.route(&info, forward.as_ref()).await?;
            let dispatch = m.physical(route.queues.dispatch.clone()).await?;
            m.count_without_poller(crate::clock::unix_nanos(queues.time.as_ref()));
            if !namespace.is_active_in(&queues.current_cluster) {
                break route.queues.spool;
            }
            let (mut task, reply) = Task::for_sync_match(info.clone(), forward.clone());
            route.apply(&mut task, None);
            m.default_priority(&mut task);
            let offered = dispatch
                .try_sync_match(Arc::new(task), reply, call.clone())
                .await;
            was_forwarded = offered.forwarded;
            if forward.is_some() {
                send_hints(offered.hints);
            }
            if offered.outcome == SyncMatchOutcome::Success
                && !offered.error.as_ref().is_some_and(goes_to_backlog)
            {
                // Go reports latency on each successful sync-match hop,
                // including a claimed task dropped before History starts it.
                let operation = if p.task_type() == TaskQueueType::Activity as i32 {
                    defs::names::MATCHING_ADD_ACTIVITY_TASK_SCOPE
                } else {
                    defs::names::MATCHING_ADD_WORKFLOW_TASK_SCOPE
                };
                let mut scope = partition_tags(&p, &m.config);
                scope.push(tags::operation(operation));
                defs::SYNC_MATCH_LATENCY_PER_TASK_QUEUE
                    .with(&queues.metrics.with_tags(&scope))
                    .record(started.elapsed().into());
                // The partition that got the task from history counts it.
                if forward.is_none() {
                    let result = defs::names::TASK_ADD_RESULT_SYNC_MATCH;
                    dispatch.record_task_add(result, was_forwarded, behavior);
                }
                // History tries again after an error.
                return offered.error.map_or(Ok(String::new()), Err);
            }
            if offered.error != Some(reprocess_error()) {
                break route.queues.spool;
            }
            // The user data changed while the task waited.
        };
        let Some(version) = version else {
            // The partition that forwarded the task stores it.
            return Err(Error::cancelled("remote sync match failed"));
        };
        let assigned = if assigns_build_id {
            version.v2_build_id().to_owned()
        } else {
            String::new()
        };
        let spool = m.physical(version).await?;
        spool.spool_task(info).await?;
        let result = defs::names::TASK_ADD_RESULT_BACKLOG;
        spool.record_task_add(result, was_forwarded, behavior);
        Ok(assigned)
    }

    pub(crate) async fn poll(
        self: &Arc<Self>,
        p: Partition,
        mut meta: PollMetadata,
        mut poll: Poll,
        call: CallContext,
    ) -> Result<Option<StartedTask>> {
        let single_session = meta.is_single_session();
        meta.single_session_acquisition = single_session
            && p.kind() == TaskQueueKind::Normal
            && matches!(poll, Poll::Workflow(_));
        let exclusive_worker = single_session && p.sticky_name().is_some();
        let meta = Arc::new(meta);
        let worker = &meta.worker_instance_key;
        loop {
            let worker_poll = if worker.is_empty() {
                None
            } else {
                let Some(poll) = self.worker_polls.register(worker, &call.canceled) else {
                    return Ok(None);
                };
                Some(poll)
            };
            let poll_id = (!meta.poller_id.is_empty())
                .then(|| self.polls.register_latest(&meta.poller_id, &call.canceled));
            if call.canceled.is_cancelled() {
                // The worker does not want the poll any more.
                return Ok(None);
            }
            if let Some(error) = call.error() {
                return Err(error);
            }
            let (m, _) = match self.load_for(&p, exclusive_worker).await {
                Ok(loaded) => loaded,
                Err(error) if self.partitions.poll_ended_by_shutdown(&error) => {
                    // Leave the same reply budget as a loaded poll. Otherwise a short
                    // caller deadline can win the race with the empty shutdown reply.
                    let mut wait = call;
                    if let Some(deadline) = wait.deadline {
                        let now = Instant::now();
                        let latest = deadline.checked_sub(RETURN_BUDGET).unwrap_or(now);
                        if latest <= now {
                            return Ok(None);
                        }
                        wait.deadline = Some(latest);
                    }
                    tokio::select! {
                        () = self.stopping.wait() => {},
                        _ = wait.ended() => {},
                    }
                    return Ok(None);
                }
                Err(error) => return Err(error),
            };
            // Forwarded polls omit the namespace name.
            if let Poll::Workflow(request) = &mut poll
                && request.namespace.is_empty()
            {
                request.namespace = m.config.namespace().to_owned();
            }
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
            // Go's pollTask unregisters when the partition returns. A matched
            // task waiting on History is no longer an outstanding worker poll.
            drop((poll_id, worker_poll));
            let mut matched = match polled? {
                None => return Ok(None),
                Some(PollMatch::Started(mut response)) => {
                    // Workers compare the hints of their sticky and normal queue, so it has to be
                    // that of the queue they polled.
                    if let StartedTask::Workflow(response) = &mut response {
                        response.backlog_count_hint = q.backlog_count_hint();
                        // The forwarding hop has already decoded the wire batches.
                        // Prefer processed history if the peer supplied both fields.
                        if let Some(mut raw) = response.raw_history.take()
                            && response.history.is_none()
                        {
                            self.services
                                .search_attributes
                                .outgoing_events(&mut raw.events, m.config.namespace())
                                .await?;
                            response.history = Some(raw);
                        }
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
                let started = history.start_workflow(
                    task,
                    request,
                    limiters,
                    deadline,
                    &self.services.search_attributes,
                );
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
                let response = crate::client::activity::poll_response(data, started.await?, None)?;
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
    fn signed_task_expiry() {
        let now = 1_700_000_000_000_000_005;
        assert_eq!(task_expiry(now, None), None);
        for (seconds, nanos) in [
            (0, 0),
            (0, -6),
            (-1, -1),
            (1, 999_999_999),
            (-315_576_000_000, 0),
            (315_576_000_000, 0),
        ] {
            let timeout = prost_types::Duration { seconds, nanos };
            match task_expiry(now, Some(timeout)) {
                None => {
                    assert_eq!((seconds, nanos), (0, 0));
                    println!("expiry none");
                }
                Some(t) => {
                    assert!((0..1_000_000_000).contains(&t.nanos));
                    assert_eq!(
                        crate::clock::proto_nanos(&t) < now,
                        seconds < 0 || nanos < 0
                    );
                    println!("expiry {} {}", t.seconds, t.nanos);
                }
            }
        }
    }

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
            (exhausted(ResourceExhaustedCause::BusyWorkflow), KeepPolling),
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
    fn matched_tasks_go_to_the_backlog_only_if_blocked() {
        let exhausted =
            |cause| Error::resource_exhausted(cause, ResourceExhaustedScope::Namespace, "busy");
        assert!(goes_to_backlog(&Error::flow_control_blocked()));
        assert!(goes_to_backlog(&exhausted(
            ResourceExhaustedCause::BusyWorkflow
        )));
        assert!(!goes_to_backlog(&exhausted(
            ResourceExhaustedCause::RpsLimit
        )));
        assert!(!goes_to_backlog(&Error::unavailable("starting")));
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
