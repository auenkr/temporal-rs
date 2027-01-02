//! CHASM nodes for standalone activities.
mod dispatch;
mod retry;
mod validity;
mod visibility;
use super::*;
use a::ActivityExecutionStatus as Phase;
use prost::Message;
use temporal_common::enums::GoEnum;
use temporal_common::payload;
use temporal_proto::temporal::api::{
    activity::v1::{ActivityExecutionOutcome, activity_execution_outcome::Value},
    enums::v1::{RetryState, TimeoutType},
    failure::v1::{CanceledFailureInfo, Failure, TimeoutFailureInfo, failure::FailureInfo},
};

pub(crate) enum Import {
    Create,
    Replace,
    DescendantSnapshot,
    Mutation,
}

pub(crate) enum Update {
    Heartbeat(Option<Payloads>),
    RequestCancel(wf::RequestCancelActivityExecutionRequest),
    Pause(wf::PauseActivityExecutionRequest),
    Unpause(wf::UnpauseActivityExecutionRequest),
    Reset(wf::ResetActivityExecutionRequest),
    Terminate(wf::TerminateActivityExecutionRequest),
    Complete(Option<Payloads>, String),
    Fail(Option<Box<Failure>>, String),
    Cancel(Option<Payloads>, String),
    Timeout(TimeoutType),
}
pub(crate) enum WriteResult {
    Applied,
    CancelRequested,
    ResetRequested,
    Duplicate,
}
use temporal_chasm::component_ref::{ComponentRef, ExecutionKey};
use temporal_persistence::{blob::DataBlob, manager::execution::ChasmNode};
use temporal_proto::temporal::api::{
    activity::v1::{ActivityExecutionInfo, ActivityOptions},
    common::v1::Payloads,
    enums::v1::{ActivityExecutionStatus, PendingActivityState},
    workflowservice::v1 as wf,
};
use temporal_proto::temporal::server::{
    api::{
        persistence::v1::{
            ChasmComponentAttributes, ChasmNodeMetadata, ChasmVisibilityData,
            chasm_component_attributes::Task as PureTask, chasm_node_metadata::Attributes,
        },
        token::v1::Task as Token,
    },
    chasm::lib::activity::proto::v1 as a,
};

pub(crate) fn archetype() -> u32 {
    temporal_chasm::type_id::generate_type_id("activity.activity")
}

fn start_timer() -> u32 {
    temporal_chasm::type_id::generate_type_id("activity.startToCloseTimer")
}

fn pickup_timer() -> u32 {
    temporal_chasm::type_id::generate_type_id("activity.scheduleToStartTimer")
}

fn heartbeat_timer() -> u32 {
    temporal_chasm::type_id::generate_type_id("activity.heartbeatTimer")
}

// Match CHASM validateAndNormalizeTimeouts after merging an operator mask.
// Standalone activities have no enclosing workflow run deadline.
fn normalize_standalone_timeouts(
    options: &mut ActivityOptions,
    id: &str,
    activity_type: &str,
) -> Result<()> {
    use crate::time::from_proto_duration;
    for (name, timeout) in [
        (
            "ScheduleToCloseTimeout",
            &mut options.schedule_to_close_timeout,
        ),
        (
            "ScheduleToStartTimeout",
            &mut options.schedule_to_start_timeout,
        ),
        ("StartToCloseTimeout", &mut options.start_to_close_timeout),
        ("HeartbeatTimeout", &mut options.heartbeat_timeout),
    ] {
        temporal_common::timestamp::validate_and_cap(timeout.as_mut())
            .map_err(|err| Error::invalid_argument(format!("invalid {name}: {err}")))?;
    }
    let total = from_proto_duration(options.schedule_to_close_timeout.as_ref());
    let mut start = from_proto_duration(options.start_to_close_timeout.as_ref());
    let mut pickup = from_proto_duration(options.schedule_to_start_timeout.as_ref());
    if !total.is_zero() {
        let limit = |value: Duration| {
            if value.is_zero() {
                total
            } else {
                value.min(total)
            }
        };
        start = limit(start);
        pickup = limit(pickup);
    } else if start.is_zero() {
        return Err(Error::invalid_argument(format!(
            "a valid StartToCloseTimeout or ScheduleToCloseTimeout must be set on the activity. ActivityId={id} ActivityType={activity_type}"
        )));
    }
    let heartbeat = from_proto_duration(options.heartbeat_timeout.as_ref());
    options.schedule_to_close_timeout = Some(to_proto_duration(total));
    options.schedule_to_start_timeout = Some(to_proto_duration(pickup));
    options.start_to_close_timeout = Some(to_proto_duration(start));
    options.heartbeat_timeout = Some(to_proto_duration(heartbeat.min(start)));
    Ok(())
}

impl MutableState {
    pub(crate) fn import_standalone(
        &mut self,
        snapshot: temporal_proto::temporal::server::api::persistence::v1::WorkflowMutableState,
        mode: Import,
    ) -> Result<()> {
        if snapshot.next_event_id != self.next_event_id()
            || !snapshot.buffered_events.is_empty()
            || !snapshot.activity_infos.is_empty()
            || !snapshot.timer_infos.is_empty()
            || !snapshot.child_execution_infos.is_empty()
            || !snapshot.request_cancel_infos.is_empty()
            || !snapshot.signal_infos.is_empty()
            || !snapshot.signal_requested_ids.is_empty()
        {
            return Err(Error::NotPorted("non-eventless standalone snapshot"));
        }
        let mut info = snapshot
            .execution_info
            .ok_or_else(|| Error::invalid_argument("missing activity info"))?;
        // Use the local attempt before a full tree replacement. Creation and
        // divergent repairs have no comparable predecessor on this branch.
        let descendant = matches!(mode, Import::Mutation | Import::DescendantSnapshot);
        let prior_attempt = if descendant {
            self.activity_data::<a::ActivityAttemptState>("LastAttempt")?
                .count
        } else {
            1
        };
        if matches!(mode, Import::Replace | Import::DescendantSnapshot) {
            // A snapshot describes the entire tree. Paths absent from it must
            // disappear from both the live cache and the persisted node map.
            self.chasm_nodes.retain(|path, _| {
                if snapshot.chasm_nodes.contains_key(path) {
                    return true;
                }
                self.chasm_deletes.insert(path.clone());
                false
            });
            state_sync::merge_execution_info(&mut self.execution_info, info, true);
        } else if matches!(mode, Import::Mutation) {
            let batches = std::mem::take(&mut info.sub_state_machine_tombstone_batches);
            state_sync::merge_execution_info(&mut self.execution_info, info, false);
            self.execution_info
                .sub_state_machine_tombstone_batches
                .extend(batches);
            self.limit_tombstones();
        } else {
            info.task_generation_shard_clock_timestamp =
                self.execution_info.task_generation_shard_clock_timestamp;
            info.version_histories = self.execution_info.version_histories.clone();
            self.execution_info = Stored::new(info);
        }
        self.execution_state = Stored::new(
            snapshot
                .execution_state
                .ok_or_else(|| Error::invalid_argument("missing activity state"))?,
        );
        // Physical wakes are local. A replicated root can advance the leading
        // deadline while the previous wake is still pending on this shard.
        let queued = self.chasm_nodes.get("").and_then(|root| {
            let Attributes::ComponentAttributes(attrs) = root.metadata.attributes.as_ref()? else {
                return None;
            };
            let first = attrs.pure_tasks.first()?;
            (first.physical_task_status == 1)
                .then_some(first.scheduled_time)
                .flatten()
        });
        let snapshot_has_root = snapshot.chasm_nodes.contains_key("");
        for (path, node) in snapshot.chasm_nodes {
            self.chasm_updates.insert(path.clone());
            self.chasm_nodes.insert(
                path,
                ChasmNode {
                    metadata: Stored::new(
                        node.metadata
                            .ok_or_else(|| Error::invalid_argument("missing node metadata"))?,
                    ),
                    data: node.data.map(TryInto::try_into).transpose()?,
                },
            );
        }
        let info = self.standalone_info(false)?;
        if !info.eager_execution_accepted
            || (matches!(mode, Import::Create) && info.run_state() != PendingActivityState::Started)
            || self.is_running() != (info.status() == ActivityExecutionStatus::Running)
            || info.attempt < prior_attempt
            || (!descendant && info.attempt != 1)
        {
            return Err(Error::NotPorted(
                "invalid eager activity snapshot or retry regression",
            ));
        }
        if !self.is_running() {
            self.standalone_outcome()?;
        } else if snapshot_has_root {
            let root = self
                .chasm_nodes
                .get_mut("")
                .ok_or_else(|| Error::internal("missing activity root"))?;
            let Some(Attributes::ComponentAttributes(attrs)) = &mut root.metadata.attributes else {
                return Err(Error::internal("invalid activity component"));
            };
            if let Some(timer) = attrs.pure_tasks.first_mut()
                && (timer.type_id == heartbeat_timer()
                    || (timer.type_id == start_timer()
                        && info
                            .retry_policy
                            .as_ref()
                            .is_some_and(|policy| policy.maximum_attempts == 1)))
            {
                let due = timer
                    .scheduled_time
                    .as_ref()
                    .ok_or_else(|| Error::invalid_argument("missing activity timer deadline"))?;
                timer.physical_task_status = 1;
                if queued.as_ref() == Some(due) {
                    return Ok(());
                }
                let due = time_value(Some(due));
                self.add_task(self.new_task(
                    due,
                    crate::tasks::TaskKind::ChasmPure {
                        archetype_id: archetype(),
                    },
                ));
            }
        }
        Ok(())
    }

    // Successful CHASM updates advance the root even when the operator request
    // was already applied. Keep the original payload and all child nodes intact.
    fn replay_activity_operator(&mut self) -> Result<WriteResult> {
        let transition = VersionedTransition {
            namespace_failover_version: self.current_version(),
            transition_count: self.next_transition_count(),
        };
        let root = self
            .chasm_nodes
            .get_mut("")
            .ok_or_else(|| Error::internal("missing activity root"))?;
        root.metadata.last_update_versioned_transition = Some(transition);
        self.chasm_updates.insert(String::new());
        Ok(WriteResult::Applied)
    }

    fn activity_node(&mut self, path: &str, component: Option<u32>, value: &impl Message) {
        let transition = Some(VersionedTransition {
            namespace_failover_version: self.current_version(),
            transition_count: self.next_transition_count(),
        });
        if let Some(node) = self.chasm_nodes.get_mut(path) {
            node.metadata.last_update_versioned_transition = transition;
            node.data = Some(DataBlob::proto3(value.encode_to_vec()));
            self.chasm_updates.insert(path.into());
            return;
        }
        let attributes = match component {
            Some(type_id) => Attributes::ComponentAttributes(ChasmComponentAttributes {
                type_id,
                ..Default::default()
            }),
            None => Attributes::DataAttributes(Default::default()),
        };
        self.chasm_nodes.insert(
            path.into(),
            ChasmNode {
                metadata: Stored::new(ChasmNodeMetadata {
                    initial_versioned_transition: transition,
                    last_update_versioned_transition: transition,
                    attributes: Some(attributes),
                }),
                data: Some(DataBlob::proto3(value.encode_to_vec())),
            },
        );
        self.chasm_updates.insert(path.into());
    }

    fn activity_data<T: Message + Default>(&self, path: &str) -> Result<T> {
        if self.root_archetype() != archetype() {
            return Err(Error::not_found("activity execution not found"));
        }
        let data = self
            .chasm_nodes
            .get(path)
            .and_then(|node| node.data.as_ref())
            .ok_or_else(|| Error::internal("missing activity node"))?;
        T::decode(data.data.as_slice()).map_err(|e| Error::internal(e.to_string()))
    }

    #[allow(deprecated)]
    pub(crate) fn create_standalone(
        &mut self,
        start: wf::StartActivityExecutionRequest,
    ) -> Result<Option<wf::PollActivityTaskQueueResponse>> {
        if !self.transition_history_enabled && self.namespace.cluster_names().len() > 1 {
            return Err(Error::internal(
                "state-based replication not enabled for chasm execution",
            ));
        }
        self.attach_request_id(&start.request_id, EventType::WorkflowExecutionStarted, 0);
        self.update_state_status(State::Running, Status::Running)?;
        let key = self.workflow_key();
        let now = self.execution_info.start_time;
        let mut reference = ComponentRef::root(
            ExecutionKey {
                namespace_id: key.namespace_id.clone(),
                business_id: key.workflow_id.clone(),
                run_id: key.run_id.clone(),
            },
            archetype(),
        );
        reference.execution_last_update = Some(VersionedTransition {
            namespace_failover_version: self.current_version(),
            transition_count: self.next_transition_count(),
        });
        let delay = crate::time::from_proto_duration(start.start_delay.as_ref());
        let dispatch = crate::time::add(time_value(now.as_ref()), delay);
        let eager = start.request_eager_execution && delay == Duration::ZERO;
        let token = Token {
            namespace_id: key.namespace_id,
            run_id: key.run_id.clone(),
            activity_id: key.workflow_id.clone(),
            activity_type: start
                .activity_type
                .as_ref()
                .map_or_else(String::new, |t| t.name.clone()),
            attempt: 1,
            activity_attempt_stamp: 1,
            component_ref: reference.serialize().into(),
            ..Default::default()
        };
        let options = ActivityOptions {
            task_queue: start.task_queue.clone(),
            schedule_to_close_timeout: start.schedule_to_close_timeout,
            schedule_to_start_timeout: start.schedule_to_start_timeout,
            start_to_close_timeout: start.start_to_close_timeout,
            heartbeat_timeout: start.heartbeat_timeout,
            retry_policy: start.retry_policy.clone(),
            priority: start.priority.clone(),
            start_delay: start.start_delay,
        };
        self.activity_node(
            "",
            Some(archetype()),
            &a::ActivityState {
                activity_type: start.activity_type.clone(),
                task_queue: start.task_queue,
                schedule_time: now,
                start_delay: start.start_delay,
                first_attempt_started_time: now.filter(|_| eager),
                eager_execution_accepted: eager,
                status: if eager {
                    Phase::Started
                } else {
                    Phase::Scheduled
                } as i32,
                schedule_to_close_timeout: start.schedule_to_close_timeout,
                schedule_to_start_timeout: start.schedule_to_start_timeout,
                start_to_close_timeout: start.start_to_close_timeout,
                heartbeat_timeout: start.heartbeat_timeout,
                retry_policy: start.retry_policy.clone(),
                priority: start.priority.clone(),
                original_options: Some(options),
                ..Default::default()
            },
        );
        self.activity_node(
            "LastAttempt",
            None,
            &a::ActivityAttemptState {
                count: 1,
                stamp: 1,
                started_stamp: i32::from(eager),
                started_time: now.filter(|_| eager),
                dispatch_time: Some(to_proto_timestamp(dispatch)),
                start_request_id: if eager {
                    start.request_id
                } else {
                    String::new()
                },
                ..Default::default()
            },
        );
        self.activity_node(
            "RequestData",
            None,
            &a::ActivityRequestData {
                input: start.input.clone(),
                header: start.header.clone(),
                user_metadata: start.user_metadata,
                propagated_nexus_serialization_context: start
                    .propagated_nexus_serialization_context
                    .clone(),
            },
        );
        self.activity_node("Outcome", None, &a::ActivityOutcome::default());
        self.enqueue_activity_visibility()?;
        if let Some(sa) = start.search_attributes {
            self.activity_node(
                &temporal_chasm::path::encode(&["Visibility", "SA"], false)?,
                None,
                &sa,
            );
        }
        if !eager {
            self.schedule_standalone_timer(
                pickup_timer(),
                dispatch,
                start.schedule_to_start_timeout,
                1,
            )?;
            if delay > Duration::ZERO {
                self.persist_standalone_dispatch(1, false, dispatch)?;
            } else {
                self.enqueue_standalone_dispatch(1, false)?;
            }
            return Ok(None);
        }
        let started = time_value(now.as_ref());
        self.schedule_standalone_timer(start_timer(), started, start.start_to_close_timeout, 1)?;
        self.schedule_standalone_timer(heartbeat_timer(), started, start.heartbeat_timeout, 1)?;
        Ok(Some(wf::PollActivityTaskQueueResponse {
            task_token: token.encode_to_vec().into(),
            activity_id: key.workflow_id,
            activity_run_id: key.run_id,
            workflow_namespace: start.namespace,
            activity_type: start.activity_type,
            attempt: 1,
            scheduled_time: now,
            current_attempt_scheduled_time: now,
            started_time: now,
            input: start.input,
            header: start.header,
            retry_policy: start.retry_policy,
            priority: start.priority,
            schedule_to_close_timeout: start.schedule_to_close_timeout,
            start_to_close_timeout: start.start_to_close_timeout,
            heartbeat_timeout: start.heartbeat_timeout,
            propagated_nexus_serialization_context: start.propagated_nexus_serialization_context,
            ..Default::default()
        }))
    }

    fn schedule_standalone_timer(
        &mut self,
        type_id: u32,
        base: Time,
        timeout: Option<prost_types::Duration>,
        stamp: i32,
    ) -> Result<()> {
        let interval = crate::time::from_proto_duration(timeout.as_ref());
        if interval <= Duration::ZERO {
            return Ok(());
        }
        let due = crate::time::add(base, interval);
        let transition = VersionedTransition {
            namespace_failover_version: self.current_version(),
            transition_count: self.next_transition_count(),
        };
        let data = if type_id == pickup_timer() {
            a::ScheduleToStartTimeoutTask { stamp }.encode_to_vec()
        } else if type_id == start_timer() {
            a::StartToCloseTimeoutTask { stamp }.encode_to_vec()
        } else {
            a::HeartbeatTimeoutTask { stamp }.encode_to_vec()
        };
        let root = self
            .chasm_nodes
            .get_mut("")
            .ok_or_else(|| Error::internal("missing activity root"))?;
        root.metadata.last_update_versioned_transition = Some(transition);
        let Some(Attributes::ComponentAttributes(attrs)) = &mut root.metadata.attributes else {
            return Err(Error::internal("invalid activity component"));
        };
        attrs.pure_tasks.retain(|task| task.type_id != type_id);
        attrs.pure_tasks.push(PureTask {
            type_id,
            scheduled_time: Some(to_proto_timestamp(due)),
            data: Some(DataBlob::proto3(data).into()),
            versioned_transition: Some(transition),
            versioned_transition_offset: if type_id == start_timer() { 1 } else { 2 },
            physical_task_status: 1,
            ..Default::default()
        });
        attrs
            .pure_tasks
            .sort_by_key(|task| time_value(task.scheduled_time.as_ref()));
        self.chasm_updates.insert(String::new());
        self.add_task(self.new_task(
            due,
            crate::tasks::TaskKind::ChasmPure {
                archetype_id: archetype(),
            },
        ));
        Ok(())
    }

    pub(crate) fn expire_standalone(&mut self, fire: Time) -> Result<bool> {
        if !self.is_running() {
            return Ok(false);
        }
        let root: a::ActivityState = self.activity_data("")?;
        let waiting = root.status() == Phase::Scheduled;
        let running = matches!(
            root.status(),
            Phase::Started | Phase::CancelRequested | Phase::ResetRequested
        );
        if !waiting && !running {
            return Ok(false);
        }
        let attempt: a::ActivityAttemptState = self.activity_data("LastAttempt")?;
        let Some(Attributes::ComponentAttributes(attrs)) =
            self.chasm_nodes[""].metadata.attributes.as_ref()
        else {
            return Err(Error::internal("invalid activity component"));
        };
        for task in &attrs.pure_tasks {
            let due = time_value(task.scheduled_time.as_ref());
            if due > fire {
                break;
            }
            let Some(data) = task.data.as_ref() else {
                continue;
            };
            if waiting {
                if task.type_id != pickup_timer() {
                    continue;
                }
                let timer = a::ScheduleToStartTimeoutTask::decode(data.data.as_ref())
                    .map_err(|err| Error::internal(err.to_string()))?;
                if timer.stamp != attempt.stamp {
                    continue;
                }
                if self.now() < due {
                    return Err(Error::unavailable("activity pickup timeout not due"));
                }
                self.apply_standalone(
                    &Token::default(),
                    Update::Timeout(TimeoutType::ScheduleToStart),
                )?;
                return Ok(true);
            }
            let (kind, stamp) = if task.type_id == start_timer() {
                let timer = a::StartToCloseTimeoutTask::decode(data.data.as_ref())
                    .map_err(|err| Error::internal(err.to_string()))?;
                (TimeoutType::StartToClose, timer.stamp)
            } else if task.type_id == heartbeat_timer() {
                let timer = a::HeartbeatTimeoutTask::decode(data.data.as_ref())
                    .map_err(|err| Error::internal(err.to_string()))?;
                (TimeoutType::Heartbeat, timer.stamp)
            } else {
                continue;
            };
            // Go reissues timers on options changes without changing the worker started stamp.
            if stamp != attempt.stamp || attempt.started_time.is_none() {
                continue;
            }
            if kind == TimeoutType::Heartbeat {
                let info = self.standalone_info(false)?;
                let base = time_value(attempt.started_time.as_ref())
                    .max(time_value(info.last_heartbeat_time.as_ref()));
                let interval = crate::time::from_proto_duration(root.heartbeat_timeout.as_ref());
                if due < crate::time::add(base, interval) {
                    continue;
                }
            }
            if self.now() < due {
                return Err(Error::unavailable("activity timeout not due"));
            }
            self.apply_standalone(
                &Token {
                    activity_attempt_stamp: attempt.started_stamp,
                    attempt: attempt.count,
                    ..Default::default()
                },
                Update::Timeout(kind),
            )?;
            return Ok(true);
        }
        Ok(false)
    }

    pub(crate) fn standalone_info(&self, include: bool) -> Result<ActivityExecutionInfo> {
        let key = self.workflow_key();
        let root: a::ActivityState = self.activity_data("")?;
        let attempt: a::ActivityAttemptState = self.activity_data("LastAttempt")?;
        let heartbeat: a::ActivityHeartbeatState = if self.chasm_nodes.contains_key("LastHeartbeat")
        {
            self.activity_data("LastHeartbeat")?
        } else {
            Default::default()
        };
        let (status, run_state) = match root.status() {
            Phase::Paused => (
                ActivityExecutionStatus::Paused,
                PendingActivityState::Paused,
            ),
            Phase::Scheduled => (
                ActivityExecutionStatus::Running,
                PendingActivityState::Scheduled,
            ),
            Phase::Started | Phase::ResetRequested => (
                ActivityExecutionStatus::Running,
                PendingActivityState::Started,
            ),
            Phase::CancelRequested => (
                ActivityExecutionStatus::Running,
                PendingActivityState::CancelRequested,
            ),
            Phase::Completed => (
                ActivityExecutionStatus::Completed,
                PendingActivityState::Unspecified,
            ),
            Phase::TimedOut => (
                ActivityExecutionStatus::TimedOut,
                PendingActivityState::Unspecified,
            ),
            Phase::Failed => (
                ActivityExecutionStatus::Failed,
                PendingActivityState::Unspecified,
            ),
            Phase::Canceled => (
                ActivityExecutionStatus::Canceled,
                PendingActivityState::Unspecified,
            ),
            Phase::Terminated => (
                ActivityExecutionStatus::Terminated,
                PendingActivityState::Unspecified,
            ),
            _ => return Err(Error::NotPorted("unsupported standalone activity status")),
        };
        let waiting = root.status() == Phase::Scheduled
            && time_value(attempt.dispatch_time.as_ref()) > self.now();
        let attributes_path = temporal_chasm::path::encode(&["Visibility", "SA"], false)?;
        let search_attributes = if self.chasm_nodes.contains_key(&attributes_path) {
            self.activity_data(&attributes_path)?
        } else {
            Default::default()
        };
        let execution_duration = self.execution_info.close_time.as_ref().map(|close| {
            to_proto_duration(crate::time::sub(
                time_value(Some(close)),
                time_value(root.schedule_time.as_ref()),
            ))
        });
        Ok(ActivityExecutionInfo {
            activity_id: key.workflow_id,
            run_id: key.run_id,
            activity_type: root.activity_type,
            task_queue: root.task_queue.map_or_else(String::new, |queue| queue.name),
            status: status as i32,
            run_state: run_state as i32,
            close_time: self.execution_info.close_time,
            execution_duration,
            search_attributes: Some(search_attributes),
            canceled_reason: root
                .cancel_state
                .map(|cancel| cancel.reason)
                .unwrap_or_default(),
            attempt: attempt.count,
            last_attempt_complete_time: attempt.complete_time,
            current_retry_interval: attempt.current_retry_interval.filter(|_| waiting),
            next_attempt_schedule_time: attempt.dispatch_time.filter(|_| waiting),
            last_worker_identity: attempt.last_worker_identity,
            last_failure: attempt
                .last_failure_details
                .and_then(|details| details.failure),
            last_started_time: attempt.started_time,
            schedule_time: root.schedule_time,
            execution_time: root.schedule_time.map(|t| {
                to_proto_timestamp(crate::time::add(
                    time_value(Some(&t)),
                    crate::time::from_proto_duration(root.start_delay.as_ref()),
                ))
            }),
            start_delay: root.start_delay,
            eager_execution_accepted: root.eager_execution_accepted,
            schedule_to_close_timeout: root.schedule_to_close_timeout,
            schedule_to_start_timeout: root.schedule_to_start_timeout,
            start_to_close_timeout: root.start_to_close_timeout,
            heartbeat_timeout: root.heartbeat_timeout,
            retry_policy: root.retry_policy,
            priority: root.priority,
            state_transition_count: self.execution_info.state_transition_count,
            last_heartbeat_time: heartbeat.recorded_time,
            total_heartbeat_count: heartbeat.total_heartbeat_count,
            heartbeat_details: if include { heartbeat.details } else { None },
            ..Default::default()
        })
    }

    pub(crate) fn standalone_poll_response(&self) -> Result<wf::PollActivityExecutionResponse> {
        let data: a::ActivityRequestData = self.activity_data("RequestData")?;
        Ok(wf::PollActivityExecutionResponse {
            run_id: self.workflow_key().run_id,
            outcome: self.standalone_outcome()?,
            propagated_nexus_serialization_context: data.propagated_nexus_serialization_context,
        })
    }

    pub(crate) fn standalone_outcome(&self) -> Result<Option<ActivityExecutionOutcome>> {
        use a::activity_outcome::Variant;
        if self.is_running() || self.execution_state.state() == State::Zombie {
            return Ok(None);
        }
        let outcome: a::ActivityOutcome = self.activity_data("Outcome")?;
        let value = match outcome.variant {
            Some(Variant::Successful(s)) => Value::Result(s.output.unwrap_or_default()),
            Some(Variant::Failed(f)) => Value::Failure(
                f.failure
                    .ok_or_else(|| Error::internal("missing cancellation"))?,
            ),
            None => Value::Failure(
                self.activity_data::<a::ActivityAttemptState>("LastAttempt")?
                    .last_failure_details
                    .and_then(|d| d.failure)
                    .ok_or_else(|| Error::internal("missing terminal failure"))?,
            ),
        };
        Ok(Some(ActivityExecutionOutcome {
            value: Some(value),
            retry_state: outcome.retry_state,
        }))
    }

    pub(crate) fn terminate_standalone_conflict(&mut self, version: i64) -> Result<()> {
        self.update_current_version(version, true)?;
        self.terminate_standalone(
            "Terminate Workflow Due To Version Conflict.".into(),
            "history-service".into(),
            uuid::Uuid::new_v4().to_string(),
        )
    }

    pub(super) fn terminate_standalone(
        &mut self,
        message: String,
        identity: String,
        request_id: String,
    ) -> Result<()> {
        use a::activity_outcome::{Failed, Variant};
        use temporal_proto::temporal::api::failure::v1::TerminatedFailureInfo;
        let mut root: a::ActivityState = self.activity_data("")?;
        root.status = Phase::Terminated as i32;
        root.terminate_state = Some(a::ActivityTerminateState { request_id });
        let failure = Failure {
            message,
            failure_info: Some(FailureInfo::TerminatedFailureInfo(TerminatedFailureInfo {
                identity,
            })),
            ..Default::default()
        };
        let outcome = a::ActivityOutcome {
            variant: Some(Variant::Failed(Failed {
                failure: Some(failure),
            })),
            ..Default::default()
        };
        self.activity_node("", Some(archetype()), &root);
        self.activity_node("Outcome", None, &outcome);
        self.update_state_status(State::Completed, Status::Terminated)?;
        self.execution_info.close_time = Some(to_proto_timestamp(self.now()));
        self.enqueue_activity_visibility()
    }

    pub(crate) fn update_standalone_options(
        &mut self,
        request: &wf::UpdateActivityExecutionOptionsRequest,
        merge: impl FnOnce(&mut ActivityOptions) -> Result<()>,
    ) -> Result<(bool, wf::UpdateActivityExecutionOptionsResponse)> {
        let mut root: a::ActivityState = self.activity_data("")?;
        let mut options = ActivityOptions {
            task_queue: root.task_queue.clone(),
            schedule_to_close_timeout: root.schedule_to_close_timeout,
            schedule_to_start_timeout: root.schedule_to_start_timeout,
            start_to_close_timeout: root.start_to_close_timeout,
            heartbeat_timeout: root.heartbeat_timeout,
            retry_policy: root.retry_policy.clone(),
            priority: root.priority.clone(),
            start_delay: root.start_delay,
        };
        let replay = !request.request_id.is_empty()
            && root.last_update_options_request_id == request.request_id;
        if !replay {
            if !self.is_running() {
                return Err(Error::not_found(format!(
                    "activity not found for ID: {}",
                    request.activity_id
                )));
            }
            if root.status() == Phase::CancelRequested {
                return Err(ServiceError::failed_precondition(
                    "Cannot update options for activity in state CancelRequested",
                )
                .into());
            }
            if !matches!(root.status(), Phase::Paused | Phase::Started) || request.restore_original
            {
                return Err(Error::NotPorted(
                    "expected paused or started standalone options update",
                ));
            }
            merge(&mut options)?;
            normalize_standalone_timeouts(
                &mut options,
                &request.activity_id,
                root.activity_type
                    .as_ref()
                    .map_or("", |kind| kind.name.as_str()),
            )?;
            let mut attempt: a::ActivityAttemptState = self.activity_data("LastAttempt")?;
            attempt.stamp = attempt
                .stamp
                .checked_add(1)
                .ok_or_else(|| Error::internal("stamp overflow"))?;
            root.task_queue.clone_from(&options.task_queue);
            root.priority.clone_from(&options.priority);
            root.heartbeat_timeout = options.heartbeat_timeout;
            root.start_to_close_timeout = options.start_to_close_timeout;
            root.schedule_to_close_timeout = options.schedule_to_close_timeout;
            root.schedule_to_start_timeout = options.schedule_to_start_timeout;
            if root.status() == Phase::Started {
                // Preserve started_stamp for the worker token. Old timers use the
                // previous stamp and cannot expire the edited attempt.
                let started = time_value(attempt.started_time.as_ref());
                let heartbeat = started.max(time_value(
                    self.standalone_info(false)?.last_heartbeat_time.as_ref(),
                ));
                self.schedule_standalone_timer(
                    start_timer(),
                    started,
                    root.start_to_close_timeout,
                    attempt.stamp,
                )?;
                self.schedule_standalone_timer(
                    heartbeat_timer(),
                    heartbeat,
                    root.heartbeat_timeout,
                    attempt.stamp,
                )?;
            }
            if !request.request_id.is_empty() {
                root.last_update_options_request_id
                    .clone_from(&request.request_id);
            }
            self.activity_node("", Some(archetype()), &root);
            self.activity_node("LastAttempt", None, &attempt);
            self.enqueue_activity_visibility()?;
        }
        Ok((
            !replay,
            wf::UpdateActivityExecutionOptionsResponse {
                activity_options: Some(options),
            },
        ))
    }

    pub(crate) fn apply_standalone(
        &mut self,
        token: &Token,
        update: Update,
    ) -> Result<WriteResult> {
        let info = self.standalone_info(false)?;
        let mut root: a::ActivityState = self.activity_data("")?;
        if let Update::Terminate(req) = &update
            && !req.request_id.is_empty()
            && root
                .terminate_state
                .as_ref()
                .is_some_and(|previous| previous.request_id == req.request_id)
        {
            return self.replay_activity_operator();
        }
        if let Update::RequestCancel(req) = &update
            && let Some(previous) = &root.cancel_state
        {
            if !req.request_id.is_empty() && req.request_id == previous.request_id {
                if root.status() == Phase::Canceled {
                    return self.replay_activity_operator();
                }
                return Ok(WriteResult::Duplicate);
            }
            if root.status() == Phase::CancelRequested {
                return Err(ServiceError::failed_precondition(format!(
                    "cancellation already requested with request ID {}",
                    previous.request_id
                ))
                .into());
            }
        }
        let mut attempt: a::ActivityAttemptState = self.activity_data("LastAttempt")?;
        match &update {
            Update::Reset(req)
                if !req.request_id.is_empty() && root.last_reset_request_id == req.request_id =>
            {
                if root.status() == Phase::ResetRequested {
                    return self.replay_activity_operator();
                }
                return Ok(WriteResult::Duplicate);
            }
            Update::Pause(req)
                if !req.request_id.is_empty()
                    && root
                        .last_pause_state
                        .as_ref()
                        .is_some_and(|pause| pause.request_id == req.request_id) =>
            {
                return Ok(WriteResult::Duplicate);
            }
            Update::Unpause(req)
                if !req.request_id.is_empty() && root.last_unpause_request_id == req.request_id =>
            {
                return Ok(WriteResult::Duplicate);
            }
            _ => {}
        }
        let idle = matches!(root.status(), Phase::Scheduled | Phase::Paused);
        let operator = matches!(
            update,
            Update::RequestCancel(_)
                | Update::Terminate(_)
                | Update::Pause(_)
                | Update::Unpause(_)
                | Update::Reset(_)
        );
        let pickup_expired = root.status() == Phase::Scheduled
            && matches!(update, Update::Timeout(TimeoutType::ScheduleToStart));
        if !self.is_running()
            || (idle && !operator && !pickup_expired)
            || (token.attempt != 0 && token.attempt != info.attempt)
            || (token.activity_attempt_stamp != 0
                && attempt.started_stamp != 0
                && token.activity_attempt_stamp != attempt.started_stamp)
        {
            return Err(Error::not_found(format!(
                "activity not found for ID: {}",
                token.activity_id
            )));
        }
        let now = Some(to_proto_timestamp(self.now()));
        let mut outcome = a::ActivityOutcome::default();
        use a::activity_outcome::{Failed, Successful, Variant};
        let canceled = |details, identity| {
            Variant::Failed(Failed {
                failure: Some(Failure {
                    message: "Activity canceled".into(),
                    failure_info: Some(FailureInfo::CanceledFailureInfo(CanceledFailureInfo {
                        details,
                        identity,
                    })),
                    ..Default::default()
                }),
            })
        };
        let (phase, identity) = match update {
            Update::Reset(req) => {
                if root.status() == Phase::CancelRequested {
                    return Err(ServiceError::failed_precondition(
                        "cannot reset an activity with a pending cancellation",
                    )
                    .into());
                }
                if root.status() == Phase::ResetRequested {
                    return Err(ServiceError::failed_precondition(
                        "cannot reset an activity with a pending reset",
                    )
                    .into());
                }
                if root.status() == Phase::Started && !req.restore_original_options {
                    if root.eager_execution_accepted
                        && attempt.started_time.is_some()
                        && attempt.complete_time.is_none()
                    {
                        let started = time_value(attempt.started_time.as_ref());
                        let heartbeat = started.max(time_value(info.last_heartbeat_time.as_ref()));
                        for (kind, base, timeout) in [
                            (start_timer(), started, root.start_to_close_timeout),
                            (heartbeat_timer(), heartbeat, root.heartbeat_timeout),
                        ] {
                            if !matches!(
                                self.chasm_nodes[""].metadata.attributes.as_ref(),
                                Some(Attributes::ComponentAttributes(attrs))
                                    if attrs.pure_tasks.iter().any(|task| task.type_id == kind)
                            ) {
                                self.schedule_standalone_timer(kind, base, timeout, attempt.stamp)?;
                            }
                        }
                    }
                    root.status = Phase::ResetRequested as i32;
                    root.reset_should_clear_heartbeat = req.reset_heartbeat;
                    if !req.request_id.is_empty() {
                        root.last_reset_request_id = req.request_id;
                    }
                    self.activity_node("", Some(archetype()), &root);
                    return Ok(WriteResult::Applied);
                }
                if !idle
                    || attempt.current_retry_interval.is_none()
                    || req.restore_original_options
                    || req.reset_heartbeat
                    || req
                        .jitter
                        .is_some_and(|jitter| jitter != Default::default())
                {
                    return Err(Error::NotPorted("expected idle standalone retry reset"));
                }
                if !req.request_id.is_empty() {
                    root.last_reset_request_id = req.request_id;
                }
                attempt.count = 1;
                attempt.stamp = attempt
                    .stamp
                    .checked_add(1)
                    .ok_or_else(|| Error::internal("stamp overflow"))?;
                attempt.current_retry_interval = None;
                attempt.current_retry_interval_source = 0;
                let keep_paused = root.status() == Phase::Paused && req.keep_paused;
                if keep_paused {
                    attempt.dispatch_time = None;
                } else {
                    root.status = Phase::Scheduled as i32;
                    attempt.dispatch_time = now;
                }
                self.activity_node("", Some(archetype()), &root);
                self.activity_node("LastAttempt", None, &attempt);
                if !keep_paused {
                    self.enqueue_activity_visibility()?;
                    self.enqueue_standalone_dispatch(attempt.stamp, false)?;
                }
                return Ok(WriteResult::Applied);
            }
            Update::Pause(req) => {
                if root.status() != Phase::Scheduled {
                    return Err(Error::NotPorted(
                        "pause outside scheduled standalone activity",
                    ));
                }
                root.last_pause_state = Some(a::ActivityPauseState {
                    pause_time: now,
                    identity: req.identity,
                    reason: req.reason,
                    request_id: req.request_id,
                });
                root.status = Phase::Paused as i32;
                attempt.stamp = attempt
                    .stamp
                    .checked_add(1)
                    .ok_or_else(|| Error::internal("stamp overflow"))?;
                self.activity_node("", Some(archetype()), &root);
                self.activity_node("LastAttempt", None, &attempt);
                self.enqueue_activity_visibility()?;
                return Ok(WriteResult::Applied);
            }
            Update::Unpause(req) => {
                let retry = attempt.current_retry_interval.is_some();
                if root.status() != Phase::Paused
                    || req
                        .jitter
                        .is_some_and(|jitter| jitter != Default::default())
                {
                    return Err(Error::NotPorted("expected paused activity without jitter"));
                }
                if !req.request_id.is_empty() {
                    root.last_unpause_request_id = req.request_id;
                }
                root.status = Phase::Scheduled as i32;
                attempt.stamp = attempt
                    .stamp
                    .checked_add(1)
                    .ok_or_else(|| Error::internal("stamp overflow"))?;
                let due = time_value(attempt.dispatch_time.as_ref());
                let resume = time_value(now.as_ref());
                attempt.dispatch_time = Some(to_proto_timestamp(due.max(resume)));
                self.activity_node("", Some(archetype()), &root);
                self.activity_node("LastAttempt", None, &attempt);
                self.enqueue_activity_visibility()?;
                self.schedule_standalone_timer(
                    pickup_timer(),
                    due.max(resume),
                    root.schedule_to_start_timeout,
                    attempt.stamp,
                )?;
                if due > resume {
                    self.persist_standalone_dispatch(attempt.stamp, retry, due)?;
                } else {
                    self.enqueue_standalone_dispatch(attempt.stamp, retry)?;
                }
                return Ok(WriteResult::Applied);
            }
            Update::Terminate(req) => {
                use temporal_proto::temporal::api::failure::v1::TerminatedFailureInfo;
                root.terminate_state = Some(a::ActivityTerminateState {
                    request_id: req.request_id,
                });
                outcome.variant = Some(Variant::Failed(Failed {
                    failure: Some(Failure {
                        message: req.reason,
                        failure_info: Some(FailureInfo::TerminatedFailureInfo(
                            TerminatedFailureInfo {
                                identity: req.identity,
                            },
                        )),
                        ..Default::default()
                    }),
                }));
                (Phase::Terminated, attempt.last_worker_identity.clone())
            }
            Update::Heartbeat(details) => {
                self.activity_node(
                    "LastHeartbeat",
                    None,
                    &a::ActivityHeartbeatState {
                        details,
                        recorded_time: now,
                        total_heartbeat_count: info.total_heartbeat_count + 1,
                    },
                );
                self.schedule_standalone_timer(
                    heartbeat_timer(),
                    time_value(now.as_ref()),
                    root.heartbeat_timeout,
                    attempt.stamp,
                )?;
                return Ok(match root.status() {
                    Phase::CancelRequested => WriteResult::CancelRequested,
                    Phase::ResetRequested => WriteResult::ResetRequested,
                    _ => WriteResult::Applied,
                });
            }
            Update::RequestCancel(req) => {
                root.reset_should_clear_heartbeat = false;
                root.reset_restore_options = false;
                root.cancel_state = Some(a::ActivityCancelState {
                    identity: req.identity.clone(),
                    request_id: req.request_id,
                    request_time: now,
                    reason: req.reason.clone(),
                });
                if !idle {
                    root.status = Phase::CancelRequested as i32;
                    self.activity_node("", Some(archetype()), &root);
                    return Ok(WriteResult::Applied);
                }
                let details = payload::payloads([payload::from_string(&req.reason)]);
                outcome.variant = Some(canceled(Some(details), req.identity));
                (Phase::Canceled, attempt.last_worker_identity.clone())
            }
            Update::Timeout(TimeoutType::ScheduleToStart) => {
                let timeout = TimeoutFailureInfo {
                    timeout_type: TimeoutType::ScheduleToStart as i32,
                    last_heartbeat_details: self.standalone_info(true)?.heartbeat_details,
                };
                let failure = Failure {
                    message: "activity ScheduleToStart timeout".into(),
                    cause: info.last_failure.map(Box::new),
                    failure_info: Some(FailureInfo::TimeoutFailureInfo(timeout)),
                    ..Default::default()
                };
                outcome.retry_state = RetryState::Timeout as i32;
                outcome.variant = Some(Variant::Failed(Failed {
                    failure: Some(failure),
                }));
                (Phase::TimedOut, attempt.last_worker_identity.clone())
            }
            Update::Timeout(kind) => {
                let mut failure = Failure {
                    message: format!("activity {} timeout", kind.go_name()),
                    failure_info: Some(FailureInfo::TimeoutFailureInfo(TimeoutFailureInfo {
                        timeout_type: kind as i32,
                        last_heartbeat_details: None,
                    })),
                    ..Default::default()
                };
                let retry = if root.status() == Phase::ResetRequested {
                    Ok(Duration::ZERO)
                } else {
                    retry::backoff(&root, attempt.count, &failure, time_value(now.as_ref()))
                };
                let reason = match retry {
                    Ok(delay) => {
                        let identity = attempt.last_worker_identity.clone();
                        self.schedule_standalone_retry(
                            root,
                            attempt,
                            failure,
                            identity,
                            delay,
                            time_value(now.as_ref()),
                        )?;
                        return Ok(WriteResult::Applied);
                    }
                    Err(reason) => reason,
                };
                outcome.retry_state = reason as i32;
                let details = self.standalone_info(true)?.heartbeat_details;
                failure.cause = attempt
                    .last_failure_details
                    .take()
                    .and_then(|last| last.failure)
                    .map(Box::new);
                if let Some(FailureInfo::TimeoutFailureInfo(timeout)) = &mut failure.failure_info {
                    timeout.last_heartbeat_details = details;
                }
                if reason == RetryState::Timeout {
                    let mut deadline = failure.clone();
                    deadline.message = super::timers::NO_TIME_FOR_RETRY.into();
                    if let Some(FailureInfo::TimeoutFailureInfo(timeout)) =
                        &mut deadline.failure_info
                    {
                        timeout.timeout_type = TimeoutType::ScheduleToClose as i32;
                    }
                    outcome.variant = Some(Variant::Failed(Failed {
                        failure: Some(deadline),
                    }));
                }
                attempt.complete_time = now;
                attempt.current_retry_interval = None;
                attempt.current_retry_interval_source = 0;
                attempt.last_failure_details =
                    Some(a::activity_attempt_state::LastFailureDetails {
                        time: now,
                        failure: Some(failure),
                    });
                (Phase::TimedOut, attempt.last_worker_identity.clone())
            }
            Update::Complete(output, identity) => {
                outcome.variant = Some(Variant::Successful(Successful { output }));
                attempt.complete_time = now;
                (Phase::Completed, identity)
            }
            Update::Fail(failure, identity) => {
                let Some(failure) = failure else {
                    return Err(Error::NotPorted("standalone failure without details"));
                };
                let retry = if root.status() == Phase::ResetRequested {
                    Ok(Duration::ZERO)
                } else {
                    retry::backoff(&root, attempt.count, &failure, time_value(now.as_ref()))
                };
                outcome.retry_state = match retry {
                    Ok(delay) => {
                        self.schedule_standalone_retry(
                            root,
                            attempt,
                            *failure,
                            identity,
                            delay,
                            time_value(now.as_ref()),
                        )?;
                        return Ok(WriteResult::Applied);
                    }
                    Err(reason) => reason as i32,
                };
                attempt.complete_time = now;
                attempt.current_retry_interval = None;
                attempt.current_retry_interval_source = 0;
                attempt.last_failure_details =
                    Some(a::activity_attempt_state::LastFailureDetails {
                        time: now,
                        failure: Some(*failure),
                    });
                (Phase::Failed, identity)
            }
            Update::Cancel(details, identity) => {
                let cancel=root.cancel_state.as_ref().ok_or_else(||Error::invalid_argument("unable to mark activity as canceled without activity being request canceled first"))?;
                outcome.variant = Some(canceled(details, cancel.identity.clone()));
                (Phase::Canceled, identity)
            }
        };
        let canceled_before_pickup = root.status() == Phase::Scheduled && phase == Phase::Canceled;
        root.status = phase as i32;
        attempt.last_worker_identity = identity;
        self.activity_node("", Some(archetype()), &root);
        if let Some(Attributes::ComponentAttributes(attrs)) = self
            .chasm_nodes
            .get_mut("")
            .and_then(|node| node.metadata.attributes.as_mut())
        {
            let deadline =
                temporal_chasm::type_id::generate_type_id("activity.scheduleToCloseTimer");
            attrs.pure_tasks.retain(|task| {
                task.type_id != start_timer()
                    && task.type_id != heartbeat_timer()
                    && task.type_id != pickup_timer()
                    && task.type_id != deadline
            });
            let dispatch = temporal_chasm::type_id::generate_type_id("activity.dispatch");
            attrs
                .side_effect_tasks
                .retain(|task| task.type_id != dispatch);
        }
        if !canceled_before_pickup {
            self.activity_node("LastAttempt", None, &attempt);
        }
        self.activity_node("Outcome", None, &outcome);
        self.update_state_status(
            State::Completed,
            match phase {
                Phase::Completed => Status::Completed,
                Phase::Terminated => Status::Terminated,
                _ => Status::Failed,
            },
        )?;
        self.execution_info.close_time = now;
        self.enqueue_activity_visibility()?;
        Ok(WriteResult::Applied)
    }
}
