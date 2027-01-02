use super::*;
use crate::tasks::{Chasm, TaskKind};
use temporal_persistence::serialization::encode;
use temporal_proto::temporal::api::history::v1::{
    ActivityTaskScheduledEventAttributes, history_event,
};
use temporal_proto::temporal::server::api::persistence::v1::{
    ChasmTaskInfo, chasm_component_attributes::Task as Logical,
};
use temporal_proto::temporal::server::api::{
    historyservice::v1 as history, matchingservice::v1::AddActivityTaskRequest,
};

impl MutableState {
    pub(crate) fn standalone_valid(&self, stamp: i32) -> Result<bool> {
        Ok(self.is_running()
            && self.activity_data::<a::ActivityState>("")?.status() == Phase::Scheduled
            && self
                .activity_data::<a::ActivityAttemptState>("LastAttempt")?
                .stamp
                == stamp)
    }

    pub(crate) fn standalone_dispatch(
        &self,
        info: &ChasmTaskInfo,
    ) -> Result<Option<AddActivityTaskRequest>> {
        let blob = info
            .data
            .as_ref()
            .ok_or_else(|| Error::internal("missing activity dispatch data"))?;
        let dispatch = a::ActivityDispatchTask::decode(&blob.data[..])
            .map_err(|error| Error::internal(error.to_string()))?;
        if !self.standalone_valid(dispatch.stamp)? {
            return Ok(None);
        }
        let root: a::ActivityState = self.activity_data("")?;
        let reference = self.standalone_reference();
        Ok(Some(AddActivityTaskRequest {
            namespace_id: reference.key.namespace_id.clone(),
            schedule_to_start_timeout: root.schedule_to_start_timeout,
            task_queue: root.task_queue,
            priority: root.priority,
            component_ref: reference.serialize().into(),
            stamp: dispatch.stamp,
            ..Default::default()
        }))
    }

    pub(crate) fn standalone_reference(&self) -> ComponentRef {
        let key = self.workflow_key();
        let mut reference = ComponentRef::root(
            ExecutionKey {
                namespace_id: key.namespace_id,
                business_id: key.workflow_id,
                run_id: key.run_id,
            },
            archetype(),
        );
        reference.execution_last_update = self.current_versioned_transition().copied();
        reference
    }

    pub(crate) fn start_standalone_attempt(
        &mut self,
        request: history::RecordActivityTaskStartedRequest,
    ) -> Result<(history::RecordActivityTaskStartedResponse, bool)> {
        let poll = request
            .poll_request
            .ok_or_else(|| Error::invalid_argument("Missing activity poll"))?;
        let mut root: a::ActivityState = self.activity_data("")?;
        let mut attempt: a::ActivityAttemptState = self.activity_data("LastAttempt")?;
        let duplicate = matches!(root.status(), Phase::Started | Phase::CancelRequested)
            && attempt.started_time.is_some()
            && attempt.start_request_id == request.request_id;
        if !duplicate {
            if attempt.stamp != request.stamp {
                return Err(ServiceError::new(
                    ErrorKind::ObsoleteMatchingTask,
                    "activity attempt stamp mismatch",
                )
                .into());
            }
            if root.status() == Phase::Started {
                return Err(ServiceError::new(
                    ErrorKind::ObsoleteMatchingTask,
                    "invalid transition from Started",
                )
                .into());
            }
            if !self.is_running() || root.status() != Phase::Scheduled {
                return Err(ServiceError::new(
                    ErrorKind::ObsoleteMatchingTask,
                    "activity not scheduled",
                )
                .into());
            }
            attempt.started_time = Some(to_proto_timestamp(self.now()));
            attempt.started_stamp = request.stamp;
            attempt.start_request_id = request.request_id;
            attempt.component_ref = request.component_ref;
            attempt.last_worker_identity = poll.identity;
            attempt.worker_control_task_queue = poll.worker_control_task_queue;
            root.status = Phase::Started as i32;
            root.first_attempt_started_time =
                root.first_attempt_started_time.or(attempt.started_time);
            self.activity_node("", Some(archetype()), &root);
            self.activity_node("LastAttempt", None, &attempt);
            let started = time_value(attempt.started_time.as_ref());
            self.schedule_standalone_timer(
                start_timer(),
                started,
                root.start_to_close_timeout,
                attempt.stamp,
            )?;
            self.schedule_standalone_timer(
                heartbeat_timer(),
                started,
                root.heartbeat_timeout,
                attempt.stamp,
            )?;
            let node = self.chasm_nodes.get_mut("").expect("activity root");
            if let Some(Attributes::ComponentAttributes(attrs)) = &mut node.metadata.attributes {
                attrs
                    .pure_tasks
                    .retain(|task| task.type_id != pickup_timer());
                let dispatch = temporal_chasm::type_id::generate_type_id("activity.dispatch");
                attrs
                    .side_effect_tasks
                    .retain(|task| task.type_id != dispatch);
            }
        }
        let key = self.workflow_key();
        let data: a::ActivityRequestData = match self.chasm_nodes.get("RequestData") {
            Some(node)
                if node.data.is_none()
                    && matches!(
                        node.metadata.attributes.as_ref(),
                        Some(Attributes::DataAttributes(_))
                    ) =>
            {
                Default::default()
            }
            _ => self.activity_data("RequestData")?,
        };
        let heartbeat_details = if self.chasm_nodes.contains_key("LastHeartbeat") {
            self.activity_data::<a::ActivityHeartbeatState>("LastHeartbeat")?
                .details
        } else {
            None
        };
        let scheduled = ActivityTaskScheduledEventAttributes {
            activity_id: key.workflow_id,
            activity_type: root.activity_type,
            input: data.input,
            header: data.header,
            task_queue: root.task_queue,
            schedule_to_close_timeout: root.schedule_to_close_timeout,
            schedule_to_start_timeout: root.schedule_to_start_timeout,
            start_to_close_timeout: root.start_to_close_timeout,
            heartbeat_timeout: root.heartbeat_timeout,
            ..Default::default()
        };
        let response = history::RecordActivityTaskStartedResponse {
            activity_run_id: key.run_id,
            workflow_namespace: poll.namespace,
            attempt: attempt.count,
            started_time: attempt.started_time,
            current_attempt_scheduled_time: attempt.dispatch_time,
            priority: root.priority,
            retry_policy: root.retry_policy,
            heartbeat_details,
            nexus_serialization_context: data.propagated_nexus_serialization_context,
            scheduled_event: Some(HistoryEvent {
                event_type: EventType::ActivityTaskScheduled as i32,
                event_time: root.schedule_time,
                attributes: Some(
                    history_event::Attributes::ActivityTaskScheduledEventAttributes(scheduled),
                ),
                ..Default::default()
            }),
            ..Default::default()
        };
        Ok((response, !duplicate))
    }

    pub(crate) fn enqueue_standalone_dispatch(&mut self, stamp: i32, retry: bool) -> Result<()> {
        self.persist_standalone_dispatch(stamp, retry, crate::time::ZERO)
    }

    pub(super) fn persist_standalone_dispatch(
        &mut self,
        stamp: i32,
        retry: bool,
        due: Time,
    ) -> Result<()> {
        let root: a::ActivityState = self.activity_data("")?;
        let delay = crate::time::from_proto_duration(root.start_delay.as_ref());
        let transition = Some(VersionedTransition {
            namespace_failover_version: self.current_version(),
            transition_count: self.next_transition_count(),
        });
        let node = self
            .chasm_nodes
            .get_mut("")
            .ok_or_else(|| Error::internal("missing activity root"))?;
        let initial = node.metadata.initial_versioned_transition;
        let Some(Attributes::ComponentAttributes(attrs)) = &mut node.metadata.attributes else {
            return Err(Error::internal("missing activity component"));
        };
        let type_id = temporal_chasm::type_id::generate_type_id("activity.dispatch");
        let data: Option<temporal_proto::temporal::api::common::v1::DataBlob> = Some(
            encode(&a::ActivityDispatchTask {
                stamp,
                dispatch_reason: if retry {
                    a::DispatchReason::Retry
                } else if delay > Duration::ZERO && root.first_attempt_started_time.is_none() {
                    a::DispatchReason::StartDelay
                } else {
                    a::DispatchReason::Immediate
                } as i32,
                start_delay_bucket: start_delay_bucket(delay),
            })
            .into(),
        );
        attrs
            .side_effect_tasks
            .retain(|task| task.type_id != type_id);
        attrs.side_effect_tasks.push(Logical {
            type_id,
            data: data.clone(),
            scheduled_time: Some(to_proto_timestamp(due)),
            versioned_transition: transition,
            versioned_transition_offset: 1,
            physical_task_status: 1,
            ..Default::default()
        });
        node.metadata.last_update_versioned_transition = transition;
        self.chasm_updates.insert(String::new());
        let task = Chasm {
            category: if due == crate::time::ZERO {
                Category::TRANSFER
            } else {
                Category::TIMER
            },
            destination: String::new(),
            outbound_task_group: String::new(),
            info: ChasmTaskInfo {
                archetype_id: archetype(),
                type_id,
                data,
                component_initial_versioned_transition: initial,
                component_last_update_versioned_transition: transition,
                task_versioned_transition: transition,
                task_versioned_transition_offset: 1,
                path: Vec::new(),
            },
        };
        self.add_task(self.new_task(due, TaskKind::Chasm(Box::new(task))));
        Ok(())
    }
}

// Wire values for activitypb.StartDelayBucket, with Go's inclusive 30-day bound.
fn start_delay_bucket(delay: Duration) -> i32 {
    let ns = delay.as_nanos();
    if ns <= 0 {
        return a::StartDelayBucket::None as i32;
    }
    let seconds = ns / 1_000_000_000;
    match seconds {
        ..60 => 2,
        60..600 => 3,
        600..3600 => 4,
        3600..21600 => 5,
        21600..86400 => 6,
        86400..604800 => 7,
        _ if ns <= 2_592_000_000_000_000 => 8,
        _ => 9,
    }
}
