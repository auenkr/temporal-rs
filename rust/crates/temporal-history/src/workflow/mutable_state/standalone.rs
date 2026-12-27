//! CHASM nodes for a running, eagerly dispatched standalone activity.
use super::*;
use a::ActivityExecutionStatus as Phase;
use prost::Message;
use temporal_proto::temporal::api::{
    activity::v1::{ActivityExecutionOutcome, activity_execution_outcome::Value},
    enums::v1::RetryState,
    failure::v1::{CanceledFailureInfo, Failure, failure::FailureInfo},
};

pub(crate) enum Import {
    Create,
    Replace,
    Mutation,
}

pub(crate) enum Update {
    Heartbeat(Option<Payloads>),
    RequestCancel(wf::RequestCancelActivityExecutionRequest),
    Complete(Option<Payloads>, String),
    Fail(Option<Box<Failure>>, String),
    Cancel(Option<Payloads>, String),
}
pub(crate) enum WriteResult {
    Applied,
    CancelRequested,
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
            chasm_node_metadata::Attributes,
        },
        token::v1::Task as Token,
    },
    chasm::lib::activity::proto::v1 as a,
};

pub(crate) fn archetype() -> u32 {
    temporal_chasm::type_id::generate_type_id("activity.activity")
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
        if matches!(mode, Import::Replace) {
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
            || info.attempt != 1
        {
            return Err(Error::NotPorted("expected initial eager activity snapshot"));
        }
        if !self.is_running() {
            self.standalone_outcome()?;
        }
        Ok(())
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
    ) -> Result<wf::PollActivityTaskQueueResponse> {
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
                first_attempt_started_time: now,
                eager_execution_accepted: true,
                status: a::ActivityExecutionStatus::Started as i32,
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
                started_stamp: 1,
                started_time: now,
                dispatch_time: now,
                start_request_id: start.request_id,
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
        self.activity_node(
            "Visibility",
            Some(temporal_chasm::visibility::component_id()),
            &ChasmVisibilityData::default(),
        );
        if let Some(sa) = start.search_attributes {
            self.activity_node(
                &temporal_chasm::path::encode(&["Visibility", "SA"], false)?,
                None,
                &sa,
            );
        }
        Ok(wf::PollActivityTaskQueueResponse {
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
        })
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
            Phase::Started => (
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
        Ok(ActivityExecutionInfo {
            activity_id: key.workflow_id,
            run_id: key.run_id,
            activity_type: root.activity_type,
            task_queue: root.task_queue.map_or_else(String::new, |queue| queue.name),
            status: status as i32,
            run_state: run_state as i32,
            close_time: self.execution_info.close_time,
            attempt: attempt.count,
            last_worker_identity: attempt.last_worker_identity,
            last_started_time: attempt.started_time,
            schedule_time: root.schedule_time,
            execution_time: root.schedule_time,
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
        use a::activity_outcome::{Failed, Variant};
        use temporal_proto::temporal::api::failure::v1::TerminatedFailureInfo;
        self.update_current_version(version, true)?;
        let mut root: a::ActivityState = self.activity_data("")?;
        root.status = Phase::Terminated as i32;
        root.terminate_state = Some(a::ActivityTerminateState {
            request_id: uuid::Uuid::new_v4().to_string(),
        });
        let failure = Failure {
            message: "Terminate Workflow Due To Version Conflict.".into(),
            failure_info: Some(FailureInfo::TerminatedFailureInfo(TerminatedFailureInfo {
                identity: "history-service".into(),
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
        Ok(())
    }

    pub(crate) fn apply_standalone(
        &mut self,
        token: &Token,
        update: Update,
    ) -> Result<WriteResult> {
        let info = self.standalone_info(false)?;
        let mut root: a::ActivityState = self.activity_data("")?;
        if let Update::RequestCancel(req) = &update
            && let Some(previous) = &root.cancel_state
        {
            if !req.request_id.is_empty() && req.request_id == previous.request_id {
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
        if !self.is_running()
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
        let (phase, identity) = match update {
            Update::Heartbeat(details) => {
                self.activity_node(
                    "LastHeartbeat",
                    None,
                    &a::ActivityHeartbeatState {
                        details,
                        recorded_time: Some(to_proto_timestamp(self.now())),
                        total_heartbeat_count: info.total_heartbeat_count + 1,
                    },
                );
                return Ok(if root.status() == Phase::CancelRequested {
                    WriteResult::CancelRequested
                } else {
                    WriteResult::Applied
                });
            }
            Update::RequestCancel(req) => {
                root.cancel_state = Some(a::ActivityCancelState {
                    identity: req.identity,
                    request_id: req.request_id,
                    request_time: now,
                    reason: req.reason,
                });
                root.status = Phase::CancelRequested as i32;
                self.activity_node("", Some(archetype()), &root);
                return Ok(WriteResult::Applied);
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
                if !matches!(&failure.failure_info,Some(FailureInfo::ApplicationFailureInfo(f)) if f.non_retryable)
                {
                    return Err(Error::NotPorted("standalone retry policy"));
                }
                attempt.complete_time = now;
                attempt.last_failure_details =
                    Some(a::activity_attempt_state::LastFailureDetails {
                        time: now,
                        failure: Some(*failure),
                    });
                outcome.retry_state = if root.retry_policy.is_none() {
                    RetryState::RetryPolicyNotSet
                } else if root.status() == Phase::CancelRequested {
                    RetryState::CancelRequested
                } else {
                    RetryState::NonRetryableFailure
                } as i32;
                (Phase::Failed, identity)
            }
            Update::Cancel(details, identity) => {
                let cancel=root.cancel_state.as_ref().ok_or_else(||Error::invalid_argument("unable to mark activity as canceled without activity being request canceled first"))?;
                let failure = Failure {
                    message: "Activity canceled".into(),
                    failure_info: Some(FailureInfo::CanceledFailureInfo(CanceledFailureInfo {
                        details,
                        identity: cancel.identity.clone(),
                    })),
                    ..Default::default()
                };
                outcome.variant = Some(Variant::Failed(Failed {
                    failure: Some(failure),
                }));
                (Phase::Canceled, identity)
            }
        };
        root.status = phase as i32;
        attempt.last_worker_identity = identity;
        self.activity_node("", Some(archetype()), &root);
        self.activity_node("LastAttempt", None, &attempt);
        self.activity_node("Outcome", None, &outcome);
        self.update_state_status(
            State::Completed,
            if phase == Phase::Completed {
                Status::Completed
            } else {
                Status::Failed
            },
        )?;
        self.execution_info.close_time = now;
        Ok(WriteResult::Applied)
    }
}
