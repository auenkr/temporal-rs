//! CHASM nodes for a running, eagerly dispatched standalone activity.
use super::*;
use prost::Message;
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
    fn activity_node(&mut self, path: &str, component: Option<u32>, value: &impl Message) {
        let transition = Some(VersionedTransition {
            namespace_failover_version: self.current_version(),
            transition_count: self.next_transition_count(),
        });
        let initial = self.chasm_nodes.get(path).map_or(transition, |node| {
            node.metadata.initial_versioned_transition
        });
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
                    initial_versioned_transition: initial,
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
            ..Default::default()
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
                ..Default::default()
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
        if root.status() != a::ActivityExecutionStatus::Started {
            return Err(Error::NotPorted("non-started standalone activity"));
        }
        Ok(ActivityExecutionInfo {
            activity_id: key.workflow_id,
            run_id: key.run_id,
            activity_type: root.activity_type,
            task_queue: root.task_queue.map_or_else(String::new, |queue| queue.name),
            status: ActivityExecutionStatus::Running as i32,
            run_state: PendingActivityState::Started as i32,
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

    pub(crate) fn record_standalone_heartbeat(
        &mut self,
        token: &Token,
        details: Option<Payloads>,
    ) -> Result<()> {
        let info = self.standalone_info(false)?;
        let attempt: a::ActivityAttemptState = self.activity_data("LastAttempt")?;
        if !self.is_running()
            || (token.attempt != 0 && token.attempt != info.attempt)
            || (token.activity_attempt_stamp != 0
                && attempt.started_stamp != 0
                && token.activity_attempt_stamp != attempt.started_stamp)
        {
            return Err(Error::not_found("activity task not found"));
        }
        self.activity_node(
            "LastHeartbeat",
            None,
            &a::ActivityHeartbeatState {
                details,
                recorded_time: Some(to_proto_timestamp(self.now())),
                total_heartbeat_count: info.total_heartbeat_count + 1,
            },
        );
        Ok(())
    }
}
