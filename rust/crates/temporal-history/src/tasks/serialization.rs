//! Persisted form of tasks (`go/common/persistence/serialization/task_serializers.go`).
//!
//! Go and Rust nodes read each other's tasks after a shard moves, so every field is written the
//! way Go writes it, including fields that only old servers read.
// TODO(shared): replace with `temporal_persistence` (M3), which owns task
// serialization. Compare both, keep one copy there and carry over the tests it lacks.

use prost::Message;
use temporal_proto::temporal::api::common::v1::DataBlob;
use temporal_proto::temporal::api::enums::v1::EncodingType;
use temporal_proto::temporal::server::api::enums::v1::TaskType;
use temporal_proto::temporal::server::api::persistence::v1 as pb;
use temporal_proto::temporal::server::api::persistence::v1::transfer_task_info::{
    CloseExecutionTaskDetails, ReleaseLimiterTaskDetails, TaskDetails as TransferDetails,
};
use temporal_proto::temporal::server::api::persistence::v1::{
    outbound_task_info::TaskDetails as OutboundDetails,
    timer_task_info::TaskDetails as TimerDetails,
    visibility_task_info::TaskDetails as VisibilityDetails,
};

use super::{
    CancelHandle, Category, Chasm, DeleteStage, ExternalTarget, HistoryReplication,
    SyncVersionedTransition, Task, TaskKind, WorkflowKey, WorkflowTaskTimeout,
};
use crate::error::{Error, Result};
use crate::time::{from_proto_timestamp, time_value, to_proto_timestamp};

/// `serialization.Encode` for proto3, the only encoding a production server writes.
pub fn encode_blob(message: &impl Message) -> DataBlob {
    DataBlob {
        encoding_type: EncodingType::Proto3 as i32,
        data: message.encode_to_vec().into(),
    }
}

/// `serialization.Decode`. JSON blobs are written only by test servers and are not supported yet.
pub fn decode_blob<M: Message + Default>(blob: &DataBlob) -> Result<M> {
    match EncodingType::try_from(blob.encoding_type) {
        Ok(EncodingType::Proto3) => M::decode(blob.data.clone())
            .map_err(|err| Error::Deserialization(format!("error deserializing Proto3: {err}"))),
        Ok(EncodingType::Json) => Err(Error::NotPorted("blobs with ENCODING_TYPE_JSON")),
        _ => Err(Error::Deserialization(format!(
            "unknown or unsupported encoding type {}, supported types: Json,Proto3",
            blob.encoding_type
        ))),
    }
}

/// `Serializer.SerializeTask`.
pub fn serialize(task: &Task) -> Result<DataBlob> {
    let category = task.category();
    let blob = match category {
        Category::TRANSFER => to_transfer(task).as_ref().map(encode_blob),
        Category::TIMER => to_timer(task).as_ref().map(encode_blob),
        Category::VISIBILITY => to_visibility(task).as_ref().map(encode_blob),
        Category::REPLICATION => to_replication(task)?.as_ref().map(encode_blob),
        Category::ARCHIVAL => to_archival(task).as_ref().map(encode_blob),
        Category::OUTBOUND => to_outbound(task).as_ref().map(encode_blob),
        _ => {
            return Err(Error::internal(format!(
                "Unknown task category: {category}"
            )));
        }
    };
    blob.ok_or_else(|| Error::internal(format!("Unknown {} task type: {task:?}", category.name())))
}

/// `Serializer.DeserializeTask`.
pub fn deserialize(category: Category, blob: &DataBlob) -> Result<Task> {
    match category {
        Category::TRANSFER => from_transfer(decode_blob(blob)?),
        Category::TIMER => from_timer(decode_blob(blob)?),
        Category::VISIBILITY => from_visibility(decode_blob(blob)?),
        Category::REPLICATION => from_replication(decode_blob(blob)?),
        Category::ARCHIVAL => from_archival(decode_blob(blob)?),
        Category::OUTBOUND => from_outbound(decode_blob(blob)?),
        _ => Err(Error::internal(format!(
            "Unknown task category: {category}"
        ))),
    }
}

fn unknown(category: &str, task_type: i32) -> Error {
    match TaskType::try_from(task_type) {
        Ok(t) => Error::internal(format!("Unknown {category} task type: {t:?}")),
        Err(_) => Error::internal(format!("Unknown {category} task type: {task_type}")),
    }
}

fn enum_value<T: TryFrom<i32>>(value: i32) -> Result<T> {
    T::try_from(value).map_err(|_| {
        Error::Deserialization(format!(
            "unknown {} value {value}",
            std::any::type_name::<T>()
        ))
    })
}

fn archetype(archetype_id: u32) -> pb::ChasmTaskInfo {
    pb::ChasmTaskInfo {
        archetype_id,
        ..Default::default()
    }
}

fn to_transfer(task: &Task) -> Option<pb::TransferTaskInfo> {
    use TaskKind as K;
    let mut info = pb::TransferTaskInfo {
        namespace_id: task.workflow_key.namespace_id.clone(),
        workflow_id: task.workflow_key.workflow_id.clone(),
        run_id: task.workflow_key.run_id.clone(),
        task_type: task.task_type() as i32,
        task_id: task.task_id,
        visibility_time: Some(to_proto_timestamp(task.visibility_time)),
        ..Default::default()
    };
    match &task.kind {
        K::Workflow {
            task_queue,
            scheduled_event_id,
            version,
            stamp,
        }
        | K::Activity {
            task_queue,
            scheduled_event_id,
            version,
            stamp,
        } => {
            info.task_queue = task_queue.clone();
            info.scheduled_event_id = *scheduled_event_id;
            info.version = *version;
            info.stamp = *stamp;
        }
        K::CancelExecution {
            target,
            initiated_event_id,
            version,
        }
        | K::SignalExecution {
            target,
            initiated_event_id,
            version,
        } => {
            info.target_namespace_id = target.namespace_id.clone();
            info.target_workflow_id = target.workflow_id.clone();
            info.target_run_id = target.run_id.clone();
            info.target_child_workflow_only = target.child_workflow_only;
            info.scheduled_event_id = *initiated_event_id;
            info.version = *version;
        }
        K::StartChildExecution {
            target_namespace_id,
            target_workflow_id,
            initiated_event_id,
            version,
        } => {
            info.target_namespace_id = target_namespace_id.clone();
            info.target_workflow_id = target_workflow_id.clone();
            info.scheduled_event_id = *initiated_event_id;
            info.version = *version;
        }
        K::CloseExecution {
            version,
            skip_parent_verification,
            delete_after_close,
            delete_stage: _,
        } => {
            info.version = *version;
            info.delete_after_close = *delete_after_close;
            info.task_details = Some(TransferDetails::CloseExecutionTaskDetails(
                CloseExecutionTaskDetails {
                    // Read by old servers only.
                    can_skip_visibility_archival: true,
                    skip_parent_verification: *skip_parent_verification,
                },
            ));
        }
        K::ResetWorkflow { version } => info.version = *version,
        K::DeleteExecution { archetype_id, .. } => {
            info.task_details = Some(TransferDetails::ChasmTaskInfo(archetype(*archetype_id)));
        }
        K::ReleaseLimiter { limiters } => {
            info.task_details = Some(TransferDetails::ReleaseLimiterTaskDetails(
                ReleaseLimiterTaskDetails {
                    limiters: limiters.clone(),
                },
            ));
        }
        K::Chasm(chasm) => {
            info.task_details = Some(TransferDetails::ChasmTaskInfo(chasm.info.clone()));
        }
        _ => return None,
    }
    Some(info)
}

fn from_transfer(info: pb::TransferTaskInfo) -> Result<Task> {
    use TaskKind as K;
    let version = info.version;
    let initiated_event_id = info.scheduled_event_id;
    let target = ExternalTarget {
        namespace_id: info.target_namespace_id,
        workflow_id: info.target_workflow_id,
        run_id: info.target_run_id,
        child_workflow_only: info.target_child_workflow_only,
    };
    let chasm_info = match &info.task_details {
        Some(TransferDetails::ChasmTaskInfo(chasm)) => chasm.clone(),
        _ => Default::default(),
    };
    let kind = match TaskType::try_from(info.task_type) {
        Ok(TaskType::TransferWorkflowTask) => K::Workflow {
            task_queue: info.task_queue,
            scheduled_event_id: info.scheduled_event_id,
            version,
            stamp: info.stamp,
        },
        Ok(TaskType::TransferActivityTask) => K::Activity {
            task_queue: info.task_queue,
            scheduled_event_id: info.scheduled_event_id,
            version,
            stamp: info.stamp,
        },
        Ok(TaskType::TransferCancelExecution) => K::CancelExecution {
            target,
            initiated_event_id,
            version,
        },
        Ok(TaskType::TransferSignalExecution) => K::SignalExecution {
            target,
            initiated_event_id,
            version,
        },
        Ok(TaskType::TransferStartChildExecution) => K::StartChildExecution {
            target_namespace_id: target.namespace_id,
            target_workflow_id: target.workflow_id,
            initiated_event_id,
            version,
        },
        Ok(TaskType::TransferCloseExecution) => K::CloseExecution {
            version,
            skip_parent_verification: matches!(
                info.task_details,
                Some(TransferDetails::CloseExecutionTaskDetails(d)) if d.skip_parent_verification
            ),
            delete_after_close: info.delete_after_close,
            delete_stage: DeleteStage::default(),
        },
        Ok(TaskType::TransferResetWorkflow) => K::ResetWorkflow { version },
        Ok(TaskType::TransferDeleteExecution) => K::DeleteExecution {
            archetype_id: chasm_info.archetype_id,
            stage: DeleteStage::default(),
        },
        Ok(TaskType::TransferReleaseLimiter) => K::ReleaseLimiter {
            limiters: match info.task_details {
                Some(TransferDetails::ReleaseLimiterTaskDetails(d)) => d.limiters,
                _ => vec![],
            },
        },
        Ok(TaskType::Chasm) => chasm_task(Category::TRANSFER, String::new(), chasm_info),
        _ => return Err(unknown("transfer", info.task_type)),
    };
    Ok(Task {
        workflow_key: WorkflowKey::new(info.namespace_id, info.workflow_id, info.run_id),
        visibility_time: from_proto_timestamp(info.visibility_time.as_ref()),
        task_id: info.task_id,
        kind,
    })
}

fn chasm_task(category: Category, destination: String, info: pb::ChasmTaskInfo) -> TaskKind {
    TaskKind::Chasm(Box::new(Chasm {
        category,
        destination,
        info,
        outbound_task_group: String::new(),
    }))
}

fn to_timer(task: &Task) -> Option<pb::TimerTaskInfo> {
    use TaskKind as K;
    let mut info = pb::TimerTaskInfo {
        namespace_id: task.workflow_key.namespace_id.clone(),
        workflow_id: task.workflow_key.workflow_id.clone(),
        run_id: task.workflow_key.run_id.clone(),
        task_type: task.task_type() as i32,
        task_id: task.task_id,
        visibility_time: Some(to_proto_timestamp(task.visibility_time)),
        ..Default::default()
    };
    match &task.kind {
        K::WorkflowTaskTimeout(t) => {
            info.timeout_type = t.timeout_type as i32;
            info.version = t.version;
            info.schedule_attempt = t.schedule_attempt;
            info.event_id = t.event_id;
            info.stamp = t.stamp;
        }
        K::WorkflowBackoff {
            version,
            backoff_type,
        } => {
            info.version = *version;
            info.workflow_backoff_type = *backoff_type as i32;
        }
        K::ActivityTimeout {
            timeout_type,
            event_id,
            attempt,
            stamp,
        } => {
            info.timeout_type = *timeout_type as i32;
            info.event_id = *event_id;
            info.schedule_attempt = *attempt;
            info.stamp = *stamp;
        }
        K::ActivityRetry {
            event_id,
            version,
            attempt,
            stamp,
        } => {
            info.event_id = *event_id;
            info.version = *version;
            info.schedule_attempt = *attempt;
            info.stamp = *stamp;
        }
        K::UserTimer { event_id } => info.event_id = *event_id,
        K::WorkflowRunTimeout { version } | K::StateMachineTimer { version } => {
            info.version = *version;
        }
        K::WorkflowExecutionTimeout { first_run_id } => info.first_run_id = first_run_id.clone(),
        K::DeleteHistoryEvent {
            version,
            branch_token,
            archetype_id,
            stage: _,
        } => {
            info.version = *version;
            info.branch_token = branch_token.clone();
            // Read by old servers only.
            info.already_archived = true;
            info.task_details = Some(TimerDetails::ChasmTaskInfo(archetype(*archetype_id)));
        }
        K::TimeSkippingFastForward {
            versioned_transition,
            archetype_id,
        } => {
            info.versioned_transition = *versioned_transition;
            info.task_details = Some(TimerDetails::ChasmTaskInfo(archetype(*archetype_id)));
        }
        K::ChasmPure { archetype_id } => {
            info.task_details = Some(TimerDetails::ChasmTaskInfo(archetype(*archetype_id)));
        }
        K::Chasm(chasm) => {
            info.task_details = Some(TimerDetails::ChasmTaskInfo(chasm.info.clone()));
        }
        _ => return None,
    }
    Some(info)
}

fn from_timer(info: pb::TimerTaskInfo) -> Result<Task> {
    use TaskKind as K;
    let version = info.version;
    let chasm_info = info
        .task_details
        .map(|TimerDetails::ChasmTaskInfo(chasm)| chasm)
        .unwrap_or_default();
    let archetype_id = chasm_info.archetype_id;
    let kind = match TaskType::try_from(info.task_type) {
        Ok(TaskType::WorkflowTaskTimeout) => K::WorkflowTaskTimeout(WorkflowTaskTimeout {
            event_id: info.event_id,
            schedule_attempt: info.schedule_attempt,
            timeout_type: enum_value(info.timeout_type)?,
            version,
            stamp: info.stamp,
            in_memory: false,
            cancel: CancelHandle::default(),
        }),
        Ok(TaskType::WorkflowBackoffTimer) => K::WorkflowBackoff {
            version,
            backoff_type: enum_value(info.workflow_backoff_type)?,
        },
        Ok(TaskType::ActivityTimeout) => K::ActivityTimeout {
            timeout_type: enum_value(info.timeout_type)?,
            event_id: info.event_id,
            attempt: info.schedule_attempt,
            stamp: info.stamp,
        },
        Ok(TaskType::ActivityRetryTimer) => K::ActivityRetry {
            event_id: info.event_id,
            version,
            attempt: info.schedule_attempt,
            stamp: info.stamp,
        },
        Ok(TaskType::UserTimer) => K::UserTimer {
            event_id: info.event_id,
        },
        Ok(TaskType::WorkflowRunTimeout) => K::WorkflowRunTimeout { version },
        Ok(TaskType::WorkflowExecutionTimeout) => {
            return Ok(Task {
                workflow_key: WorkflowKey::new(info.namespace_id, info.workflow_id, ""),
                visibility_time: from_proto_timestamp(info.visibility_time.as_ref()),
                task_id: info.task_id,
                kind: K::WorkflowExecutionTimeout {
                    first_run_id: info.first_run_id,
                },
            });
        }
        Ok(TaskType::DeleteHistoryEvent) => K::DeleteHistoryEvent {
            version,
            branch_token: info.branch_token,
            archetype_id,
            stage: DeleteStage::default(),
        },
        Ok(TaskType::StateMachineTimer) => K::StateMachineTimer { version },
        Ok(TaskType::Chasm) => chasm_task(Category::TIMER, String::new(), chasm_info),
        Ok(TaskType::ChasmPure) => K::ChasmPure { archetype_id },
        Ok(TaskType::TimeskippingTimer) => K::TimeSkippingFastForward {
            versioned_transition: info.versioned_transition,
            archetype_id,
        },
        _ => return Err(unknown("timer", info.task_type)),
    };
    Ok(Task {
        workflow_key: WorkflowKey::new(info.namespace_id, info.workflow_id, info.run_id),
        visibility_time: from_proto_timestamp(info.visibility_time.as_ref()),
        task_id: info.task_id,
        kind,
    })
}

fn to_visibility(task: &Task) -> Option<pb::VisibilityTaskInfo> {
    use TaskKind as K;
    let mut info = pb::VisibilityTaskInfo {
        namespace_id: task.workflow_key.namespace_id.clone(),
        workflow_id: task.workflow_key.workflow_id.clone(),
        run_id: task.workflow_key.run_id.clone(),
        task_type: task.task_type() as i32,
        task_id: task.task_id,
        visibility_time: Some(to_proto_timestamp(task.visibility_time)),
        ..Default::default()
    };
    match &task.kind {
        K::StartVisibility { version } | K::CloseVisibility { version } => info.version = *version,
        K::UpsertVisibility => {}
        K::DeleteVisibility {
            archetype_id,
            close_execution_visibility_task_id,
            close_time,
            start_time,
            create_time,
            is_retention_delete,
        } => {
            info.close_visibility_task_id = *close_execution_visibility_task_id;
            info.close_time = Some(to_proto_timestamp(*close_time));
            info.start_time = Some(to_proto_timestamp(*start_time));
            info.create_time = Some(to_proto_timestamp(*create_time));
            info.is_retention_delete = *is_retention_delete;
            info.task_details = Some(VisibilityDetails::ChasmTaskInfo(archetype(*archetype_id)));
        }
        K::Chasm(chasm) => {
            info.task_details = Some(VisibilityDetails::ChasmTaskInfo(chasm.info.clone()));
        }
        _ => return None,
    }
    Some(info)
}

fn from_visibility(info: pb::VisibilityTaskInfo) -> Result<Task> {
    use TaskKind as K;
    let version = info.version;
    let chasm_info = info
        .task_details
        .map(|VisibilityDetails::ChasmTaskInfo(chasm)| chasm)
        .unwrap_or_default();
    let kind = match TaskType::try_from(info.task_type) {
        Ok(TaskType::VisibilityStartExecution) => K::StartVisibility { version },
        Ok(TaskType::VisibilityUpsertExecution) => K::UpsertVisibility,
        Ok(TaskType::VisibilityCloseExecution) => K::CloseVisibility { version },
        Ok(TaskType::VisibilityDeleteExecution) => K::DeleteVisibility {
            archetype_id: chasm_info.archetype_id,
            close_execution_visibility_task_id: info.close_visibility_task_id,
            close_time: from_proto_timestamp(info.close_time.as_ref()),
            start_time: from_proto_timestamp(info.start_time.as_ref()),
            create_time: time_value(info.create_time.as_ref()),
            is_retention_delete: info.is_retention_delete,
        },
        Ok(TaskType::Chasm) => chasm_task(Category::VISIBILITY, String::new(), chasm_info),
        _ => return Err(unknown("visibility", info.task_type)),
    };
    Ok(Task {
        workflow_key: WorkflowKey::new(info.namespace_id, info.workflow_id, info.run_id),
        visibility_time: from_proto_timestamp(info.visibility_time.as_ref()),
        task_id: info.task_id,
        kind,
    })
}

/// `Serializer.SerializeReplicationTask`. `None` if this is not a replication task.
pub fn to_replication(task: &Task) -> Result<Option<pb::ReplicationTaskInfo>> {
    use TaskKind as K;
    let mut info = pb::ReplicationTaskInfo {
        namespace_id: task.workflow_key.namespace_id.clone(),
        workflow_id: task.workflow_key.workflow_id.clone(),
        run_id: task.workflow_key.run_id.clone(),
        task_type: task.task_type() as i32,
        task_id: task.task_id,
        visibility_time: Some(to_proto_timestamp(task.visibility_time)),
        ..Default::default()
    };
    match &task.kind {
        K::SyncActivity {
            version,
            scheduled_event_id,
            priority,
            target_clusters,
        } => {
            info.version = *version;
            info.scheduled_event_id = *scheduled_event_id;
            info.priority = *priority as i32;
            info.target_clusters = target_clusters.clone();
        }
        K::HistoryReplication(t) => {
            info.version = t.version;
            info.first_event_id = t.first_event_id;
            info.next_event_id = t.next_event_id;
            info.branch_token = t.branch_token.clone();
            info.new_run_branch_token = t.new_run_branch_token.clone();
            info.new_run_id = t.new_run_id.clone();
            info.priority = t.priority as i32;
            info.target_clusters = t.target_clusters.clone();
        }
        K::SyncWorkflowState {
            version,
            priority,
            target_clusters,
            is_force_replication,
        } => {
            info.version = *version;
            info.priority = *priority as i32;
            info.target_clusters = target_clusters.clone();
            info.is_force_replication = *is_force_replication;
        }
        K::SyncHsm {
            priority,
            target_clusters,
        } => {
            info.priority = *priority as i32;
            info.target_clusters = target_clusters.clone();
        }
        K::SyncVersionedTransition(t) => {
            info.archetype_id = t.archetype_id;
            info.priority = t.priority as i32;
            info.versioned_transition = t.versioned_transition;
            info.first_event_id = t.first_event_id;
            info.version = t.first_event_version;
            info.next_event_id = t.next_event_id;
            info.new_run_id = t.new_run_id.clone();
            info.last_version_history_item = t.last_version_history_item;
            info.current_version_history = t.current_version_history.clone();
            info.is_first_task = t.is_first_task;
            info.target_clusters = t.target_clusters.clone();
            info.is_force_replication = t.is_force_replication;
            for equivalent in &t.task_equivalents {
                let equivalent = to_replication(equivalent)?.ok_or_else(|| {
                    Error::internal(format!("Unknown repication task type: {equivalent:?}"))
                })?;
                info.task_equivalents.push(equivalent);
            }
        }
        K::DeleteExecutionReplication {
            archetype_id,
            version,
        } => {
            info.archetype_id = *archetype_id;
            info.version = *version;
        }
        _ => return Ok(None),
    }
    Ok(Some(info))
}

/// `Serializer.DeserializeReplicationTask`.
pub fn from_replication(info: pb::ReplicationTaskInfo) -> Result<Task> {
    use TaskKind as K;
    let version = info.version;
    let priority = enum_value(info.priority)?;
    let target_clusters = info.target_clusters;
    let kind = match TaskType::try_from(info.task_type) {
        Ok(TaskType::ReplicationSyncActivity) => K::SyncActivity {
            version,
            scheduled_event_id: info.scheduled_event_id,
            priority,
            target_clusters,
        },
        Ok(TaskType::ReplicationHistory) => K::HistoryReplication(HistoryReplication {
            first_event_id: info.first_event_id,
            next_event_id: info.next_event_id,
            version,
            new_run_id: info.new_run_id,
            priority,
            target_clusters,
            branch_token: info.branch_token,
            new_run_branch_token: info.new_run_branch_token,
        }),
        Ok(TaskType::ReplicationSyncWorkflowState) => K::SyncWorkflowState {
            version,
            priority,
            target_clusters,
            is_force_replication: info.is_force_replication,
        },
        Ok(TaskType::ReplicationSyncHsm) => K::SyncHsm {
            priority,
            target_clusters,
        },
        Ok(TaskType::ReplicationSyncVersionedTransition) => {
            K::SyncVersionedTransition(Box::new(SyncVersionedTransition {
                archetype_id: info.archetype_id,
                priority,
                target_clusters,
                versioned_transition: info.versioned_transition,
                first_event_version: version,
                first_event_id: info.first_event_id,
                next_event_id: info.next_event_id,
                last_version_history_item: info.last_version_history_item,
                current_version_history: info.current_version_history,
                new_run_id: info.new_run_id,
                is_first_task: info.is_first_task,
                is_force_replication: info.is_force_replication,
                task_equivalents: info
                    .task_equivalents
                    .into_iter()
                    .map(from_replication)
                    .collect::<Result<_>>()?,
            }))
        }
        Ok(TaskType::ReplicationDeleteExecution) => K::DeleteExecutionReplication {
            archetype_id: info.archetype_id,
            version,
        },
        _ => return Err(unknown("replication", info.task_type)),
    };
    Ok(Task {
        workflow_key: WorkflowKey::new(info.namespace_id, info.workflow_id, info.run_id),
        visibility_time: from_proto_timestamp(info.visibility_time.as_ref()),
        task_id: info.task_id,
        kind,
    })
}

fn to_archival(task: &Task) -> Option<pb::ArchivalTaskInfo> {
    let TaskKind::ArchiveExecution { version } = task.kind else {
        return None;
    };
    Some(pb::ArchivalTaskInfo {
        namespace_id: task.workflow_key.namespace_id.clone(),
        workflow_id: task.workflow_key.workflow_id.clone(),
        run_id: task.workflow_key.run_id.clone(),
        task_type: task.task_type() as i32,
        task_id: task.task_id,
        version,
        visibility_time: Some(to_proto_timestamp(task.visibility_time)),
    })
}

fn from_archival(info: pb::ArchivalTaskInfo) -> Result<Task> {
    if TaskType::try_from(info.task_type) != Ok(TaskType::ArchivalArchiveExecution) {
        return Err(unknown("archival", info.task_type));
    }
    Ok(Task {
        workflow_key: WorkflowKey::new(info.namespace_id, info.workflow_id, info.run_id),
        visibility_time: from_proto_timestamp(info.visibility_time.as_ref()),
        task_id: info.task_id,
        kind: TaskKind::ArchiveExecution {
            version: info.version,
        },
    })
}

fn to_outbound(task: &Task) -> Option<pb::OutboundTaskInfo> {
    let (destination, details) = match &task.kind {
        TaskKind::StateMachineOutbound { info, destination } => {
            (destination, OutboundDetails::StateMachineInfo(info.clone()))
        }
        TaskKind::Chasm(chasm) => (
            &chasm.destination,
            OutboundDetails::ChasmTaskInfo(chasm.info.clone()),
        ),
        TaskKind::WorkerCommands {
            commands,
            control_task_queue,
        } => (
            control_task_queue,
            OutboundDetails::WorkerCommandsTask(pb::WorkerCommandsTask {
                commands: commands.clone(),
            }),
        ),
        _ => return None,
    };
    Some(pb::OutboundTaskInfo {
        namespace_id: task.workflow_key.namespace_id.clone(),
        workflow_id: task.workflow_key.workflow_id.clone(),
        run_id: task.workflow_key.run_id.clone(),
        task_type: task.task_type() as i32,
        task_id: task.task_id,
        visibility_time: Some(to_proto_timestamp(task.visibility_time)),
        destination: destination.clone(),
        task_details: Some(details),
    })
}

fn from_outbound(info: pb::OutboundTaskInfo) -> Result<Task> {
    let destination = info.destination;
    let kind = match (TaskType::try_from(info.task_type), info.task_details) {
        (Ok(TaskType::StateMachineOutbound), details) => TaskKind::StateMachineOutbound {
            info: match details {
                Some(OutboundDetails::StateMachineInfo(info)) => info,
                _ => Default::default(),
            },
            destination,
        },
        (Ok(TaskType::Chasm), details) => {
            let info = match details {
                Some(OutboundDetails::ChasmTaskInfo(info)) => info,
                _ => Default::default(),
            };
            chasm_task(Category::OUTBOUND, destination, info)
        }
        (Ok(TaskType::WorkerCommands), details) => TaskKind::WorkerCommands {
            commands: match details {
                Some(OutboundDetails::WorkerCommandsTask(task)) => task.commands,
                _ => vec![],
            },
            control_task_queue: destination,
        },
        _ => return Err(unknown("outbound", info.task_type)),
    };
    Ok(Task {
        workflow_key: WorkflowKey::new(info.namespace_id, info.workflow_id, info.run_id),
        visibility_time: from_proto_timestamp(info.visibility_time.as_ref()),
        task_id: info.task_id,
        kind,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::time::{EPOCH, ZERO};
    use bytes::Bytes;
    use temporal_proto::temporal::api::enums::v1::TimeoutType;
    use temporal_proto::temporal::server::api::enums::v1::{TaskPriority, WorkflowBackoffType};
    use temporal_proto::temporal::server::api::history::v1::{VersionHistory, VersionHistoryItem};

    fn task(kind: TaskKind) -> Task {
        Task {
            workflow_key: WorkflowKey::new("namespace", "workflow", "run"),
            visibility_time: chrono::DateTime::from_timestamp(1_700_000_000, 123_456_789)
                .expect("valid time"),
            task_id: 42,
            kind,
        }
    }

    fn round_trip(task: Task) {
        let blob = serialize(&task).expect("serializable");
        assert_eq!(deserialize(task.category(), &blob), Ok(task));
    }

    #[test]
    fn transfer() {
        let target = ExternalTarget {
            namespace_id: "target namespace".into(),
            workflow_id: "target workflow".into(),
            run_id: "target run".into(),
            child_workflow_only: true,
        };
        for kind in [
            TaskKind::Workflow {
                task_queue: "queue".into(),
                scheduled_event_id: 3,
                version: 7,
                stamp: 2,
            },
            TaskKind::Activity {
                task_queue: "queue".into(),
                scheduled_event_id: 3,
                version: 7,
                stamp: 2,
            },
            TaskKind::CancelExecution {
                target: target.clone(),
                initiated_event_id: 5,
                version: 7,
            },
            TaskKind::SignalExecution {
                target,
                initiated_event_id: 5,
                version: 7,
            },
            TaskKind::StartChildExecution {
                target_namespace_id: "target namespace".into(),
                target_workflow_id: "target workflow".into(),
                initiated_event_id: 5,
                version: 7,
            },
            TaskKind::CloseExecution {
                version: 7,
                skip_parent_verification: true,
                delete_after_close: true,
                delete_stage: DeleteStage::default(),
            },
            TaskKind::ResetWorkflow { version: 7 },
            TaskKind::DeleteExecution {
                archetype_id: 9,
                stage: DeleteStage::default(),
            },
            TaskKind::ReleaseLimiter {
                limiters: vec![Default::default()],
            },
            chasm_task(Category::TRANSFER, String::new(), archetype(9)),
        ] {
            round_trip(task(kind));
        }
    }

    #[test]
    fn timer() {
        for kind in [
            TaskKind::WorkflowTaskTimeout(WorkflowTaskTimeout {
                event_id: 3,
                schedule_attempt: 2,
                timeout_type: TimeoutType::StartToClose,
                version: 7,
                stamp: 1,
                in_memory: false,
                cancel: CancelHandle::default(),
            }),
            TaskKind::WorkflowBackoff {
                version: 7,
                backoff_type: WorkflowBackoffType::Cron,
            },
            TaskKind::ActivityTimeout {
                timeout_type: TimeoutType::Heartbeat,
                event_id: 3,
                attempt: 4,
                stamp: 5,
            },
            TaskKind::ActivityRetry {
                event_id: 3,
                version: 7,
                attempt: 4,
                stamp: 5,
            },
            TaskKind::UserTimer { event_id: 3 },
            TaskKind::WorkflowRunTimeout { version: 7 },
            TaskKind::DeleteHistoryEvent {
                version: 7,
                branch_token: Bytes::from_static(b"branch"),
                archetype_id: 9,
                stage: DeleteStage::default(),
            },
            TaskKind::StateMachineTimer { version: 7 },
            TaskKind::TimeSkippingFastForward {
                versioned_transition: Some(Default::default()),
                archetype_id: 9,
            },
            TaskKind::ChasmPure { archetype_id: 9 },
            chasm_task(Category::TIMER, String::new(), archetype(9)),
        ] {
            round_trip(task(kind));
        }
        let mut chain = task(TaskKind::WorkflowExecutionTimeout {
            first_run_id: "first".into(),
        });
        chain.workflow_key.run_id.clear();
        round_trip(chain);
    }

    #[test]
    fn visibility_archival_outbound() {
        for kind in [
            TaskKind::StartVisibility { version: 7 },
            TaskKind::UpsertVisibility,
            TaskKind::CloseVisibility { version: 7 },
            TaskKind::DeleteVisibility {
                archetype_id: 9,
                close_execution_visibility_task_id: 11,
                close_time: EPOCH,
                start_time: EPOCH,
                create_time: ZERO,
                is_retention_delete: true,
            },
            chasm_task(Category::VISIBILITY, String::new(), archetype(9)),
            TaskKind::ArchiveExecution { version: 7 },
            TaskKind::StateMachineOutbound {
                info: Default::default(),
                destination: "endpoint".into(),
            },
            chasm_task(Category::OUTBOUND, "endpoint".into(), archetype(9)),
            TaskKind::WorkerCommands {
                commands: vec![Default::default()],
                control_task_queue: "control".into(),
            },
        ] {
            round_trip(task(kind));
        }
    }

    #[test]
    fn replication() {
        let history = task(TaskKind::HistoryReplication(HistoryReplication {
            first_event_id: 1,
            next_event_id: 4,
            version: 7,
            new_run_id: "new run".into(),
            priority: TaskPriority::Low,
            target_clusters: vec!["b".into()],
            branch_token: Bytes::from_static(b"branch"),
            new_run_branch_token: Bytes::from_static(b"new branch"),
        }));
        round_trip(history.clone());
        for kind in [
            TaskKind::SyncActivity {
                version: 7,
                scheduled_event_id: 3,
                priority: TaskPriority::High,
                target_clusters: vec![],
            },
            TaskKind::SyncWorkflowState {
                version: 7,
                priority: TaskPriority::Low,
                target_clusters: vec!["b".into()],
                is_force_replication: true,
            },
            TaskKind::SyncHsm {
                priority: TaskPriority::Unspecified,
                target_clusters: vec![],
            },
            TaskKind::DeleteExecutionReplication {
                archetype_id: 9,
                version: 7,
            },
            TaskKind::SyncVersionedTransition(Box::new(SyncVersionedTransition {
                archetype_id: 9,
                priority: TaskPriority::High,
                target_clusters: vec!["b".into()],
                versioned_transition: Some(Default::default()),
                first_event_version: 7,
                first_event_id: 1,
                next_event_id: 4,
                last_version_history_item: Some(VersionHistoryItem {
                    event_id: 3,
                    version: 7,
                }),
                current_version_history: Some(VersionHistory::default()),
                new_run_id: "new run".into(),
                is_first_task: true,
                is_force_replication: true,
                task_equivalents: vec![history],
            })),
        ] {
            round_trip(task(kind));
        }
    }

    #[test]
    fn rejects_what_cannot_be_persisted() {
        let memory = task(TaskKind::ChasmMemoryTimer {
            version: 0,
            archetype_id: 9,
            cancel: CancelHandle::default(),
        });
        assert_eq!(
            serialize(&memory),
            Err(Error::internal(
                "Unknown task category: memory-timer(id:6, type:Scheduled)".into()
            ))
        );
        let fake = task(TaskKind::Fake {
            version: 0,
            category: Category::TIMER,
        });
        assert!(serialize(&fake).is_err());

        let blob = serialize(&task(TaskKind::UserTimer { event_id: 3 })).expect("serializable");
        assert!(deserialize(Category::TRANSFER, &blob).is_err());
        let json = DataBlob {
            encoding_type: EncodingType::Json as i32,
            data: Bytes::new(),
        };
        assert!(matches!(
            deserialize(Category::TRANSFER, &json),
            Err(Error::NotPorted(_))
        ));
    }
}
