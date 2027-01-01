//! Descriptions and settings of task queues.

use std::{collections::BTreeMap, sync::Arc};

use temporal_common::{error::ServiceError, go::strconv, tqid};
use temporal_dynamicconfig::{Collection, Global, Property, TaskQueue as ByTaskQueue, keys};
use temporal_proto::temporal::{
    api::{
        enums::v1::{DescribeTaskQueueMode, TaskQueueKind, TaskQueueType},
        workflowservice::v1::{update_task_queue_config_request::RateLimitUpdate, *},
    },
    server::api::matchingservice::v1 as matching,
};
use temporal_validation::priorities;
use tonic::Status;

use super::{Context, WorkflowHandler};
use crate::errors;

const MAX_REASON_LENGTH: i64 = 1000;

pub(super) struct Settings {
    max_reachability_build_ids: Property<i64, Global>,
    max_fairness_overrides: Property<i64, ByTaskQueue>,
}

impl Settings {
    pub(super) fn new(config: &Arc<Collection>) -> Self {
        Self {
            max_reachability_build_ids: keys::REACHABILITY_QUERY_BUILD_ID_LIMIT.get(config),
            max_fairness_overrides: keys::MATCHING_MAX_FAIRNESS_KEY_WEIGHT_OVERRIDES.get(config),
        }
    }
}

fn length(count: usize) -> i64 {
    i64::try_from(count).unwrap_or(i64::MAX)
}

fn validate_length(field: &str, value: &str, max: i64) -> Result<(), ServiceError> {
    if length(value.len()) > max {
        return Err(ServiceError::invalid_argument(format!(
            "{field} field too long (max {max} characters)."
        )));
    }
    Ok(())
}

/// `validateRateLimit`
fn validate_rate_limit(update: Option<&RateLimitUpdate>, label: &str) -> Result<(), ServiceError> {
    let Some(update) = update else {
        return Ok(());
    };
    let Some(limit) = &update.rate_limit else {
        return Ok(());
    };
    if limit.requests_per_second < 0.0 {
        return Err(ServiceError::invalid_argument(format!(
            "RequestsPerSecond for {label} rate limit must be non-negative."
        )));
    }
    validate_length(
        &format!("{label}.Reason"),
        &update.reason,
        MAX_REASON_LENGTH,
    )
}

/// `validateFairnessWeightUpdate`
fn validate_fairness_weights(
    set: &BTreeMap<String, f32>,
    unset: &[String],
    max: i64,
) -> Result<(), ServiceError> {
    let total = length(set.len() + unset.len());
    if total > max {
        return Err(ServiceError::invalid_argument(format!(
            "too many fairness weight overrides in request: got {total}, maximum {max}"
        )));
    }
    let validate_key = |key: &str| {
        if key.is_empty() {
            return Err(errors::fairness_key_empty());
        }
        priorities::validate_fairness_key(key)
    };
    for (key, weight) in set {
        validate_key(key)?;
        priorities::validate_fairness_weight(*weight).map_err(|error| {
            ServiceError::invalid_argument(format!(
                "invalid fairness weight weight for key {}: {}",
                strconv::quote(key),
                error.message()
            ))
        })?;
    }
    for key in unset {
        validate_key(key)?;
    }
    if let Some(key) = unset.iter().find(|key| set.contains_key(*key)) {
        return Err(ServiceError::invalid_argument(format!(
            "fairness weight override key {} present in both set and unset lists",
            strconv::quote(key)
        )));
    }
    Ok(())
}

impl WorkflowHandler {
    #[allow(deprecated)]
    pub(super) async fn describe_task_queue(
        &self,
        context: Context,
        mut request: DescribeTaskQueueRequest,
    ) -> Result<DescribeTaskQueueResponse, Status> {
        let namespace_id = self.namespace_id(&request.namespace).await?;
        let max_length = self.limits.max_id_length.get();
        // Prost getters map unknown wire values to zero. Only an explicit zero
        // selects legacy partition validation or defaults the queue type.
        if request.api_mode == DescribeTaskQueueMode::Unspecified as i32 {
            tqid::normalize_and_validate_partition(request.task_queue.as_mut(), "", max_length)?;
        } else {
            tqid::normalize_and_validate(request.task_queue.as_mut(), "", max_length)?;
        }
        let enhanced = request.api_mode == DescribeTaskQueueMode::Enhanced as i32;
        if enhanced || request.task_queue_type == TaskQueueType::Unspecified as i32 {
            request.set_task_queue_type(TaskQueueType::Workflow);
        }
        if request.task_queue_types.is_empty() {
            let types = [TaskQueueType::Workflow, TaskQueueType::Activity];
            request.task_queue_types = types.map(i32::from).into();
        }
        if request.report_task_reachability {
            let max = self.task_queues.max_reachability_build_ids.get();
            let versions = request.versions.as_ref();
            if versions.is_some_and(|versions| length(versions.build_ids.len()) > max) {
                return Err(ServiceError::invalid_argument(format!(
                    "Too many build ids queried at once with ReportTaskReachability==true, limit: {max}"
                ))
                .into());
            }
        }
        if enhanced && let Some(queue) = &request.task_queue {
            if queue.kind() == TaskQueueKind::Sticky {
                return Err(errors::enhanced_describe_of_sticky_queue().into());
            }
            let partition =
                tqid::Partition::from_proto(queue, &namespace_id, TaskQueueType::Workflow.into())
                    .map_err(|_| errors::invalid_task_queue_partition())?;
            if !partition.is_root() {
                return Err(errors::enhanced_describe_of_partition().into());
            }
        }
        let request = matching::DescribeTaskQueueRequest {
            namespace_id,
            desc_request: Some(request),
            ..Default::default()
        };
        let response = self
            .matching
            .describe_task_queue(context.call(request))
            .await?;
        // Go also reads the answers of servers before 1.24, which used other fields.
        Ok(response.into_inner().desc_response.unwrap_or_default())
    }

    pub(super) async fn list_task_queue_partitions(
        &self,
        context: Context,
        mut request: ListTaskQueuePartitionsRequest,
    ) -> Result<ListTaskQueuePartitionsResponse, Status> {
        let max_length = self.limits.max_id_length.get();
        tqid::normalize_and_validate(request.task_queue.as_mut(), "", max_length)?;
        let request = matching::ListTaskQueuePartitionsRequest {
            namespace_id: self.namespace_id(&request.namespace).await?,
            namespace: request.namespace,
            task_queue: request.task_queue,
        };
        let response = self
            .matching
            .list_task_queue_partitions(context.call(request))
            .await?
            .into_inner();
        Ok(ListTaskQueuePartitionsResponse {
            activity_task_queue_partitions: response.activity_task_queue_partitions,
            workflow_task_queue_partitions: response.workflow_task_queue_partitions,
        })
    }

    pub(super) async fn update_task_queue_config(
        &self,
        context: Context,
        request: UpdateTaskQueueConfigRequest,
    ) -> Result<UpdateTaskQueueConfigResponse, Status> {
        let namespace_id = self.namespace_id(&request.namespace).await?;
        let kind = request.task_queue_type();
        for (update, label, message) in [
            (
                &request.update_queue_rate_limit,
                "UpdateQueueRateLimit",
                "Setting rate limit on workflow task queues is not allowed.",
            ),
            (
                &request.update_fairness_key_rate_limit_default,
                "UpdateFairnessKeyRateLimitDefault",
                "Setting fairness key rate limit on workflow task queues is not allowed.",
            ),
        ] {
            let update = update.as_ref();
            let has_limit = update.is_some_and(|update| update.rate_limit.is_some());
            if has_limit && kind == TaskQueueType::Workflow {
                return Err(ServiceError::invalid_argument(message).into());
            }
            validate_rate_limit(update, label)?;
        }
        validate_length(
            "Identity",
            &request.identity,
            self.limits.max_id_length.get(),
        )?;
        let max = &self.task_queues.max_fairness_overrides;
        validate_fairness_weights(
            &request.set_fairness_weight_overrides,
            &request.unset_fairness_weight_overrides,
            max.value((
                request.namespace.as_str(),
                request.task_queue.as_str(),
                kind,
            )),
        )?;
        let request = matching::UpdateTaskQueueConfigRequest {
            namespace_id,
            update_taskqueue_config: Some(request),
        };
        let response = self
            .matching
            .update_task_queue_config(context.call(request))
            .await?;
        Ok(UpdateTaskQueueConfigResponse {
            config: response.into_inner().updated_taskqueue_config,
        })
    }
}
