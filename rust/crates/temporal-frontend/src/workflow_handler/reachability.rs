//! Whether workers with a build ID may still get tasks (`task_reachability.go`).

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

use chrono::Utc;
use futures_util::future::try_join_all;
use temporal_common::{
    clock::hybrid,
    error::{ErrorKind, ServiceError},
    go::Duration,
};
use temporal_dynamicconfig::{Collection, Global, Property, keys};
use temporal_persistence_visibility_manager::CountWorkflowExecutionsRequest;
use temporal_proto::temporal::{
    api::{
        enums::v1::{TaskQueueType, TaskReachability},
        taskqueue::v1::{BuildIdReachability, TaskQueueReachability},
        workflowservice::v1::*,
    },
    server::api::{
        clock::v1::HybridLogicalClock,
        matchingservice::v1 as matching,
        persistence::v1::{VersioningData, build_id::State},
    },
};
use temporal_searchattribute::sadefs;
use temporal_sqlparser::Literal;
use temporal_worker_versioning::{search_attributes, version::find_build_id};
use tokio::sync::OnceCell;
use tonic::Status;

use super::{Context, WorkflowHandler};
use crate::errors;

pub(super) struct Settings {
    max_build_ids: Property<i64, Global>,
    max_task_queues: Property<i64, Global>,
    /// How long it may take until all know that a set is no longer the default.
    propagation: Property<Duration, Global>,
}

impl Settings {
    pub(super) fn new(config: &Arc<Collection>) -> Self {
        Self {
            max_build_ids: keys::REACHABILITY_QUERY_BUILD_ID_LIMIT.get(config),
            max_task_queues: keys::REACHABILITY_TASK_QUEUE_SCAN_LIMIT.get(config),
            propagation: keys::REACHABILITY_QUERY_SET_DURATION_SINCE_DEFAULT.get(config),
        }
    }

    fn is_recent(&self, clock: Option<&HybridLogicalClock>) -> bool {
        let age = Utc::now() - hybrid::utc(clock);
        // Saturates as in Go.
        let nanos = age.num_nanoseconds().unwrap_or(i64::MAX);
        nanos < self.propagation.get().0
    }
}

/// One request for the build IDs of some task queues.
struct Query<'a> {
    handler: &'a WorkflowHandler,
    context: &'a Context,
    namespace: &'a str,
    namespace_id: &'a str,
    reachability: i32,
    /// By task queue, each fetched only once.
    versions: Mutex<HashMap<String, Arc<OnceCell<VersioningData>>>>,
}

impl Query<'_> {
    async fn versions(&self, task_queue: &str) -> Result<Arc<OnceCell<VersioningData>>, Status> {
        let cell = {
            let mut versions = self.versions.lock().unwrap_or_else(|e| e.into_inner());
            versions.entry(task_queue.into()).or_default().clone()
        };
        let fetch = || async {
            let request = matching::GetTaskQueueUserDataRequest {
                namespace_id: self.namespace_id.into(),
                task_queue: task_queue.into(),
                task_queue_type: TaskQueueType::Workflow.into(),
                ..Default::default()
            };
            let request = self.context.call(request);
            let response = self.handler.matching.get_task_queue_user_data(request);
            let data = response.await?.into_inner().user_data;
            let versions = data.and_then(|d| d.data?.versioning_data);
            Ok::<_, Status>(versions.unwrap_or_default())
        };
        cell.get_or_try_init(fetch).await?;
        Ok(cell)
    }

    async fn build_id(
        &self,
        build_id: &str,
        task_queues: &[String],
    ) -> Result<BuildIdReachability, Status> {
        let mut task_queues = task_queues.to_vec();
        if task_queues.is_empty() {
            let request = matching::GetBuildIdTaskQueueMappingRequest {
                namespace_id: self.namespace_id.into(),
                build_id: build_id.into(),
            };
            let request = self.context.call(request);
            let response = self
                .handler
                .matching
                .get_build_id_task_queue_mapping(request);
            task_queues = response.await?.into_inner().task_queues;
        }
        let max = self.handler.reachability.max_task_queues.get();
        let max = usize::try_from(max).unwrap_or(0).min(task_queues.len());
        let (queried, skipped) = task_queues.split_at(max);
        let queried = queried.iter().map(|queue| self.task_queue(build_id, queue));
        let mut task_queue_reachability = try_join_all(queried).await?;
        let skipped = skipped.iter().map(|queue| TaskQueueReachability {
            task_queue: queue.clone(),
            reachability: vec![TaskReachability::Unspecified.into()],
        });
        task_queue_reachability.extend(skipped);
        Ok(BuildIdReachability {
            build_id: build_id.into(),
            task_queue_reachability,
        })
    }

    async fn task_queue(
        &self,
        build_id: &str,
        task_queue: &str,
    ) -> Result<TaskQueueReachability, Status> {
        let versions = self.versions(task_queue).await?;
        let no_versions = VersioningData::default();
        let versions = versions.get().unwrap_or(&no_versions);
        let settings = &self.handler.reachability;
        let sets = &versions.version_sets;
        let field = sadefs::BUILD_IDS;
        let mut result = TaskQueueReachability {
            task_queue: task_queue.into(),
            reachability: Vec::new(),
        };

        let (is_default, for_new_workflows, mut filter) = if build_id.is_empty() {
            // Go would panic if a set had no time.
            let versioned_since = sets
                .iter()
                .filter_map(|set| set.became_default_timestamp.as_ref())
                .min_by(|a, b| hybrid::compare(a, b));
            let for_new_workflows = sets.is_empty() || settings.is_recent(versioned_since);
            let filter = format!("{field} = \"{}\"", search_attributes::UNVERSIONED);
            (sets.is_empty(), for_new_workflows, filter)
        } else {
            let Some((set_index, index)) = find_build_id(versions, build_id) else {
                return Ok(result);
            };
            let set = &sets[set_index];
            let is_default_in_set = index == set.build_ids.len() - 1;
            if set.build_ids[index].state() == State::Deleted || !is_default_in_set {
                return Ok(result);
            }
            let is_default = set_index == sets.len() - 1;
            let for_new_workflows =
                is_default || settings.is_recent(set.became_default_timestamp.as_ref());
            let active = set
                .build_ids
                .iter()
                .filter(|id| id.state() == State::Active);
            let ids: Vec<_> = active
                .map(|id| Literal::Str(search_attributes::versioned(&id.id)).to_string())
                .collect();
            let filter = format!("{field} IN ({})", ids.join(","));
            (is_default, for_new_workflows, filter)
        };
        if for_new_workflows {
            let new = TaskReachability::NewWorkflows.into();
            result.reachability.push(new);
        }
        // Workflows that no worker has seen yet have no build ID.
        if is_default && self.reachability != TaskReachability::ClosedWorkflows as i32 {
            filter = format!("({field} IS NULL OR {filter})");
        }
        let existing = self.existing_workflows(task_queue, &filter).await?;
        result.reachability.extend(existing);
        Ok(result)
    }

    /// The kind of reachability asked for, if there are such workflows.
    async fn existing_workflows(
        &self,
        task_queue: &str,
        build_ids: &str,
    ) -> Result<Option<i32>, ServiceError> {
        let mut kind = self.reachability;
        let status = match TaskReachability::try_from(kind) {
            Ok(TaskReachability::OpenWorkflows) => {
                format!(" AND {} = \"Running\"", sadefs::EXECUTION_STATUS)
            }
            Ok(TaskReachability::ClosedWorkflows) => {
                format!(" AND {} != \"Running\"", sadefs::EXECUTION_STATUS)
            }
            Ok(TaskReachability::Unspecified | TaskReachability::ExistingWorkflows) => {
                kind = TaskReachability::ExistingWorkflows.into();
                String::new()
            }
            Ok(TaskReachability::NewWorkflows) => return Ok(None),
            Err(_) => {
                return Err(ServiceError::invalid_argument(format!(
                    "Unsupported reachability type: {kind}"
                )));
            }
        };
        let queue = Literal::Str(task_queue.into());
        let field = sadefs::TASK_QUEUE;
        let request = CountWorkflowExecutionsRequest {
            namespace_id: self.namespace_id.into(),
            namespace: self.namespace.into(),
            query: format!("{field} = {queue} AND {build_ids}{status}"),
        };
        let visibility = &self.handler.stores.visibility;
        let count = visibility.count_workflow_executions(&request).await?.count;
        Ok((count != 0).then_some(kind))
    }
}

impl WorkflowHandler {
    pub(super) async fn get_worker_task_reachability(
        &self,
        context: Context,
        request: GetWorkerTaskReachabilityRequest,
    ) -> Result<GetWorkerTaskReachabilityResponse, Status> {
        self.build_ids
            .check_sets(&request.namespace)
            .map_err(|_| errors::worker_versioning_rules_not_allowed())?;
        let invalid = |message: &str| Err(ServiceError::invalid_argument(message).into());
        let ids = &request.build_ids;
        if ids.is_empty() {
            return invalid(
                "Must query at least one build ID (or empty string for unversioned worker)",
            );
        }
        let max = self.reachability.max_build_ids.get();
        if i64::try_from(ids.len()).unwrap_or(i64::MAX) > max {
            return invalid(&format!("Too many build ids queried at once, limit: {max}"));
        }
        if ids.iter().any(|id| self.build_ids.is_too_long(id)) {
            return Err(errors::build_id_too_long().into());
        }
        if ids.iter().any(String::is_empty) && request.task_queues.is_empty() {
            return invalid(
                "Cannot get reachability of an unversioned worker without specifying at least one task queue (empty build ID is interpereted as unversioned)",
            );
        }
        for queue in &request.task_queues {
            self.validate_task_queue_name(queue)?;
        }
        let namespace_id = self.namespace_id(&request.namespace).await?;
        let query = Query {
            handler: self,
            context: &context,
            namespace: &request.namespace,
            namespace_id: &namespace_id,
            reachability: request.reachability,
            versions: Mutex::default(),
        };
        let results = ids
            .iter()
            .map(|id| query.build_id(id, &request.task_queues));
        match try_join_all(results).await {
            Ok(build_id_reachability) => Ok(GetWorkerTaskReachabilityResponse {
                build_id_reachability,
            }),
            Err(status) => {
                let error = ServiceError::from(status);
                if *error.kind() == ErrorKind::InvalidArgument {
                    return Err(error.into());
                }
                tracing::error!(%error, "Failed getting worker task reachability");
                Err(ServiceError::internal("Internal error").into())
            }
        }
    }
}
