//! RPCs that read and change the user data of a task queue family: build IDs, versioning rules,
//! deployments and the task queue config.
//!
//! The root workflow partition owns the data. It sends each change to the node that owns the user
//! data of the namespace, which writes the changes of many task queues together.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use prost::Message;
use temporal_common::error::ErrorKind;
use temporal_common::headers::{CallerInfo, caller_type, scope};
use temporal_common::tqid::{Partition, TaskQueueFamily};
use temporal_dynamicconfig::keys;
use temporal_namespace::Namespace;
use temporal_persistence::PersistenceError;
use temporal_persistence::manager::task::{
    TaskManager, UserDataUpdate, UserDataUpdateOutcome, VersionedUserData,
};
use temporal_proto::temporal::api::enums::v1::TaskQueueType;
use temporal_proto::temporal::api::taskqueue::v1::{ConfigMetadata, RateLimitConfig};
use temporal_proto::temporal::api::taskqueue::v1::{ConcurrencyLimitConfig, TaskQueueConfig};
use temporal_proto::temporal::api::workflowservice::v1 as public;
use temporal_proto::temporal::api::workflowservice::v1::update_worker_versioning_rules_request::Operation as RuleOperation;
use temporal_proto::temporal::server::api::matchingservice::v1::update_worker_build_id_compatibility_request::Operation as BuildIdOperation;
use temporal_proto::temporal::server::api::matchingservice::v1::*;
use temporal_proto::temporal::server::api::persistence::v1::{TaskQueueUserData, VersioningData};
use temporal_streambatcher::{KeyedBatcher, Options};
use temporal_worker_versioning::deployment_data::{has_version, should_skip_reactivation};
use tokio::time::timeout;

use crate::call::{CallContext, expired};
use crate::clock::{duration_nanos, unix_nanos};
use crate::engine::{Engine, Manager};
use crate::error::{Error, Result};
use crate::hlc::{self, Clock};
use crate::physical_queue::IO_TIMEOUT;
use crate::user_data::{Change, UpdateOptions};
use crate::{deployment_sync, fairness, version_rules, version_sets};

pub(crate) struct UserDataWrite {
    observation: Option<TaskQueueUserDataReplicationInfo>,
    task_queue: String,
    update: UserDataUpdate,
}

/// Batches the writes of a namespace.
pub(crate) type UserDataWriter = KeyedBatcher<String, UserDataWrite, Result<()>>;

pub(crate) fn user_data_writer(store: Arc<TaskManager>) -> UserDataWriter {
    let options = Options {
        max_items: 100,
        min_delay: Duration::from_millis(100),
        max_delay: Duration::from_millis(500),
        idle_time: Duration::from_mins(1),
        // Batches of one namespace must not overlap.
        clear_interval: Duration::ZERO,
    };
    KeyedBatcher::new(
        move |namespace_id, batch| write_batch(store.clone(), namespace_id, batch),
        options,
    )
}

async fn write_batch(
    store: Arc<TaskManager>,
    namespace_id: String,
    batch: Vec<UserDataWrite>,
) -> Vec<Result<()>> {
    let observations: Vec<_> = batch
        .iter()
        .enumerate()
        .filter_map(|(i, w)| {
            w.observation
                .as_ref()
                .map(|info| (i, info.clone(), w.update.user_data.version))
        })
        .collect();
    let task_queues: Vec<_> = batch.iter().map(|w| w.task_queue.clone()).collect();
    // Of several updates of a task queue only the last one is written.
    let updates: BTreeMap<_, _> = batch
        .into_iter()
        .map(|write| (write.task_queue, write.update))
        .collect();
    let caller = CallerInfo::background(namespace_id.as_str(), caller_type::BACKGROUND_HIGH);
    let write = store.update_task_queue_user_data(&namespace_id, &updates);
    let (result, outcomes) = match timeout(IO_TIMEOUT, scope::with_caller(caller, write)).await {
        Ok((result, outcomes)) => (result.map_err(WriteError::from), outcomes),
        Err(_) => (Err(WriteError::Other(expired())), BTreeMap::new()),
    };
    for (index, info, expected_storage_version) in observations {
        let task_queue = &task_queues[index];
        let status = outcomes.get(task_queue).cloned().unwrap_or_default();
        let outcome = write_outcome(task_queues[index + 1..].contains(task_queue), &status);
        tracing::info!(
            namespace_id,
            task_queue,
            call_id = info.call_id,
            namespace = info.namespace,
            source_cluster = info.source_cluster,
            target_cluster = info.target_cluster,
            root_host = info.root_host,
            source_task_id = info.source_task_id,
            delivery_id = info.delivery_id,
            worker_attempt = info.worker_attempt,
            expected_storage_version,
            outcome,
            committed_storage_version =
                (outcome == "committed").then(|| expected_storage_version.wrapping_add(1)),
            observed_storage_version = status
                .conflict_version
                .filter(|v| *v >= 0 && outcome == "conditional_write_conflict"),
            "task_queue_user_data_target_write"
        );
    }
    batch_results(&task_queues, &result, &outcomes)
}

fn write_outcome(overwritten: bool, status: &UserDataUpdateOutcome) -> &'static str {
    if overwritten {
        "overwritten_in_batch"
    } else if status.applied {
        "committed"
    } else if status.conflicting {
        "conditional_write_conflict"
    } else {
        "unknown"
    }
}

enum WriteError {
    Conflict(String),
    Other(Error),
}

impl From<PersistenceError> for WriteError {
    fn from(error: PersistenceError) -> Self {
        if error.is_conflict() {
            Self::Conflict(error.to_string())
        } else {
            Self::Other(error.into())
        }
    }
}

/// What to tell the caller of each update in a batch.
fn batch_results(
    task_queues: &[String],
    result: &Result<(), WriteError>,
    outcomes: &BTreeMap<String, UserDataUpdateOutcome>,
) -> Vec<Result<()>> {
    let results = task_queues.iter().enumerate().map(|(i, task_queue)| {
        if task_queues[i + 1..].contains(task_queue) {
            return Err(Error::unavailable(
                "task queue user data update was superseded by another update in the same batch, \
                 please try again",
            ));
        }
        let Err(error) = result else {
            return Ok(());
        };
        let outcome = outcomes.get(task_queue).cloned().unwrap_or_default();
        match error {
            // It succeeded although others in the batch failed.
            _ if outcome.applied => Ok(()),
            // The caller must not retry.
            WriteError::Conflict(message) if outcome.conflicting => {
                Err(Error::invalid_argument(message.clone()))
            }
            // Another one may be to blame, so a retry can help.
            WriteError::Conflict(message) => Err(Error::unavailable(message.clone())),
            WriteError::Other(error) => Err(error.clone()),
        }
    });
    results.collect()
}

/// A limit from the dynamic config. A negative one allows nothing.
fn limit(value: i64) -> usize {
    usize::try_from(value).unwrap_or(0)
}

impl Engine {
    pub(crate) async fn load_owner(
        self: &Arc<Self>,
        namespace_id: &str,
        task_queue: &str,
    ) -> Result<Arc<Manager>> {
        let family = TaskQueueFamily::new(namespace_id, task_queue)?;
        let root = family.task_queue(TaskQueueType::Workflow).root_partition();
        Ok(self.load(&root).await?.0)
    }

    fn clock_of(&self, data: &TaskQueueUserData) -> Clock {
        data.clock
            .unwrap_or_else(|| hlc::zero(self.services.cluster_id))
    }

    fn next_clock(&self, data: &TaskQueueUserData) -> Clock {
        hlc::next(&self.clock_of(data), &*self.services.queues.time)
    }

    /// The public request names the namespace, and the frontend adds its ID.
    async fn wrapped_namespace(
        &self,
        name: &str,
        namespace_id: &str,
        task_queues: (&str, &str),
    ) -> Result<Arc<Namespace>> {
        let namespace = self.services.queues.namespaces.by_name(name).await?;
        if namespace.id() != namespace_id {
            return Err(Error::internal(
                "Namespace ID does not match Namespace in wrapped command",
            ));
        }
        if task_queues.0 != task_queues.1 {
            return Err(Error::internal(
                "Task Queue does not match Task Queue in wrapped command",
            ));
        }
        Ok(namespace)
    }

    pub(crate) async fn update_versioning_rules(
        self: &Arc<Self>,
        request: UpdateWorkerVersioningRulesRequest,
        call: CallContext,
    ) -> Result<UpdateWorkerVersioningRulesResponse> {
        let update_worker_versioning_rules_request::Command::Request(r) = request
            .command
            .ok_or_else(|| Error::invalid_argument("missing versioning rules request"))?;
        let queues = (r.task_queue.as_str(), request.task_queue.as_str());
        let namespace = self
            .wrapped_namespace(&r.namespace, &request.namespace_id, queues)
            .await?;
        // Go would clear all rules. The frontend rejects such a request.
        let operation = r
            .operation
            .ok_or_else(|| Error::invalid_argument("missing versioning rules operation"))?;
        let manager = self.load_owner(namespace.id(), &r.task_queue).await?;
        let mut response = None;
        let update = |data: &TaskQueueUserData| {
            let existing = self.clock_of(data).encode_to_vec();
            if r.conflict_token != existing {
                return Err(Error::failed_precondition(format!(
                    "provided conflict token '{}' does not match existing one '{}'",
                    go_bytes(&r.conflict_token),
                    go_bytes(&existing),
                )));
            }
            let clock = self.next_clock(data);
            let none = VersioningData::default();
            let current = data.versioning_data.as_ref().unwrap_or(&none);
            let rules =
                self.apply_rule_operation(&manager, namespace.name(), &clock, current, &operation)?;
            response = version_rules::timestamped_rules(&rules, &clock).response;
            let retention = keys::MATCHING_DELETED_RULE_RETENTION_TIME
                .get(&self.config)
                .value(namespace.name());
            let rules = version_rules::cleanup_tombstones(
                &rules,
                retention.to_std(),
                &*self.services.queues.time,
            );
            Ok(Change::Update {
                data: TaskQueueUserData {
                    clock: Some(clock),
                    versioning_data: Some(rules),
                    ..data.clone()
                },
                replicate: true,
            })
        };
        // The rules have limits of their own, and the conflict token orders the calls.
        let options = UpdateOptions {
            source: "UpdateWorkerVersioningRules",
            ..Default::default()
        };
        manager
            .user_data
            .update(options, call.deadline, update)
            .await?;
        let rules = response.unwrap_or_default();
        tracing::info!(
            redirect_rules = rules.compatible_redirect_rules.len(),
            assignment_rules = rules.assignment_rules.len(),
            "UpdateWorkerVersioningRules completed"
        );
        Ok(UpdateWorkerVersioningRulesResponse {
            response: Some(public::UpdateWorkerVersioningRulesResponse {
                assignment_rules: rules.assignment_rules,
                compatible_redirect_rules: rules.compatible_redirect_rules,
                conflict_token: rules.conflict_token,
            }),
        })
    }

    fn apply_rule_operation(
        &self,
        manager: &Manager,
        namespace: &str,
        clock: &Clock,
        data: &VersioningData,
        operation: &RuleOperation,
    ) -> Result<VersioningData> {
        let config = &self.config;
        let max_assignment = || {
            limit(
                keys::ASSIGNMENT_RULE_LIMIT_PER_QUEUE
                    .get(config)
                    .value(namespace),
            )
        };
        let max_upstream = || {
            limit(
                keys::REDIRECT_RULE_MAX_UPSTREAM_BUILD_I_DS_PER_QUEUE
                    .get(config)
                    .value(namespace),
            )
        };
        match operation {
            RuleOperation::InsertAssignmentRule(r) => {
                version_rules::insert_assignment_rule(clock, data, r, max_assignment())
            }
            RuleOperation::ReplaceAssignmentRule(r) => {
                version_rules::replace_assignment_rule(clock, data, r)
            }
            RuleOperation::DeleteAssignmentRule(r) => {
                version_rules::delete_assignment_rule(clock, data, r)
            }
            RuleOperation::AddCompatibleRedirectRule(r) => {
                let max_rules = keys::REDIRECT_RULE_LIMIT_PER_QUEUE
                    .get(config)
                    .value(namespace);
                version_rules::add_redirect_rule(clock, data, r, limit(max_rules), max_upstream())
            }
            RuleOperation::ReplaceCompatibleRedirectRule(r) => {
                version_rules::replace_redirect_rule(clock, data, r, max_upstream())
            }
            RuleOperation::DeleteCompatibleRedirectRule(r) => {
                version_rules::delete_redirect_rule(clock, data, r)
            }
            RuleOperation::CommitBuildId(r) => {
                let window = duration_nanos(version_rules::VERSIONING_POLLER_SEEN_WINDOW);
                let earliest = unix_nanos(&*self.services.queues.time).saturating_sub(window);
                let has_poller = manager.has_poller_after(&r.target_build_id, earliest);
                version_rules::commit_build_id(clock, data, r, has_poller, max_assignment())
            }
        }
    }

    pub(crate) async fn versioning_rules(
        self: &Arc<Self>,
        request: GetWorkerVersioningRulesRequest,
    ) -> Result<GetWorkerVersioningRulesResponse> {
        let get_worker_versioning_rules_request::Command::Request(r) = request
            .command
            .ok_or_else(|| Error::invalid_argument("missing versioning rules request"))?;
        let queues = (r.task_queue.as_str(), request.task_queue.as_str());
        let namespace = self
            .wrapped_namespace(&r.namespace, &request.namespace_id, queues)
            .await?;
        let manager = self.load_owner(namespace.id(), &r.task_queue).await?;
        let data = manager.user_data.latest_user_data().await?;
        let none = TaskQueueUserData::default();
        let data = data.as_ref().and_then(|d| d.data.as_ref()).unwrap_or(&none);
        let rules = data.versioning_data.clone().unwrap_or_default();
        Ok(version_rules::timestamped_rules(
            &rules,
            &self.clock_of(data),
        ))
    }

    pub(crate) async fn update_build_ids(
        self: &Arc<Self>,
        request: UpdateWorkerBuildIdCompatibilityRequest,
        call: CallContext,
    ) -> Result<UpdateWorkerBuildIdCompatibilityResponse> {
        let namespaces = &self.services.queues.namespaces;
        let namespace = namespaces.by_id(&request.namespace_id).await?;
        let manager = self
            .load_owner(&request.namespace_id, &request.task_queue)
            .await?;
        let operation = request
            .operation
            .ok_or_else(|| Error::invalid_argument("invalid operation: <nil>"))?;
        let config = &self.config;
        let mut options = UpdateOptions {
            source: "UpdateWorkerBuildIdCompatibility",
            ..Default::default()
        };
        let mut created_tombstones = false;
        match &operation {
            // The limit is for users only.
            BuildIdOperation::ApplyPublicRequest(_) => {
                options.task_queue_limit_per_build_id = keys::TASK_QUEUES_PER_BUILD_ID_LIMIT
                    .get(config)
                    .value(namespace.name());
            }
            BuildIdOperation::RemoveBuildIds(r) => {
                options.known_version = r.known_user_data_version;
                created_tombstones = namespace.is_replicated();
            }
            BuildIdOperation::PersistUnknownBuildId(_) => {}
        }
        let update = |data: &TaskQueueUserData| {
            let clock = self.next_clock(data);
            let none = VersioningData::default();
            let current = data.versioning_data.as_ref().unwrap_or(&none);
            let versioning_data = match &operation {
                BuildIdOperation::ApplyPublicRequest(r) => {
                    let max_sets = keys::VERSION_COMPATIBLE_SET_LIMIT_PER_QUEUE
                        .get(config)
                        .value(namespace.name());
                    let max_build_ids = keys::VERSION_BUILD_ID_LIMIT_PER_QUEUE
                        .get(config)
                        .value(namespace.name());
                    let request = r.request.clone().unwrap_or_default();
                    let (max_sets, max_build_ids) = (limit(max_sets), limit(max_build_ids));
                    version_sets::update_version_sets(
                        &clock,
                        current,
                        &request,
                        max_sets,
                        max_build_ids,
                    )?
                }
                BuildIdOperation::RemoveBuildIds(r) => {
                    let removed = version_sets::remove_build_ids(&clock, current, &r.build_ids);
                    if created_tombstones {
                        removed
                    } else {
                        // Only other clusters need the tombstones.
                        version_sets::clear_tombstones(&removed)
                    }
                }
                BuildIdOperation::PersistUnknownBuildId(build_id) => {
                    version_sets::persist_unknown_build_id(&clock, current, build_id)
                        .unwrap_or_else(|| current.clone())
                }
            };
            Ok(Change::Update {
                data: TaskQueueUserData {
                    clock: Some(clock),
                    versioning_data: Some(versioning_data),
                    ..data.clone()
                },
                replicate: true,
            })
        };
        manager
            .user_data
            .update(options, call.deadline, update)
            .await?;

        if created_tombstones {
            // They are replicated now. Their removal is not.
            let options = UpdateOptions {
                source: "UpdateWorkerBuildIdCompatibility/clear-tombstones",
                ..Default::default()
            };
            let clear = |data: &TaskQueueUserData| {
                let sets = data.versioning_data.as_ref();
                Ok(Change::Update {
                    data: TaskQueueUserData {
                        clock: Some(self.next_clock(data)),
                        versioning_data: sets.map(version_sets::clear_tombstones),
                        ..data.clone()
                    },
                    replicate: false,
                })
            };
            manager
                .user_data
                .update(options, call.deadline, clear)
                .await?;
        }
        Ok(UpdateWorkerBuildIdCompatibilityResponse {})
    }

    pub(crate) async fn build_ids(
        self: &Arc<Self>,
        request: GetWorkerBuildIdCompatibilityRequest,
    ) -> Result<GetWorkerBuildIdCompatibilityResponse> {
        let r = request.request.unwrap_or_default();
        let manager = match self.load_owner(&request.namespace_id, &r.task_queue).await {
            Err(error) if matches!(error.kind(), ErrorKind::NotFound(_)) => {
                return Ok(Default::default());
            }
            manager => manager?,
        };
        let data = manager.user_data.latest_user_data().await?;
        let data = data.as_ref().and_then(|d| d.data.as_ref());
        let sets = data.and_then(|d| d.versioning_data.clone());
        let response = version_sets::to_build_id_ordering_response(
            &sets.unwrap_or_default(),
            limit(r.max_sets.into()),
        );
        Ok(GetWorkerBuildIdCompatibilityResponse {
            response: Some(response),
        })
    }

    pub(crate) async fn sync_deployment(
        self: &Arc<Self>,
        request: SyncDeploymentUserDataRequest,
        call: CallContext,
    ) -> Result<SyncDeploymentUserDataResponse> {
        TaskQueueFamily::new(&request.namespace_id, &request.task_queue)?;
        if request.operation.is_none() && request.deployment_name.is_empty() {
            return Err(Error::invalid_argument("missing deployment version"));
        }
        let manager = self
            .load_owner(&request.namespace_id, &request.task_queue)
            .await?;
        let mut synced = deployment_sync::Synced::default();
        let update = |data: &TaskQueueUserData| {
            let clock = self.next_clock(data);
            let mut data = data.clone();
            let max_versions = keys::MATCHING_MAX_VERSIONS_IN_TASK_QUEUE
                .get(&self.config)
                .value(manager.config.namespace());
            let now = self.services.queues.time.now();
            let now = prost_types::Timestamp {
                seconds: now.timestamp(),
                nanos: now.timestamp_subsec_nanos() as i32,
            };
            synced = deployment_sync::sync(&mut data, &request, limit(max_versions), now);
            if !synced.changed {
                return Ok(Change::Unmodified);
            }
            data.clock = Some(clock);
            Ok(Change::Update {
                data,
                replicate: true,
            })
        };
        let options = UpdateOptions {
            source: "SyncDeploymentUserData",
            ..Default::default()
        };
        let version = manager
            .user_data
            .update(options, call.deadline, update)
            .await?;
        Ok(SyncDeploymentUserDataResponse {
            version,
            routing_config_changed: synced.routing_config_changed,
        })
    }

    /// Writes user data for the partition that owns it. This node owns the user data of the
    /// namespace.
    pub(crate) async fn write_user_data(
        &self,
        request: UpdateTaskQueueUserDataRequest,
        call: CallContext,
    ) -> Result<UpdateTaskQueueUserDataResponse> {
        let data = request
            .user_data
            .ok_or_else(|| Error::invalid_argument("missing user data"))?;
        let write = UserDataWrite {
            observation: request.replication_info.filter(|_| {
                keys::TASK_QUEUE_USER_DATA_REPLICATION_EVENTS
                    .get(&self.config)
                    .get()
            }),
            task_queue: request.task_queue,
            update: UserDataUpdate {
                user_data: VersionedUserData {
                    version: data.version,
                    data: data.data.unwrap_or_default().into(),
                },
                build_ids_added: request.build_ids_added,
                build_ids_removed: request.build_ids_removed,
            },
        };
        let written = tokio::select! {
            written = self.user_data_writer.add(request.namespace_id, write) => written,
            error = call.ended() => return Err(error),
        };
        written.map_err(|error| Error::internal(error.to_string()))??;
        Ok(UpdateTaskQueueUserDataResponse {})
    }

    pub(crate) async fn check_user_data_propagation(
        self: &Arc<Self>,
        request: CheckTaskQueueUserDataPropagationRequest,
        call: CallContext,
    ) -> Result<CheckTaskQueueUserDataPropagationResponse> {
        let root = Partition::from_rpc_name(
            &request.task_queue,
            &request.namespace_id,
            TaskQueueType::Workflow,
        )?;
        let (manager, _) = self.load(&root).await?;
        let partitions = |kind| {
            let args = (manager.config.namespace(), root.task_queue().name(), kind);
            let read = keys::MATCHING_NUM_TASKQUEUE_READ_PARTITIONS.get(&self.config);
            let write = keys::MATCHING_NUM_TASKQUEUE_WRITE_PARTITIONS.get(&self.config);
            read.value(args).max(write.value(args))
        };
        let workflow = partitions(TaskQueueType::Workflow);
        let activity = partitions(TaskQueueType::Activity);
        manager
            .user_data
            .check_propagation(request.version, workflow, activity, &call)
            .await?;
        Ok(CheckTaskQueueUserDataPropagationResponse {})
    }

    pub(crate) async fn check_version_membership(
        self: &Arc<Self>,
        request: CheckTaskQueueVersionMembershipRequest,
    ) -> Result<CheckTaskQueueVersionMembershipResponse> {
        let partition = Partition::from_rpc_name(
            &request.task_queue,
            &request.namespace_id,
            request.task_queue_type(),
        )?;
        let (manager, _) = self.load(&partition).await?;
        let data = manager.user_data.latest_user_data().await?;
        let data = data.as_ref().and_then(|d| d.data.as_ref());
        let deployments = data
            .and_then(|d| d.per_type.get(&request.task_queue_type))
            .and_then(|d| d.deployment_data.clone())
            .unwrap_or_default();
        let version = request.version.unwrap_or_default();
        let (should_skip_reactivation, revision_number) =
            should_skip_reactivation(&deployments, &version.deployment_name, &version.build_id);
        Ok(CheckTaskQueueVersionMembershipResponse {
            is_member: has_version(&deployments, &version),
            should_skip_reactivation,
            revision_number,
        })
    }

    pub(crate) async fn update_queue_config(
        self: &Arc<Self>,
        request: UpdateTaskQueueConfigRequest,
        call: CallContext,
    ) -> Result<UpdateTaskQueueConfigResponse> {
        let r = request.update_taskqueue_config.unwrap_or_default();
        TaskQueueFamily::new(&request.namespace_id, &r.task_queue)?;
        let new_limit = r.update_queue_concurrency_limit.as_ref();
        if let Some(new_limit) = new_limit.and_then(|u| u.concurrency_limit.as_ref()) {
            let namespaces = &self.services.queues.namespaces;
            let namespace = namespaces.by_id(&request.namespace_id).await?;
            let tasks = i64::from(new_limit.concurrent_tasks);
            self.check_concurrency_limit(namespace.name(), r.task_queue_type(), tasks)?;
        }
        let manager = self
            .load_owner(&request.namespace_id, &r.task_queue)
            .await?;
        let task_type = r.task_queue_type;
        let max_overrides = keys::MATCHING_MAX_FAIRNESS_KEY_WEIGHT_OVERRIDES
            .get(&self.config)
            .value((
                manager.config.namespace(),
                r.task_queue.as_str(),
                TaskQueueType::Workflow,
            ));
        let update = |data: &TaskQueueUserData| {
            let clock = self.next_clock(data);
            let mut data = data.clone();
            let per_type = data.per_type.entry(task_type).or_default();
            let config = per_type.config.get_or_insert_default();
            apply_config(config, r, &clock, limit(max_overrides))?;
            data.clock = Some(clock);
            Ok(Change::Update {
                data,
                replicate: true,
            })
        };
        let options = UpdateOptions {
            source: "UpdateTaskQueueConfig",
            ..Default::default()
        };
        manager
            .user_data
            .update(options, call.deadline, update)
            .await?;
        let data = manager.user_data.user_data()?;
        let data = data.as_ref().and_then(|d| d.data.as_ref());
        Ok(UpdateTaskQueueConfigResponse {
            updated_taskqueue_config: data
                .and_then(|d| d.per_type.get(&task_type))
                .and_then(|d| d.config.clone()),
        })
    }

    fn check_concurrency_limit(
        &self,
        namespace: &str,
        task_type: TaskQueueType,
        tasks: i64,
    ) -> Result<()> {
        if task_type != TaskQueueType::Activity {
            return Err(Error::invalid_argument(
                "Task queue concurrency limits can only be set on activity task queues",
            ));
        }
        let enabled = keys::MATCHING_ENABLE_TASK_QUEUE_CONCURRENCY_LIMITS.get(&self.config);
        if !enabled.value(namespace) {
            return Err(Error::invalid_argument(
                "Task queue concurrency limits are disabled for this namespace",
            ));
        }
        let max = keys::MATCHING_MAX_TASK_QUEUE_CONCURRENCY_LIMIT
            .get(&self.config)
            .value(namespace);
        if !(0..=max).contains(&tasks) {
            return Err(Error::invalid_argument(format!(
                "Task queue concurrency limit must be between 0 and {max}"
            )));
        }
        Ok(())
    }
}

fn apply_config(
    config: &mut TaskQueueConfig,
    request: public::UpdateTaskQueueConfigRequest,
    clock: &Clock,
    max_overrides: usize,
) -> Result<()> {
    let metadata = |reason| {
        Some(ConfigMetadata {
            reason,
            update_time: Some(hlc::timestamp(clock)),
            update_identity: request.identity.clone(),
        })
    };
    // An update without a limit removes the limit, but says who did it.
    if let Some(update) = request.update_queue_rate_limit {
        config.queue_rate_limit = Some(RateLimitConfig {
            rate_limit: update.rate_limit,
            metadata: metadata(update.reason),
        });
    }
    if let Some(update) = request.update_fairness_key_rate_limit_default {
        config.fairness_keys_rate_limit_default = Some(RateLimitConfig {
            rate_limit: update.rate_limit,
            metadata: metadata(update.reason),
        });
    }
    if let Some(update) = request.update_queue_concurrency_limit {
        config.queue_concurrency_limit = Some(ConcurrencyLimitConfig {
            concurrency_limit: update.concurrency_limit,
            metadata: metadata(update.reason),
        });
    }
    let set = &request.set_fairness_weight_overrides;
    let unset = &request.unset_fairness_weight_overrides;
    if !set.is_empty() || !unset.is_empty() {
        config.fairness_weight_overrides = fairness::merge_weight_overrides(
            &config.fairness_weight_overrides,
            set,
            unset,
            max_overrides,
        )?;
    }
    Ok(())
}

/// Bytes as Go's `%v` prints them.
fn go_bytes(bytes: &[u8]) -> String {
    let bytes: Vec<_> = bytes.iter().map(u8::to_string).collect();
    format!("[{}]", bytes.join(" "))
}

#[cfg(test)]
mod tests {
    use super::*;
    use temporal_proto::temporal::api::taskqueue::v1::RateLimit;
    use temporal_proto::temporal::api::workflowservice::v1::update_task_queue_config_request::RateLimitUpdate;

    fn names(names: &[&str]) -> Vec<String> {
        names.iter().map(|&n| n.to_owned()).collect()
    }

    fn kinds(results: Vec<Result<()>>) -> Vec<Option<ErrorKind>> {
        let kind = |r: Result<()>| r.err().map(|e| e.kind().clone());
        results.into_iter().map(kind).collect()
    }

    #[test]
    fn only_the_last_update_of_a_task_queue_succeeds() {
        let results = batch_results(&names(&["a", "b", "a"]), &Ok(()), &BTreeMap::new());
        assert_eq!(kinds(results), [Some(ErrorKind::Unavailable), None, None]);
    }

    #[test]
    fn conflict_is_final_only_for_the_update_that_has_it() {
        let conflict = Err(WriteError::Conflict("conflict".into()));
        let outcome = |applied, conflicting| UserDataUpdateOutcome {
            applied,
            conflicting,
            conflict_version: None,
        };
        let outcomes = [
            ("a".to_owned(), outcome(true, false)),
            ("b".to_owned(), outcome(false, true)),
            ("c".to_owned(), outcome(false, false)),
        ]
        .into();
        let results = batch_results(&names(&["a", "b", "c", "d"]), &conflict, &outcomes);
        assert!(results[0].is_ok());
        for (result, expected) in results[1..].iter().zip([
            Error::invalid_argument("conflict"),
            Error::unavailable("conflict"),
            Error::unavailable("conflict"),
        ]) {
            assert_eq!(result.as_ref().unwrap_err(), &expected);
        }
    }

    #[test]
    fn other_errors_are_returned_as_they_are() {
        let error = Error::internal("broken");
        let results = batch_results(
            &names(&["a"]),
            &Err(WriteError::Other(error.clone())),
            &BTreeMap::new(),
        );
        assert_eq!(results, [Err(error)]);
    }

    #[test]
    fn config_update_without_limit_removes_it() {
        let clock = Clock {
            wall_clock: 1_500,
            ..Default::default()
        };
        let update = |rate: Option<f32>| public::UpdateTaskQueueConfigRequest {
            identity: "me".into(),
            update_queue_rate_limit: Some(RateLimitUpdate {
                rate_limit: rate.map(|requests_per_second| RateLimit {
                    requests_per_second,
                }),
                reason: "why".into(),
            }),
            ..Default::default()
        };
        let mut config = TaskQueueConfig::default();
        apply_config(&mut config, update(Some(5.0)), &clock, 10).unwrap();
        let rate = config.queue_rate_limit.clone().unwrap();
        assert_eq!(rate.rate_limit.unwrap().requests_per_second, 5.0);
        let metadata = rate.metadata.unwrap();
        assert_eq!(
            (&*metadata.reason, &*metadata.update_identity),
            ("why", "me")
        );
        let time = metadata.update_time.unwrap();
        assert_eq!((time.seconds, time.nanos), (1, 500_000_000));

        apply_config(&mut config, update(None), &clock, 10).unwrap();
        let rate = config.queue_rate_limit.unwrap();
        assert_eq!(rate.rate_limit, None);
        assert!(rate.metadata.is_some());
        assert_eq!(config.fairness_keys_rate_limit_default, None);
    }

    #[test]
    fn conflict_tokens_print_as_in_go() {
        assert_eq!(go_bytes(&[]), "[]");
        assert_eq!(go_bytes(&[8, 255]), "[8 255]");
    }
}
