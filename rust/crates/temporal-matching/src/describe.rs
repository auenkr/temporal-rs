//! Describes task queues over all their partitions and versions.

use std::collections::BTreeMap;
use std::sync::Arc;

use temporal_common::cache::{Lru, Options};
use temporal_common::go::Duration;
use temporal_common::tqid::Partition;
use temporal_dynamicconfig::keys;
use temporal_proto::temporal::api::enums::v1::{
    DescribeTaskQueueMode, TaskQueueKind, TaskQueueType,
};
use temporal_proto::temporal::api::taskqueue::v1::{
    TaskQueue, TaskQueueStats, TaskQueueTypeInfo, TaskQueueVersionInfo, TaskQueueVersionSelection,
    TaskQueueVersioningInfo,
};
use temporal_proto::temporal::api::workflowservice::v1 as public;
use temporal_proto::temporal::api::workflowservice::v1::describe_task_queue_response::EffectiveRateLimit;
use temporal_proto::temporal::server::api::matchingservice::v1::{
    DescribeTaskQueuePartitionRequest, DescribeTaskQueueRequest, DescribeTaskQueueResponse,
    DescribeVersionedTaskQueuesRequest, DescribeVersionedTaskQueuesResponse,
    describe_versioned_task_queues_response::VersionTaskQueue,
};
use temporal_proto::temporal::server::api::persistence::v1::{DeploymentData, VersioningData};
use temporal_proto::temporal::server::api::taskqueue::v1::{
    PhysicalTaskQueueInfo, TaskQueuePartition, task_queue_partition::PartitionId,
};
use temporal_worker_versioning::deployment_data::VersioningInfo;
use temporal_worker_versioning::version;
use tokio::time::Instant;

use crate::clock::TimeSource;
use crate::engine::{Engine, Manager};
use crate::error::{Error, Result};
use crate::physical_queue::PartitionStats;
use crate::reachability::Calculator;
use crate::stats::{dedup_pollers, merge_stats};
use crate::version_rules::default_build_id;

type Deadline = Option<Instant>;

/// The statistics of several queues, in total and by priority.
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct Stats {
    total: TaskQueueStats,
    by_priority: BTreeMap<i32, TaskQueueStats>,
}

impl Stats {
    fn add(&mut self, queue: &BTreeMap<i32, TaskQueueStats>) {
        for (&priority, stats) in queue {
            merge_stats(&mut self.total, stats);
            merge_stats(self.by_priority.entry(priority).or_default(), stats);
        }
    }
}

/// An answer that needed calls to other partitions.
#[derive(Clone)]
pub(crate) enum Described {
    /// One build ID and task type, for the enhanced mode.
    Queue(Arc<PhysicalTaskQueueInfo>),
    Stats(Arc<Stats>),
    TaskQueues(Arc<Vec<VersionTaskQueue>>),
}

pub(crate) type DescribeCache = Lru<String, Described>;

pub(crate) fn cache(ttl: Duration, time: Arc<dyn TimeSource>) -> DescribeCache {
    Lru::new(
        10_000,
        Options {
            // Zero would mean for ever.
            ttl: ttl.max(Duration(1)),
            time_source: time,
            ..Default::default()
        },
    )
}

impl Manager {
    fn cached(&self, key: &String) -> Option<Described> {
        self.described.as_ref()?.get(key)
    }

    fn put_cached(&self, key: String, value: Described) {
        if let Some(cache) = &self.described {
            cache.put(key, value);
        }
    }

    /// How many partitions the task queue has, also those that are only read or only written.
    fn partition_count(&self) -> i64 {
        if !self.partition.supports_partitions() {
            return 1;
        }
        let config = &self.config;
        config
            .num_write_partitions()
            .max(config.num_read_partitions())
    }

    /// What this partition knows, including the pollers of all versions.
    fn describe_default(&self, include_status: bool) -> Result<public::DescribeTaskQueueResponse> {
        let mut response = self
            .queue()
            .legacy_describe(include_status)
            .desc_response
            .unwrap_or_default();
        for queue in self.versioned_queues() {
            response.pollers.extend(queue.pollers());
            queue.mark_alive();
        }
        if self.partition.kind() == TaskQueueKind::Normal {
            let info = self.per_type_data(|data| {
                VersioningInfo::new(data.and_then(|d| d.deployment_data.as_ref()))
            })?;
            response.versioning_info = Some(versioning_info(&info));
        }
        response.fairness_enabled = self.fair;
        let (rps, source) = self.rates.effective_rps();
        response.effective_rate_limit = Some(EffectiveRateLimit {
            requests_per_second: rps as f32,
            rate_limit_source: source.into(),
        });
        Ok(response)
    }

    /// The statistics of a queue that belongs to the only worker of a session.
    fn session_stats(&self) -> Result<Stats> {
        let queue = self.queue();
        if queue.exclusive_worker_workflow_id().is_empty() {
            return Err(Error::invalid_argument(
                "DescribeTaskQueue stats are only supported for the root partition or a sticky \
                 task queue assigned to a single-session worker",
            ));
        }
        let info = queue.describe(Some(&PartitionStats::capture(queue)?), false, false);
        let mut stats = Stats::default();
        stats.add(&info.task_queue_stats_by_priority_key);
        Ok(stats)
    }
}

impl Engine {
    pub(crate) async fn describe_task_queue(
        self: &Arc<Self>,
        request: DescribeTaskQueueRequest,
        deadline: Deadline,
    ) -> Result<DescribeTaskQueueResponse> {
        let desc = request
            .desc_request
            .as_ref()
            .ok_or_else(|| Error::invalid_argument("missing describe request"))?;
        let mut response = if desc.api_mode() == DescribeTaskQueueMode::Enhanced {
            self.describe_enhanced(&request.namespace_id, desc, deadline)
                .await?
        } else {
            self.describe_partition_and_stats(&request, desc, deadline)
                .await?
        };
        if desc.report_stats {
            response.loaded_single_session_queues =
                self.partitions.estimated_sessions(&request.namespace_id);
        }
        Ok(DescribeTaskQueueResponse {
            desc_response: Some(response),
        })
    }

    async fn describe_partition_and_stats(
        self: &Arc<Self>,
        request: &DescribeTaskQueueRequest,
        desc: &public::DescribeTaskQueueRequest,
        deadline: Deadline,
    ) -> Result<public::DescribeTaskQueueResponse> {
        let partition = partition(
            desc.task_queue.as_ref(),
            &request.namespace_id,
            desc.task_queue_type,
        )?;
        let (manager, _) = self.load(&partition).await?;
        manager.queue().mark_alive();
        let mut response = manager.describe_default(desc.include_task_queue_status)?;
        if desc.report_stats {
            let stats = if partition.kind() == TaskQueueKind::Sticky {
                Arc::new(manager.session_stats()?)
            } else if partition.is_root() {
                let version = request.version.as_ref();
                let version = version.map(|v| version::to_string_v32(Some(v)));
                self.stats_of_all_partitions(&manager, version, deadline)
                    .await?
            } else {
                return Err(Error::invalid_argument(
                    "DescribeTaskQueue stats are only supported for the root partition",
                ));
            };
            response.stats = Some(stats.total);
            response.stats_by_priority_key = stats.by_priority.clone();
        }
        if desc.report_config {
            response.config = manager.per_type_data(|data| data.and_then(|d| d.config.clone()))?;
        }
        Ok(response)
    }

    /// Adds up one version, or everything.
    async fn stats_of_all_partitions(
        &self,
        manager: &Manager,
        version: Option<String>,
        deadline: Deadline,
    ) -> Result<Arc<Stats>> {
        let key = format!("dtq_default:{}", version.as_deref().unwrap_or_default());
        if let Some(Described::Stats(stats)) = manager.cached(&key) {
            return Ok(stats);
        }
        let versions = match version {
            Some(version) => TaskQueueVersionSelection {
                build_ids: vec![version],
                ..Default::default()
            },
            None => {
                let mut build_ids = manager.per_type_data(|data| {
                    data.and_then(|d| d.deployment_data.as_ref())
                        .map(version_names)
                        .unwrap_or_default()
                })?;
                build_ids.push(String::new());
                TaskQueueVersionSelection {
                    build_ids,
                    unversioned: true,
                    ..Default::default()
                }
            }
        };
        let queue = manager.partition.task_queue();
        let mut stats = Stats::default();
        for id in 0..manager.partition_count() {
            let request = DescribeTaskQueuePartitionRequest {
                namespace_id: queue.namespace_id().to_owned(),
                task_queue_partition: Some(normal_partition(queue.name(), queue.task_type(), id)),
                versions: Some(versions.clone()),
                report_stats: true,
                ..Default::default()
            };
            let matching = &self.services.queues.matching;
            let response = matching
                .describe_task_queue_partition(request, deadline)
                .await?;
            let versions = response.versions_info_internal.into_values();
            for info in versions.filter_map(|v| v.physical_task_queue_info) {
                stats.add(&info.task_queue_stats_by_priority_key);
            }
        }
        let stats = Arc::new(stats);
        manager.put_cached(key, Described::Stats(stats.clone()));
        Ok(stats)
    }

    /// The deprecated mode, which describes build IDs over several task types.
    async fn describe_enhanced(
        self: &Arc<Self>,
        namespace_id: &str,
        desc: &public::DescribeTaskQueueRequest,
        deadline: Deadline,
    ) -> Result<public::DescribeTaskQueueResponse> {
        let root = partition(desc.task_queue.as_ref(), namespace_id, desc.task_queue_type)?;
        let is_workflow = root.task_type() == TaskQueueType::Workflow as i32;
        if !root.is_root() || root.kind() != TaskQueueKind::Normal || !is_workflow {
            return Err(Error::invalid_argument(
                "DescribeTaskQueue must be called on the root partition of workflow task queue if \
                 api mode is DESCRIBE_TASK_QUEUE_MODE_ENHANCED",
            ));
        }
        let (manager, _) = self.load(&root).await?;
        let data = manager.user_data.latest_user_data().await?;
        let no_rules = VersioningData::default();
        let rules = data
            .as_ref()
            .and_then(|d| d.data.as_ref()?.versioning_data.as_ref())
            .unwrap_or(&no_rules);
        let versions = desc
            .versions
            .clone()
            .unwrap_or_else(|| TaskQueueVersionSelection {
                build_ids: vec![default_build_id(&rules.assignment_rules).to_owned()],
                ..Default::default()
            });
        let queues = self
            .describe_build_ids(&manager, desc, versions, deadline)
            .await?;

        let namespace = desc.namespace.as_str();
        let calculator = Calculator {
            workflows: &self.workflows_exist,
            time: &*self.services.queues.time,
            namespace_id,
            namespace,
            task_queue: root.task_queue().name(),
            rules,
            grace_period: keys::REACHABILITY_BUILD_ID_VISIBILITY_GRACE_PERIOD
                .get(&self.config)
                .value(namespace)
                .to_std(),
        };
        let mut versions_info = BTreeMap::new();
        for (build_id, types) in queues {
            let mut info = TaskQueueVersionInfo::default();
            if desc.report_task_reachability {
                let reachability = calculator
                    .reachability(
                        &build_id,
                        &self.services.queues.metrics,
                        manager.config.breakdown_metrics_by_task_queue(),
                        manager.config.breakdown_metrics_by_build_id(),
                    )
                    .await?;
                info.task_reachability = reachability.into();
            }
            info.types_info = types
                .into_iter()
                .map(|(task_type, queue)| {
                    let info = TaskQueueTypeInfo {
                        pollers: queue.pollers.clone(),
                        stats: queue.task_queue_stats,
                    };
                    (task_type, info)
                })
                .collect();
            versions_info.insert(build_id, info);
        }
        Ok(public::DescribeTaskQueueResponse {
            versions_info,
            ..Default::default()
        })
    }

    /// The pollers and statistics by build ID and task type.
    ///
    /// If one is missing in the cache, all are fetched again. Go then adds them to those that were
    /// in the cache, which counts tasks twice; this does not.
    async fn describe_build_ids(
        &self,
        manager: &Manager,
        desc: &public::DescribeTaskQueueRequest,
        versions: TaskQueueVersionSelection,
        deadline: Deadline,
    ) -> Result<BTreeMap<String, BTreeMap<i32, Arc<PhysicalTaskQueueInfo>>>> {
        let key = |build_id: &str, task_type: i32| {
            let name = TaskQueueType::try_from(task_type).unwrap_or_default();
            format!("dtq_enhanced:{build_id}.{}", name.as_str_name())
        };
        let mut requested = versions.build_ids.clone();
        if versions.unversioned {
            requested.push(String::new());
        }
        let cached = requested
            .iter()
            .map(|build_id| {
                let types = desc.task_queue_types.iter().map(|&task_type| {
                    match manager.cached(&key(build_id, task_type)) {
                        Some(Described::Queue(queue)) => Some((task_type, queue)),
                        _ => None,
                    }
                });
                Some((build_id.clone(), types.collect::<Option<BTreeMap<_, _>>>()?))
            })
            .collect::<Option<BTreeMap<_, _>>>();
        if let Some(cached) = cached {
            return Ok(cached);
        }

        let queue = manager.partition.task_queue();
        let mut found = BTreeMap::<String, BTreeMap<i32, PhysicalTaskQueueInfo>>::new();
        for &task_type in &desc.task_queue_types {
            for id in 0..manager.partition_count() {
                let request = DescribeTaskQueuePartitionRequest {
                    namespace_id: queue.namespace_id().to_owned(),
                    task_queue_partition: Some(normal_partition(queue.name(), task_type, id)),
                    versions: Some(versions.clone()),
                    report_stats: desc.report_stats,
                    report_pollers: desc.report_pollers,
                    ..Default::default()
                };
                let matching = &self.services.queues.matching;
                let response = matching
                    .describe_task_queue_partition(request, deadline)
                    .await?;
                for (build_id, info) in response.versions_info_internal {
                    let info = info.physical_task_queue_info.unwrap_or_default();
                    let types = found.entry(build_id).or_default();
                    merge_queue(types.entry(task_type).or_default(), info);
                }
            }
        }
        let mut result: BTreeMap<_, BTreeMap<_, _>> = requested
            .into_iter()
            .map(|build_id| (build_id, BTreeMap::new()))
            .collect();
        for (build_id, types) in found {
            let types = types.into_iter().map(|(task_type, info)| {
                let info = Arc::new(info);
                let cached = Described::Queue(info.clone());
                manager.put_cached(key(&build_id, task_type), cached);
                (task_type, info)
            });
            let types = types.collect::<BTreeMap<_, _>>();
            result.entry(build_id).or_default().extend(types);
        }
        Ok(result)
    }

    /// The statistics of all task queues of a deployment version.
    pub(crate) async fn describe_versioned_task_queues(
        self: &Arc<Self>,
        request: DescribeVersionedTaskQueuesRequest,
        deadline: Deadline,
    ) -> Result<DescribeVersionedTaskQueuesResponse> {
        if request.version_task_queues.is_empty() {
            return Ok(Default::default());
        }
        let namespace_id = request.namespace_id.as_str();
        let partition = partition(
            request.task_queue.as_ref(),
            namespace_id,
            request.task_queue_type,
        )?;
        let (manager, _) = self.load(&partition).await?;
        manager.queue().mark_alive();
        // Like Go, which does not look at the task queues in the request.
        let key = format!("dvtq:{}", version::to_string_v31(request.version.as_ref()));
        let task_queues = if let Some(Described::TaskQueues(cached)) = manager.cached(&key) {
            cached
        } else {
            let mut described = Vec::with_capacity(request.version_task_queues.len());
            for queue in request.version_task_queues {
                let request = DescribeTaskQueueRequest {
                    namespace_id: namespace_id.to_owned(),
                    desc_request: Some(public::DescribeTaskQueueRequest {
                        task_queue: Some(TaskQueue {
                            name: queue.name.clone(),
                            kind: TaskQueueKind::Normal.into(),
                            ..Default::default()
                        }),
                        task_queue_type: queue.r#type,
                        report_stats: true,
                        ..Default::default()
                    }),
                    version: request.version.clone(),
                };
                let workers = &self.services.workers;
                let response = workers.describe_task_queue(request, deadline).await?;
                let response = response.desc_response.unwrap_or_default();
                described.push(VersionTaskQueue {
                    name: queue.name,
                    r#type: queue.r#type,
                    stats: response.stats,
                    stats_by_priority_key: response.stats_by_priority_key,
                });
            }
            let described = Arc::new(described);
            manager.put_cached(key, Described::TaskQueues(described.clone()));
            described
        };
        Ok(DescribeVersionedTaskQueuesResponse {
            version_task_queues: task_queues.to_vec(),
            loaded_single_session_queues: self.partitions.estimated_sessions(namespace_id),
        })
    }
}

fn partition(queue: Option<&TaskQueue>, namespace_id: &str, task_type: i32) -> Result<Partition> {
    let queue = queue.ok_or_else(|| Error::invalid_argument("missing task queue"))?;
    Partition::from_proto(queue, namespace_id, task_type)
}

fn normal_partition(task_queue: &str, task_queue_type: i32, id: i64) -> TaskQueuePartition {
    TaskQueuePartition {
        task_queue: task_queue.to_owned(),
        task_queue_type,
        partition_id: Some(PartitionId::NormalPartitionId(id as i32)),
    }
}

/// Adds what another partition says about a version.
fn merge_queue(into: &mut PhysicalTaskQueueInfo, from: PhysicalTaskQueueInfo) {
    into.pollers.extend(from.pollers);
    into.pollers = dedup_pollers(std::mem::take(&mut into.pollers));
    if let Some(stats) = &from.task_queue_stats {
        merge_stats(into.task_queue_stats.get_or_insert_default(), stats);
    }
}

/// The deployment versions of a task queue in both formats, without duplicates. Go keeps them,
/// which makes no difference because the partitions return each version once.
fn version_names(data: &DeploymentData) -> Vec<String> {
    let old = data.versions.iter().filter_map(|v| v.version.as_ref());
    let mut names: Vec<_> = old
        .filter(|v| !v.deployment_name.is_empty() && !v.build_id.is_empty())
        .map(|v| version::to_string_v32(Some(v)))
        .collect();
    for (name, deployment) in &data.deployments_data {
        let build_ids = deployment.versions.keys();
        names.extend(build_ids.map(|build_id| version::build_id_to_string_v32(name, build_id)));
    }
    names.sort();
    names.dedup();
    names
}

fn versioning_info(info: &VersioningInfo) -> TaskQueueVersioningInfo {
    let mut result = TaskQueueVersioningInfo {
        current_version: version::to_string_v31(info.current.as_ref()),
        current_deployment_version: info.current.as_ref().map(version::to_external),
        update_time: Some(info.current_update_time),
        ..Default::default()
    };
    if info.is_ramping {
        result.ramping_version_percentage = info.ramp_percentage;
        // Without a version the ramp goes to unversioned workers.
        result.ramping_version = version::to_string_v31(info.ramping.as_ref());
        result.ramping_deployment_version = info.ramping.as_ref().map(version::to_external);
        let time = |t: &prost_types::Timestamp| (t.seconds, t.nanos);
        if time(&info.current_update_time) < time(&info.ramping_update_time) {
            result.update_time = Some(info.ramping_update_time);
        }
    }
    result
}

#[cfg(test)]
mod tests {
    use temporal_proto::temporal::api::taskqueue::v1::PollerInfo;
    use temporal_proto::temporal::server::api::deployment::v1::{
        DeploymentVersionData, WorkerDeploymentVersion, WorkerDeploymentVersionData,
    };
    use temporal_proto::temporal::server::api::persistence::v1::WorkerDeploymentData;

    use super::*;

    fn deployment_version(build_id: &str) -> WorkerDeploymentVersion {
        WorkerDeploymentVersion {
            deployment_name: "d".into(),
            build_id: build_id.into(),
        }
    }

    fn at(seconds: i64) -> prost_types::Timestamp {
        prost_types::Timestamp { seconds, nanos: 0 }
    }

    #[test]
    fn versioning_info_has_the_later_time_of_a_ramp() {
        let mut info = VersioningInfo::new(None);
        let unversioned = versioning_info(&info);
        assert_eq!(unversioned.current_version, "__unversioned__");
        assert_eq!(unversioned.current_deployment_version, None);
        assert_eq!(unversioned.ramping_version, "");

        info.current = Some(deployment_version("a"));
        info.current_update_time = at(5);
        info.is_ramping = true;
        info.ramp_percentage = 20.0;
        info.ramping_update_time = at(7);
        let ramp = versioning_info(&info);
        assert_eq!(ramp.current_version, "d.a");
        assert_eq!(ramp.ramping_version, "__unversioned__");
        assert_eq!(ramp.ramping_deployment_version, None);
        assert_eq!(ramp.ramping_version_percentage, 20.0);
        assert_eq!(ramp.update_time, Some(at(7)));

        info.ramping_update_time = at(3);
        assert_eq!(versioning_info(&info).update_time, Some(at(5)));
    }

    #[test]
    fn versions_come_from_both_formats() {
        let old = |version| DeploymentVersionData {
            version,
            ..Default::default()
        };
        let versions = ["a", "b"].map(|id| (id.to_owned(), WorkerDeploymentVersionData::default()));
        let deployment = WorkerDeploymentData {
            versions: versions.into(),
            ..Default::default()
        };
        let data = DeploymentData {
            versions: vec![
                old(Some(deployment_version("a"))),
                old(Some(deployment_version("old"))),
                old(Some(deployment_version(""))),
                old(None),
            ],
            deployments_data: [("d".to_owned(), deployment)].into(),
            ..Default::default()
        };
        assert_eq!(version_names(&data), ["d:a", "d:b", "d:old"]);
    }

    #[test]
    fn partitions_are_added_up() {
        let info = |identity: &str, count| PhysicalTaskQueueInfo {
            pollers: vec![PollerInfo {
                identity: identity.into(),
                ..Default::default()
            }],
            task_queue_stats: Some(TaskQueueStats {
                approximate_backlog_count: count,
                ..Default::default()
            }),
            ..Default::default()
        };
        let mut merged = PhysicalTaskQueueInfo::default();
        for part in [info("a", 1), info("b", 2), info("a", 4)] {
            merge_queue(&mut merged, part);
        }
        assert_eq!(merged.pollers.len(), 2);
        let stats = merged.task_queue_stats.unwrap();
        assert_eq!(stats.approximate_backlog_count, 7);

        // Without report_stats there are none.
        let mut merged = PhysicalTaskQueueInfo::default();
        merge_queue(&mut merged, PhysicalTaskQueueInfo::default());
        assert_eq!(merged.task_queue_stats, None);

        let mut stats = Stats::default();
        let queue = |count| {
            let stats = TaskQueueStats {
                approximate_backlog_count: count,
                ..Default::default()
            };
            BTreeMap::from([(1, stats), (3, stats)])
        };
        stats.add(&queue(1));
        stats.add(&queue(2));
        assert_eq!(stats.total.approximate_backlog_count, 6);
        assert_eq!(stats.by_priority[&3].approximate_backlog_count, 3);
    }
}
