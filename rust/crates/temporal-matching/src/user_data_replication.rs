//! User data of task queues that comes from, or goes to, the other clusters of a namespace.

use std::collections::BTreeMap;
use std::sync::Arc;

use temporal_common::metrics::{Tag, defs, tags};
use temporal_dynamicconfig::keys;
use temporal_namespace::Namespace;
use temporal_proto::temporal::api::enums::v1::TaskQueueType;
use temporal_proto::temporal::server::api::enums::v1::ReplicationTaskType;
use temporal_proto::temporal::server::api::matchingservice::v1::{
    ApplyTaskQueueUserDataReplicationEventRequest, ApplyTaskQueueUserDataReplicationEventResponse,
    ReplicateTaskQueueUserDataRequest, ReplicateTaskQueueUserDataResponse,
};
use temporal_proto::temporal::server::api::persistence::v1::{
    BuildId, TaskQueueUserData, VersioningData, build_id::State,
};
use temporal_proto::temporal::server::api::replication::v1::{
    ReplicationTask, TaskQueueUserDataAttributes, replication_task::Attributes,
};
use temporal_worker_versioning::search_attributes::workflows_exist_for_build_id;

use crate::call::CallContext;
use crate::clock::TimeSource;
use crate::engine::Engine;
use crate::error::Result;
use crate::hlc::{self, Clock};
use crate::user_data::{Change, UpdateOptions};
use crate::user_data_merge::{Conflict, SelectionReason, merge_deployments, select_base};
use crate::version_sets::{
    build_id_deltas, clear_tombstones, find_build_id, merge_versioning_data,
};

fn clock_details(
    current: Option<&TaskQueueUserData>,
    incoming: &TaskQueueUserData,
) -> serde_json::Value {
    let mut fields = serde_json::json!({});
    for (key, clock) in [
        ("incoming_hlc", incoming.clock.as_ref()),
        ("current_hlc", current.and_then(|c| c.clock.as_ref())),
    ] {
        if let Some(c) = clock {
            fields[key] = serde_json::json!({"wall_clock":c.wall_clock,"version":c.version,"cluster_id":c.cluster_id});
        }
    }
    fields
}

impl Engine {
    /// Sends user data to the other clusters.
    pub(crate) async fn replicate_user_data(
        &self,
        request: ReplicateTaskQueueUserDataRequest,
    ) -> Result<ReplicateTaskQueueUserDataResponse> {
        let Some(queue) = &self.services.replication else {
            return Ok(ReplicateTaskQueueUserDataResponse {});
        };
        let attributes = TaskQueueUserDataAttributes {
            namespace_id: request.namespace_id,
            task_queue_name: request.task_queue,
            user_data: request.user_data,
        };
        let task = ReplicationTask {
            task_type: ReplicationTaskType::TaskQueueUserData.into(),
            attributes: Some(Attributes::TaskQueueUserDataAttributes(attributes)),
            ..Default::default()
        };
        queue.lock().await.publish(&mut task.into()).await?;
        Ok(ReplicateTaskQueueUserDataResponse {})
    }

    /// Merges user data from another cluster into that of this one.
    pub(crate) async fn apply_replicated_user_data(
        self: &Arc<Self>,
        request: ApplyTaskQueueUserDataReplicationEventRequest,
        call: CallContext,
    ) -> Result<ApplyTaskQueueUserDataReplicationEventResponse> {
        let mut observation = crate::replication_events::root_info(
            keys::TASK_QUEUE_USER_DATA_REPLICATION_EVENTS
                .get(&self.config)
                .get(),
            request.replication_info.as_ref(),
            &self.services.queues.current_cluster,
            &self.services.local_host,
        );
        let mut write = crate::replication_events::WriteObservation::default();
        let mut fields = serde_json::Value::Null;
        let mut snapshots = None;
        let incoming = request.user_data.unwrap_or_default();
        let mut stage = "namespace_lookup";
        let result: Result<_> = async {
            let namespaces = &self.services.queues.namespaces;
            let namespace = namespaces.by_id(&request.namespace_id).await?;
            if let Some(info) = &mut observation {
                namespace.name().clone_into(&mut info.namespace);
            }
            stage = "partition_load";
            let manager = self
                .load_owner(&request.namespace_id, &request.task_queue)
                .await?;
            let merge_enabled = keys::MATCHING_ENABLE_TASK_QUEUE_USER_DATA_REVISION_MERGE
                .get(&self.config)
                .value(namespace.name());
            // Which of the removed build IDs still have workflows. Go looks that up while it holds the
            // lock of the user data. Here the update starts over if the data has changed meanwhile.
            let mut in_use = BTreeMap::new();
            loop {
                write.stage="";
                stage = "initialization_wait";
                let current = manager.user_data.latest_user_data().await?;
                let current = current.as_ref().and_then(|d| d.data.clone());
                stage="build_id_revival_visibility_check";
                if observation.is_some(){ fields=clock_details(current.as_ref(),&incoming); }
                for build_id in removed_build_ids(&current.unwrap_or_default(), &incoming) {
                    if in_use.contains_key(&build_id) {
                        continue;
                    }
                    let exist = workflows_exist_for_build_id(
                        &*self.services.visibility,
                        namespace.id(),
                        namespace.name(),
                        &request.task_queue,
                        &build_id,
                    )
                    .await?;
                    in_use.insert(build_id, exist);
                }
                let mut is_outdated = false;
                let update = |current: &TaskQueueUserData| {
                    let removed = removed_build_ids(current, &incoming);
                    if removed.iter().any(|id| !in_use.contains_key(id)) {
                        is_outdated = true;
                        return Ok(Change::Unmodified);
                    }
                    let mut revive = removed;
                    revive.retain(|id| in_use[id]);
                    let revived_count=std::cell::Cell::new(0usize);
                    let merged = merge(current, &incoming, &revive, merge_enabled, |build_id| {
                        revived_count.set(revived_count.get()+1);
                        tracing::info!(
                            namespace = namespace.name(),
                            task_queue = request.task_queue,
                            build_id = build_id.id,
                            "Revived build ID while applying replication event"
                        );
                        let time = &*self.services.queues.time;
                        revived(build_id, self.services.cluster_id, time)
                    });
                    if observation.is_some(){
                        fields=clock_details(Some(current),&incoming);
                        fields["base_selection_reason"]=serde_json::json!(merged.reason.as_str());
                        fields["revision_merge_enabled"]=serde_json::json!(merge_enabled);
                        fields["merge_deployment_data"]=serde_json::json!(merge_enabled && !matches!((&current.clock,&incoming.clock),(Some(a),Some(b)) if hlc::compare(a,b).is_le()));
                        fields["merge_conflict_count"]=serde_json::json!(merged.conflicts.len());
                        fields["revived_build_id_count"]=serde_json::json!(revived_count.get());
                        snapshots=Some((current.clone(),merged.data.clone()));
                    }
                    for conflict in &merged.conflicts {
                        self.record_conflict(
                            &namespace,
                            &request.task_queue,
                            conflict,
                            merged.reason,
                        );
                    }
                    Ok(Change::Update {
                        data: merged.data,
                        // The other clusters believe that the build IDs are gone.
                        replicate: !revive.is_empty(),
                    })
                };
                // Without the limit of task queues per build ID, so that the change always applies.
                let options = UpdateOptions {
                    source: "ApplyTaskQueueUserDataReplicationEvent",
                    replication_info: observation
                        .clone()
                        .or_else(|| request.replication_info.clone()),
                    ..Default::default()
                };

                manager
                    .user_data
                    .update_observed(options, call.deadline, update,observation.as_ref().map(|_| &mut write))
                    .await?;
                if !is_outdated {
                    return Ok(ApplyTaskQueueUserDataReplicationEventResponse {});
                }
            }
        }
        .await;
        if let Some(info) = observation {
            if let Some((cached, result)) = snapshots
                && let Some(summary) =
                    crate::replication_events::summary::summarize([&incoming, &cached, &result])
            {
                fields["deployment_merge"] = summary;
            }
            if !write.stage.is_empty() {
                stage = write.stage;
            }
            crate::replication_events::root_apply(
                &info,
                &request.namespace_id,
                &request.task_queue,
                stage,
                write,
                fields,
                result.as_ref().err(),
            );
        }
        result
    }

    fn record_conflict(
        &self,
        namespace: &Namespace,
        task_queue: &str,
        conflict: &Conflict,
        reason: SelectionReason,
    ) {
        let task_type = TaskQueueType::try_from(conflict.task_queue_type).unwrap_or_default();
        let conflict_type = conflict.conflict_type.as_str();
        defs::TASK_QUEUE_USER_DATA_REPLICATION_EQUAL_REVISION_CONFLICTS
            .with(&self.services.queues.metrics)
            .record_with(
                1,
                &[
                    tags::namespace(namespace.name()),
                    tags::task_queue_type(task_type),
                    Tag::new("conflict_type", conflict_type),
                    Tag::new("resolution", reason.as_str()),
                ],
            );
        tracing::warn!(
            namespace = namespace.name(),
            task_queue,
            ?task_type,
            deployment = conflict.deployment_name,
            build_id = conflict.build_id,
            conflict_type,
            revision = conflict.revision_number,
            selected_side = reason.selected_source(),
            resolution = reason.as_str(),
            "conflicting task queue user data with the same revision"
        );
    }
}

fn removed_build_ids(current: &TaskQueueUserData, incoming: &TaskQueueUserData) -> Vec<String> {
    let none = VersioningData::default();
    let current = current.versioning_data.as_ref().unwrap_or(&none);
    let incoming = incoming.versioning_data.as_ref().unwrap_or(&none);
    build_id_deltas(current, incoming).1
}

/// An active build ID that is newer than its tombstone.
fn revived(build_id: &BuildId, cluster_id: i64, time: &dyn TimeSource) -> BuildId {
    let deleted = build_id.state_update_timestamp;
    let mut clock = hlc::next(&deleted.unwrap_or_else(|| hlc::zero(cluster_id)), time);
    clock.cluster_id = cluster_id;
    BuildId {
        state: State::Active as i32,
        state_update_timestamp: Some(clock),
        ..build_id.clone()
    }
}

struct Merged {
    data: TaskQueueUserData,
    conflicts: Vec<Conflict>,
    reason: SelectionReason,
}

/// The later clock selects the base. Newer data replaces the rest, so that versions it does not
/// have are deleted. Older data, for example delayed after a failover, still adds deployment
/// versions and higher revisions, and so does data without a clock.
///
/// `revive` are the build IDs that workflows still use although the incoming data has them removed.
fn merge(
    current: &TaskQueueUserData,
    incoming: &TaskQueueUserData,
    revive: &[String],
    merge_enabled: bool,
    revived: impl Fn(&BuildId) -> BuildId,
) -> Merged {
    let (base, other, reason) = select_base(current, incoming);
    let is_newer = match (&current.clock, &incoming.clock) {
        (Some(current), Some(incoming)) => hlc::compare(current, incoming).is_le(),
        _ => false,
    };
    let (mut data, conflicts) = if merge_enabled && !is_newer {
        merge_deployments(base, other)
    } else {
        (base.clone(), Vec::new())
    };
    let sets = match (&current.versioning_data, &incoming.versioning_data) {
        (Some(current), Some(incoming)) => Some(merge_versioning_data(current, incoming)),
        (current, incoming) => current.clone().or_else(|| incoming.clone()),
    };
    if let Some(mut sets) = sets {
        let rules = base.versioning_data.clone().unwrap_or_default();
        sets.assignment_rules = rules.assignment_rules;
        sets.redirect_rules = rules.redirect_rules;
        for build_id in revive {
            revive_build_id(&mut sets, build_id, &mut data.clock, &revived);
        }
        // The tombstones have done their work.
        data.versioning_data = Some(clear_tombstones(&sets));
    }
    Merged {
        data,
        conflicts,
        reason,
    }
}

fn revive_build_id(
    data: &mut VersioningData,
    build_id: &str,
    clock: &mut Option<Clock>,
    revived: impl Fn(&BuildId) -> BuildId,
) {
    let Some((set, index)) = find_build_id(data, build_id) else {
        return;
    };
    let build_ids = &mut data.version_sets[set].build_ids;
    let used = &mut build_ids[index];
    *used = revived(used);
    *clock = hlc::max_optional(clock.as_ref(), used.state_update_timestamp.as_ref());
    // If the default was deleted too, the set would now get a wrong one.
    if let Some(default) = build_ids.last_mut()
        && default.state == State::Deleted as i32
    {
        // Go advances the queue clock with the original default tombstone.
        // Its replacement gets a newer build clock only, unless itself in use.
        *clock = hlc::max_optional(clock.as_ref(), default.state_update_timestamp.as_ref());
        *default = revived(default);
    }
}

#[cfg(test)]
mod tests {
    use temporal_proto::temporal::api::deployment::v1::RoutingConfig;
    use temporal_proto::temporal::server::api::persistence::v1::{
        AssignmentRule, CompatibleVersionSet, DeploymentData, TaskQueueTypeUserData,
        WorkerDeploymentData,
    };

    use super::*;

    fn clock(wall_clock: i64) -> Option<Clock> {
        Some(Clock {
            wall_clock,
            version: 0,
            cluster_id: 1,
        })
    }

    fn build_id(id: &str, state: State, at: i64) -> BuildId {
        BuildId {
            id: id.into(),
            state: state.into(),
            state_update_timestamp: clock(at),
            became_default_timestamp: clock(1),
        }
    }

    fn data(at: Option<Clock>, build_ids: Vec<BuildId>) -> TaskQueueUserData {
        TaskQueueUserData {
            clock: at,
            versioning_data: Some(VersioningData {
                version_sets: vec![CompatibleVersionSet {
                    set_ids: vec!["set".into()],
                    build_ids,
                    became_default_timestamp: clock(1),
                }],
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    fn with_deployments(mut data: TaskQueueUserData, names: &[(&str, i64)]) -> TaskQueueUserData {
        let deployments = names.iter().map(|&(name, revision_number)| {
            let deployment = WorkerDeploymentData {
                routing_config: Some(RoutingConfig {
                    revision_number,
                    ..Default::default()
                }),
                ..Default::default()
            };
            (name.to_owned(), deployment)
        });
        let per_type = TaskQueueTypeUserData {
            deployment_data: Some(DeploymentData {
                deployments_data: deployments.collect(),
                ..Default::default()
            }),
            ..Default::default()
        };
        data.per_type.insert(1, per_type);
        data
    }

    fn deployments(data: &TaskQueueUserData) -> Vec<(&str, i64)> {
        let data = data.per_type[&1].deployment_data.as_ref().unwrap();
        let deployments = data.deployments_data.iter();
        deployments
            .map(|(name, d)| {
                (
                    name.as_str(),
                    d.routing_config.as_ref().unwrap().revision_number,
                )
            })
            .collect()
    }

    fn revive_at(at: i64) -> impl Fn(&BuildId) -> BuildId {
        move |b| build_id(&b.id, State::Active, at)
    }

    #[test]
    fn removed_build_ids_that_are_in_use_come_back_with_their_default() {
        let current = data(
            clock(10),
            vec![
                build_id("a", State::Active, 1),
                build_id("b", State::Active, 1),
                build_id("c", State::Active, 1),
            ],
        );
        let incoming = data(
            clock(20),
            vec![
                build_id("a", State::Deleted, 20),
                build_id("b", State::Deleted, 20),
                build_id("c", State::Deleted, 20),
            ],
        );
        assert_eq!(removed_build_ids(&current, &incoming), ["a", "b", "c"]);

        let merged = merge(&current, &incoming, &["a".into()], true, revive_at(30)).data;
        let sets = &merged.versioning_data.unwrap().version_sets;
        let ids: Vec<_> = sets[0].build_ids.iter().map(|b| b.id.as_str()).collect();
        assert_eq!(ids, ["a", "c"]);
        assert_eq!(merged.clock, clock(30));

        // Nobody uses them.
        let merged = merge(&current, &incoming, &[], true, revive_at(30)).data;
        assert!(merged.versioning_data.unwrap().version_sets.is_empty());
        assert_eq!(merged.clock, clock(20));
    }

    #[test]
    fn derived_default_revival_keeps_the_tombstone_clock_on_the_queue() {
        let used = build_id("used", State::Deleted, 10);
        let mut default = build_id("default", State::Deleted, 20);
        default.became_default_timestamp = clock(2);
        let incoming = data(clock(20), vec![used, default]);
        let merged = merge(
            &Default::default(),
            &incoming,
            &["used".into()],
            true,
            |b| build_id(&b.id, State::Active, if b.id == "used" { 11 } else { 21 }),
        );
        assert_eq!(merged.data.clock, clock(20));
        let sets = merged.data.versioning_data.unwrap().version_sets;
        assert_eq!(sets[0].build_ids[1].state_update_timestamp, clock(21));
    }

    #[test]
    fn rules_come_from_the_later_side() {
        let with_rules = |at, count| {
            let mut data = data(clock(at), vec![build_id("a", State::Active, 1)]);
            let rules = vec![AssignmentRule::default(); count];
            data.versioning_data.as_mut().unwrap().assignment_rules = rules;
            data
        };
        let (older, newer) = (with_rules(1, 1), with_rules(2, 2));
        for (current, incoming) in [(&older, &newer), (&newer, &older)] {
            let merged = merge(current, incoming, &[], true, revive_at(3)).data;
            assert_eq!(merged.versioning_data.unwrap().assignment_rules.len(), 2);
        }
    }

    #[test]
    fn only_newer_data_deletes_deployments() {
        let side = |at, names: &[_]| with_deployments(data(at, vec![]), names);
        let run = |current: &_, incoming: &_, enabled| {
            let merged = merge(current, incoming, &[], enabled, revive_at(3)).data;
            let found = deployments(&merged);
            found
                .into_iter()
                .map(|(name, revision)| format!("{name}{revision}"))
                .collect::<Vec<_>>()
        };
        let old = side(clock(1), &[("a", 1), ("b", 5)]);
        let new = side(clock(2), &[("b", 2)]);
        assert_eq!(run(&old, &new, true), ["b2"]);
        assert_eq!(run(&new, &old, true), ["a1", "b5"]);
        assert_eq!(run(&new, &old, false), ["b2"]);
        // Nobody knows which one is newer.
        let unknown = side(None, &[("b", 2)]);
        assert_eq!(run(&old, &unknown, true), ["a1", "b5"]);
        assert_eq!(run(&unknown, &old, true), ["a1", "b5"]);
        assert!(run(&old, &old, true).contains(&"a1".to_owned()));
    }

    #[test]
    fn a_revived_build_id_is_newer_than_its_tombstone() {
        let time = crate::clock::RealTimeSource;
        let deleted = build_id("a", State::Deleted, i64::MAX / 2);
        let revived = revived(&deleted, 7, &time);
        assert_eq!(revived.state, State::Active as i32);
        let stamp = revived.state_update_timestamp.unwrap();
        assert_eq!(stamp.cluster_id, 7);
        assert!(hlc::compare(&stamp, &deleted.state_update_timestamp.unwrap()).is_gt());
        assert_eq!(revived.became_default_timestamp, clock(1));
    }
}
