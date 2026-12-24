//! What `SyncDeploymentUserData` does to the deployment data of a task queue.
//!
//! The data has an old format (`versions`, `unversioned_ramp_data`) and a new one
//! (`deployments_data`). A change in one format has to take back what the other one says about the
//! same deployment.

use std::collections::BTreeMap;

use prost_types::Timestamp;
use temporal_proto::temporal::api::deployment::v1::RoutingConfig;
use temporal_proto::temporal::server::api::deployment::v1::{
    DeploymentVersionData, WorkerDeploymentVersionData,
};
use temporal_proto::temporal::server::api::matchingservice::v1::SyncDeploymentUserDataRequest;
use temporal_proto::temporal::server::api::matchingservice::v1::sync_deployment_user_data_request::Operation;
use temporal_proto::temporal::server::api::persistence::v1::{
    DeploymentData, TaskQueueUserData, WorkerDeploymentData,
};
use temporal_worker_versioning::deployment_data::{clean_up_deleted_versions, find_old_version};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Synced {
    pub changed: bool,
    pub routing_config_changed: bool,
}

/// Applies the request to the data of all its task queue types.
pub fn sync(
    data: &mut TaskQueueUserData,
    request: &SyncDeploymentUserDataRequest,
    max_versions: usize,
    now: Timestamp,
) -> Synced {
    let mut synced = Synced::default();
    for task_type in &request.task_queue_types {
        let per_type = data.per_type.entry(*task_type).or_default();
        let data = per_type.deployment_data.get_or_insert_default();
        match &request.operation {
            Some(Operation::UpdateVersionData(new)) => {
                synced.changed |= update_old_format(data, &request.deployment_name, new);
            }
            Some(Operation::ForgetVersion(version)) => {
                let name = &version.deployment_name;
                let mut deployment = data.deployments_data.remove(name);
                let forget = std::slice::from_ref(&version.build_id);
                let removed = remove_versions(data, name, deployment.as_mut(), forget);
                synced.changed |= removed.any;
                if let Some(deployment) = deployment.filter(|_| !removed.last) {
                    data.deployments_data.insert(name.clone(), deployment);
                }
            }
            None => update_deployment(data, request, max_versions, now, &mut synced),
        }
    }
    synced
}

fn is_after(a: Option<Timestamp>, b: Option<Timestamp>) -> bool {
    let time = |t: Option<Timestamp>| t.map_or((0, 0), |t| (t.seconds, t.nanos));
    time(a) > time(b)
}

/// Returns whether there was a change. Older data than what is there has no effect.
fn update_old_format(
    data: &mut DeploymentData,
    deployment_name: &str,
    new: &DeploymentVersionData,
) -> bool {
    let Some(version) = &new.version else {
        // The unversioned workers are ramping.
        let current = data.unversioned_ramp_data.as_ref();
        if is_after(
            current.and_then(|d| d.routing_update_time),
            new.routing_update_time,
        ) {
            return false;
        }
        if new.ramping_since_time.is_some() {
            data.unversioned_ramp_data = Some(new.clone());
        } else {
            data.unversioned_ramp_data = None;
            if let Some(config) = routing_config(data, deployment_name) {
                clear_ramping(config);
            }
        }
        return true;
    };
    let old = match find_old_version(data, version) {
        Some(index) => {
            let old = &mut data.versions[index];
            if is_after(old.routing_update_time, new.routing_update_time) {
                return false;
            }
            Some(std::mem::replace(old, new.clone()))
        }
        None => {
            data.versions.push(new.clone());
            None
        }
    };
    if let Some(config) = routing_config(data, &version.deployment_name) {
        if new.ramping_since_time.is_some() {
            clear_ramping(config);
        }
        let was_current = old.is_some_and(|old| old.current_since_time.is_some());
        if was_current || new.current_since_time.is_some() {
            config.current_version = String::new();
            config.current_deployment_version = None;
            config.current_version_changed_time = None;
        }
    }
    true
}

fn routing_config<'a>(data: &'a mut DeploymentData, name: &str) -> Option<&'a mut RoutingConfig> {
    data.deployments_data.get_mut(name)?.routing_config.as_mut()
}

fn clear_ramping(config: &mut RoutingConfig) {
    config.ramping_deployment_version = None;
    config.ramping_version_percentage = 0.0;
    config.ramping_version_percentage_changed_time = None;
    config.ramping_version_changed_time = None;
}

fn update_deployment(
    data: &mut DeploymentData,
    request: &SyncDeploymentUserDataRequest,
    max_versions: usize,
    now: Timestamp,
    synced: &mut Synced,
) {
    let name = &request.deployment_name;
    let mut deployment = data.deployments_data.remove(name).unwrap_or_default();

    let revision = |config: Option<&RoutingConfig>| config.map_or(0, |c| c.revision_number);
    let config = request.update_routing_config.as_ref();
    if revision(config) > revision(deployment.routing_config.as_ref()) {
        deployment.routing_config = config.cloned();
        synced.changed = true;
        synced.routing_config_changed = true;
    }

    for (build_id, new) in &request.upsert_versions_data {
        // Equal revisions are accepted because the workflow that sends them may have been rolled
        // back to a version that does not count them.
        let existing = deployment.versions.get(build_id);
        if existing.is_some_and(|old| old.revision_number > new.revision_number) {
            continue;
        }
        deployment.versions.insert(build_id.clone(), new.clone());
        synced.changed = true;
        if new.deleted {
            remove_old_version(data, name, build_id);
        }
    }

    let removed = remove_versions(data, name, Some(&mut deployment), &request.forget_versions);
    synced.changed |= removed.any;

    // With a new routing config the old format has no say in this deployment any more. If its
    // versions stayed, unsetting the current version would bring back an older one instead of the
    // unversioned workers. As in Go, the types after the first one that changed do this too.
    if synced.routing_config_changed {
        migrate_old_versions(data, name, &mut deployment.versions);
    }
    synced.changed |= clean_up_deleted_versions(&mut deployment, max_versions, now);

    if !removed.last {
        data.deployments_data.insert(name.clone(), deployment);
    }
}

struct Removed {
    any: bool,
    /// The deployment lost its last version, so its entry has to go.
    last: bool,
}

/// Removes the versions from both formats.
fn remove_versions(
    data: &mut DeploymentData,
    name: &str,
    deployment: Option<&mut WorkerDeploymentData>,
    build_ids: &[String],
) -> Removed {
    let mut versions = deployment.map(|d| &mut d.versions);
    let (mut in_new, mut in_old) = (false, false);
    for build_id in build_ids {
        let versions = versions.as_mut();
        in_new |= versions.is_some_and(|v| v.remove(build_id).is_some());
        in_old |= remove_old_version(data, name, build_id);
    }
    Removed {
        any: in_new || in_old,
        last: in_new && versions.is_some_and(|v| v.is_empty()),
    }
}

fn remove_old_version(data: &mut DeploymentData, name: &str, build_id: &str) -> bool {
    let index = data.versions.iter().position(|v| {
        let version = v.version.as_ref();
        version.is_some_and(|v| v.deployment_name == name && v.build_id == build_id)
    });
    index.map(|index| data.versions.remove(index)).is_some()
}

fn migrate_old_versions(
    data: &mut DeploymentData,
    name: &str,
    versions: &mut BTreeMap<String, WorkerDeploymentVersionData>,
) {
    data.versions.retain(|old| {
        let Some(version) = old.version.as_ref().filter(|v| v.deployment_name == name) else {
            return true;
        };
        versions
            .entry(version.build_id.clone())
            .or_insert_with(|| WorkerDeploymentVersionData {
                status: old.status,
                ..Default::default()
            });
        false
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use temporal_proto::temporal::api::deployment::v1::WorkerDeploymentVersion as ExternalVersion;
    use temporal_proto::temporal::server::api::deployment::v1::WorkerDeploymentVersion;

    const WORKFLOW: i32 = 1;
    const ACTIVITY: i32 = 2;

    fn at(seconds: i64) -> Option<Timestamp> {
        Some(Timestamp { seconds, nanos: 0 })
    }

    fn old(name: &str, build_id: &str, updated: i64) -> DeploymentVersionData {
        DeploymentVersionData {
            version: Some(WorkerDeploymentVersion {
                deployment_name: name.into(),
                build_id: build_id.into(),
            }),
            routing_update_time: at(updated),
            ..Default::default()
        }
    }

    fn version(revision_number: i64) -> WorkerDeploymentVersionData {
        WorkerDeploymentVersionData {
            revision_number,
            ..Default::default()
        }
    }

    fn config(revision_number: i64, build_id: &str) -> RoutingConfig {
        let version = ExternalVersion {
            deployment_name: "foo".into(),
            build_id: build_id.into(),
        };
        RoutingConfig {
            current_deployment_version: Some(version.clone()),
            ramping_deployment_version: Some(version),
            ramping_version_percentage: 10.0,
            revision_number,
            ..Default::default()
        }
    }

    fn request() -> SyncDeploymentUserDataRequest {
        SyncDeploymentUserDataRequest {
            deployment_name: "foo".into(),
            task_queue_types: vec![WORKFLOW],
            ..Default::default()
        }
    }

    fn apply(
        data: &mut TaskQueueUserData,
        request: &SyncDeploymentUserDataRequest,
    ) -> (bool, bool) {
        let synced = sync(data, request, 100, at(1_000).unwrap());
        (synced.changed, synced.routing_config_changed)
    }

    fn deployments(data: &mut TaskQueueUserData, task_type: i32) -> &mut DeploymentData {
        let per_type = data.per_type.entry(task_type).or_default();
        per_type.deployment_data.get_or_insert_default()
    }

    #[test]
    fn takes_only_newer_routing_configs() {
        let mut data = TaskQueueUserData::default();
        let mut r = request();
        r.update_routing_config = Some(config(2, "a"));
        assert_eq!(apply(&mut data, &r), (true, true));
        assert_eq!(apply(&mut data, &r), (false, false));
        r.update_routing_config = Some(config(1, "b"));
        assert_eq!(apply(&mut data, &r), (false, false));
        let foo = &deployments(&mut data, WORKFLOW).deployments_data["foo"];
        assert_eq!(foo.routing_config, Some(config(2, "a")));
    }

    #[test]
    fn upserts_versions_unless_they_are_stale() {
        let mut data = TaskQueueUserData::default();
        let mut r = request();
        r.upsert_versions_data = [("a".to_owned(), version(3))].into();
        assert_eq!(apply(&mut data, &r), (true, false));
        // The same revision is written again.
        assert_eq!(apply(&mut data, &r), (true, false));
        r.upsert_versions_data = [("a".to_owned(), version(2))].into();
        assert_eq!(apply(&mut data, &r), (false, false));
        let foo = &deployments(&mut data, WORKFLOW).deployments_data["foo"];
        assert_eq!(foo.versions["a"].revision_number, 3);
    }

    #[test]
    fn new_routing_config_migrates_old_versions_of_its_deployment() {
        let mut data = TaskQueueUserData::default();
        for task_type in [WORKFLOW, ACTIVITY] {
            deployments(&mut data, task_type).versions =
                vec![old("foo", "a", 1), old("bar", "b", 1)];
        }
        let mut r = request();
        r.task_queue_types.push(ACTIVITY);
        r.update_routing_config = Some(config(1, "a"));
        assert_eq!(apply(&mut data, &r), (true, true));
        for task_type in [WORKFLOW, ACTIVITY] {
            let data = deployments(&mut data, task_type);
            assert_eq!(data.versions, [old("bar", "b", 1)]);
            assert!(data.deployments_data["foo"].versions.contains_key("a"));
        }
    }

    #[test]
    fn deployment_goes_with_its_last_version() {
        let mut data = TaskQueueUserData::default();
        let mut r = request();
        r.upsert_versions_data = [("a", 1), ("b", 1)]
            .map(|(id, revision)| (id.to_owned(), version(revision)))
            .into();
        apply(&mut data, &r);
        let mut r = request();
        r.forget_versions = vec!["a".into(), "unknown".into()];
        assert_eq!(apply(&mut data, &r), (true, false));
        let left = &deployments(&mut data, WORKFLOW).deployments_data["foo"];
        assert_eq!(left.versions.keys().collect::<Vec<_>>(), ["b"]);

        let forget = Operation::ForgetVersion(WorkerDeploymentVersion {
            deployment_name: "foo".into(),
            build_id: "b".into(),
        });
        r = request();
        r.operation = Some(forget);
        assert_eq!(apply(&mut data, &r), (true, false));
        assert!(deployments(&mut data, WORKFLOW).deployments_data.is_empty());
        assert_eq!(apply(&mut data, &r), (false, false));
    }

    #[test]
    fn deleted_version_leaves_the_old_format() {
        let mut data = TaskQueueUserData::default();
        deployments(&mut data, WORKFLOW).versions = vec![old("foo", "a", 1), old("foo", "b", 1)];
        let mut r = request();
        let mut deleted = version(1);
        deleted.deleted = true;
        deleted.update_time = at(1_000);
        r.upsert_versions_data = [("a".to_owned(), deleted)].into();
        assert_eq!(apply(&mut data, &r), (true, false));
        let data = deployments(&mut data, WORKFLOW);
        assert_eq!(data.versions, [old("foo", "b", 1)]);
        assert!(data.deployments_data["foo"].versions["a"].deleted);
    }

    #[test]
    fn old_format_update_takes_the_role_from_the_new_format() {
        let mut data = TaskQueueUserData::default();
        let mut r = request();
        r.update_routing_config = Some(config(1, "a"));
        apply(&mut data, &r);

        let mut current = old("foo", "b", 5);
        current.current_since_time = at(5);
        r = request();
        r.operation = Some(Operation::UpdateVersionData(current.clone()));
        assert_eq!(apply(&mut data, &r), (true, false));
        let routing = |data: &mut TaskQueueUserData| {
            let foo = &deployments(data, WORKFLOW).deployments_data["foo"];
            foo.routing_config.clone().unwrap()
        };
        let left = routing(&mut data);
        assert_eq!(left.current_deployment_version, None);
        assert!(left.ramping_deployment_version.is_some());

        r.operation = Some(Operation::UpdateVersionData(old("foo", "b", 4)));
        assert_eq!(apply(&mut data, &r), (false, false));
        assert_eq!(deployments(&mut data, WORKFLOW).versions, [current]);
    }

    #[test]
    fn unversioned_ramp_is_set_and_unset() {
        let mut data = TaskQueueUserData::default();
        let mut r = request();
        r.update_routing_config = Some(config(1, "a"));
        apply(&mut data, &r);

        let ramp = |since: Option<Timestamp>, updated| DeploymentVersionData {
            ramping_since_time: since,
            routing_update_time: at(updated),
            ..Default::default()
        };
        r = request();
        r.operation = Some(Operation::UpdateVersionData(ramp(at(5), 5)));
        assert_eq!(apply(&mut data, &r), (true, false));
        r.operation = Some(Operation::UpdateVersionData(ramp(None, 4)));
        assert_eq!(apply(&mut data, &r), (false, false));
        r.operation = Some(Operation::UpdateVersionData(ramp(None, 6)));
        assert_eq!(apply(&mut data, &r), (true, false));
        let data = deployments(&mut data, WORKFLOW);
        assert_eq!(data.unversioned_ramp_data, None);
        let left = data.deployments_data["foo"]
            .routing_config
            .as_ref()
            .unwrap();
        assert_eq!(left.ramping_deployment_version, None);
        assert!(left.current_deployment_version.is_some());
    }
}
