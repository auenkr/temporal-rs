//! Merges the user data of two clusters. Port of `task_queue_user_data_merge.go`.
//!
//! One side is the base and supplies the config, fairness state, versioning rules and legacy
//! deployment data. Worker deployments have their own revisions and are merged one by one.

use std::collections::btree_map::Entry;

use temporal_proto::temporal::api::deployment::v1::RoutingConfig;
use temporal_proto::temporal::server::api::deployment::v1::WorkerDeploymentVersionData;
use temporal_proto::temporal::server::api::persistence::v1::{
    TaskQueueUserData, WorkerDeploymentData,
};

use crate::hlc;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SelectionReason {
    CurrentParentClock,
    IncomingParentClock,
    /// The clocks are equal or both missing.
    IncomingFallback,
}

impl SelectionReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::CurrentParentClock => "current_parent_clock",
            Self::IncomingParentClock => "incoming_parent_clock",
            Self::IncomingFallback => "incoming_clock_fallback",
        }
    }

    pub fn selected_source(self) -> &'static str {
        match self {
            Self::CurrentParentClock => "current",
            Self::IncomingParentClock | Self::IncomingFallback => "incoming",
        }
    }
}

/// Returns the base, the other side, and why. The later clock wins.
pub fn select_base<'a>(
    current: &'a TaskQueueUserData,
    incoming: &'a TaskQueueUserData,
) -> (
    &'a TaskQueueUserData,
    &'a TaskQueueUserData,
    SelectionReason,
) {
    let order = hlc::compare_optional(current.clock.as_ref(), incoming.clock.as_ref());
    if order.is_gt() {
        (current, incoming, SelectionReason::CurrentParentClock)
    } else if order.is_lt() {
        (incoming, current, SelectionReason::IncomingParentClock)
    } else {
        (incoming, current, SelectionReason::IncomingFallback)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConflictType {
    RoutingConfig,
    VersionData,
}

impl ConflictType {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::RoutingConfig => "routing_config",
            Self::VersionData => "version_data",
        }
    }
}

/// Both sides have different data with the same revision; the base was kept.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Conflict {
    pub conflict_type: ConflictType,
    pub task_queue_type: i32,
    pub deployment_name: String,
    /// Empty for a routing config.
    pub build_id: String,
    pub revision_number: i64,
}

/// Adds the deployments and versions of `other` to `base`. If both have a routing config or a
/// version, the higher revision wins, and the base wins if they are equal.
pub fn merge_deployments(
    base: &TaskQueueUserData,
    other: &TaskQueueUserData,
) -> (TaskQueueUserData, Vec<Conflict>) {
    let mut merged = base.clone();
    let mut conflicts = Vec::new();
    for (&task_queue_type, other) in &other.per_type {
        let Some(other) = &other.deployment_data else {
            continue;
        };
        if other.deployments_data.is_empty() {
            continue;
        }
        let deployments = &mut merged
            .per_type
            .entry(task_queue_type)
            .or_default()
            .deployment_data
            .get_or_insert_default()
            .deployments_data;
        for (name, other) in &other.deployments_data {
            match deployments.entry(name.clone()) {
                Entry::Vacant(entry) => {
                    entry.insert(other.clone());
                }
                Entry::Occupied(mut entry) => {
                    let conflict = |conflict_type, build_id: &str, revision_number| Conflict {
                        conflict_type,
                        task_queue_type,
                        deployment_name: name.clone(),
                        build_id: build_id.to_owned(),
                        revision_number,
                    };
                    merge_deployment(entry.get_mut(), other, conflict, &mut conflicts);
                }
            }
        }
    }
    (merged, conflicts)
}

fn merge_deployment(
    base: &mut WorkerDeploymentData,
    other: &WorkerDeploymentData,
    conflict: impl Fn(ConflictType, &str, i64) -> Conflict,
    conflicts: &mut Vec<Conflict>,
) {
    if let Some(other) = &other.routing_config {
        match &mut base.routing_config {
            None => base.routing_config = Some(other.clone()),
            Some(base) => {
                if select_revision(base, other) {
                    let revision = base.revision_number;
                    conflicts.push(conflict(ConflictType::RoutingConfig, "", revision));
                }
            }
        }
    }
    for (build_id, other) in &other.versions {
        match base.versions.entry(build_id.clone()) {
            Entry::Vacant(entry) => {
                entry.insert(other.clone());
            }
            Entry::Occupied(mut entry) => {
                let base = entry.get_mut();
                if select_revision(base, other) {
                    let revision = base.revision_number;
                    conflicts.push(conflict(ConflictType::VersionData, build_id, revision));
                }
            }
        }
    }
}

trait Revisioned: Clone + PartialEq {
    fn revision(&self) -> i64;
}

impl Revisioned for RoutingConfig {
    fn revision(&self) -> i64 {
        self.revision_number
    }
}

impl Revisioned for WorkerDeploymentVersionData {
    fn revision(&self) -> i64 {
        self.revision_number
    }
}

/// Replaces `base` if `other` has a higher revision. Returns whether they are in conflict.
fn select_revision<T: Revisioned>(base: &mut T, other: &T) -> bool {
    if other.revision() > base.revision() {
        *base = other.clone();
        return false;
    }
    other.revision() == base.revision() && base != other
}

#[cfg(test)]
mod tests {
    use temporal_proto::temporal::api::deployment::v1::WorkerDeploymentVersion;
    use temporal_proto::temporal::api::enums::v1::{TaskQueueType, WorkerDeploymentVersionStatus};
    use temporal_proto::temporal::api::taskqueue::v1::TaskQueueConfig;
    use temporal_proto::temporal::server::api::deployment::v1::DeploymentVersionData;
    use temporal_proto::temporal::server::api::persistence::v1::{
        CompatibleVersionSet, DeploymentData, TaskQueueTypeUserData, VersioningData,
    };

    use super::*;
    use crate::hlc::Clock;

    const WORKFLOW: i32 = TaskQueueType::Workflow as i32;

    fn clock(wall_clock: i64, version: i32) -> Option<Clock> {
        Some(Clock {
            wall_clock,
            version,
            cluster_id: 0,
        })
    }

    fn routing(revision_number: i64, build_id: &str) -> RoutingConfig {
        RoutingConfig {
            revision_number,
            current_deployment_version: Some(WorkerDeploymentVersion {
                deployment_name: "deployment".into(),
                build_id: build_id.into(),
            }),
            ..Default::default()
        }
    }

    fn version(
        revision_number: i64,
        status: WorkerDeploymentVersionStatus,
    ) -> WorkerDeploymentVersionData {
        WorkerDeploymentVersionData {
            revision_number,
            status: status as i32,
            ..Default::default()
        }
    }

    fn deployment(
        routing_config: Option<RoutingConfig>,
        versions: &[(&str, WorkerDeploymentVersionData)],
    ) -> WorkerDeploymentData {
        WorkerDeploymentData {
            routing_config,
            versions: versions
                .iter()
                .map(|(id, v)| ((*id).to_owned(), v.clone()))
                .collect(),
        }
    }

    fn user_data(deployments: &[(&str, WorkerDeploymentData)]) -> TaskQueueUserData {
        let deployment_data = DeploymentData {
            deployments_data: deployments
                .iter()
                .map(|(name, d)| ((*name).to_owned(), d.clone()))
                .collect(),
            ..Default::default()
        };
        let per_type = TaskQueueTypeUserData {
            deployment_data: Some(deployment_data),
            ..Default::default()
        };
        TaskQueueUserData {
            per_type: [(WORKFLOW, per_type)].into(),
            ..Default::default()
        }
    }

    #[track_caller]
    fn check(base: &TaskQueueUserData, other: &TaskQueueUserData, expected: &TaskQueueUserData) {
        let (merged, conflicts) = merge_deployments(base, other);
        assert_eq!(&merged, expected);
        assert_eq!(conflicts, []);
    }

    #[test]
    fn selects_the_later_parent_clock() {
        use SelectionReason::*;
        for (current, incoming, expected) in [
            (clock(20, 0), clock(10, 0), CurrentParentClock),
            (clock(10, 0), clock(20, 0), IncomingParentClock),
            (clock(10, 0), None, CurrentParentClock),
            (None, clock(10, 0), IncomingParentClock),
            (None, None, IncomingFallback),
            (clock(10, 0), clock(10, 0), IncomingFallback),
            (clock(10, 1), clock(10, 0), CurrentParentClock),
            (clock(10, 0), clock(10, 1), IncomingParentClock),
        ] {
            let with = |clock| TaskQueueUserData {
                clock,
                ..Default::default()
            };
            let (current, incoming) = (with(current), with(incoming));
            let (base, other, reason) = select_base(&current, &incoming);
            assert_eq!(reason, expected);
            let is_current = expected == CurrentParentClock;
            assert_eq!(std::ptr::eq(base, &current), is_current);
            assert_eq!(std::ptr::eq(other, &incoming), is_current);
        }
    }

    #[test]
    fn the_higher_revision_wins() {
        use WorkerDeploymentVersionStatus::{Current, Ramping};
        let routed = |r| user_data(&[("d", deployment(Some(r), &[]))]);
        let versioned = |v| user_data(&[("d", deployment(None, &[("build", v)]))]);
        for (base, other) in [
            (
                routed(routing(6, "base")),
                routed(routing(5, "other")),
            ),
            (
                versioned(version(6, Current)),
                versioned(version(5, Ramping)),
            ),
        ] {
            check(&base, &other, &base);
            check(&other, &base, &base);
            check(&base, &base, &base);
        }
    }

    #[test]
    fn unions_deployments_and_versions() {
        use WorkerDeploymentVersionStatus::{Created, Current, Ramping};
        let base = deployment(Some(routing(0, "base")), &[]);
        let other = deployment(Some(routing(0, "other")), &[]);
        check(
            &user_data(&[("base", base.clone())]),
            &user_data(&[("other", other.clone())]),
            &user_data(&[("base", base), ("other", other)]),
        );

        let (x, y) = (version(0, Current), version(0, Ramping));
        check(
            &user_data(&[("d", deployment(None, &[("x", x.clone())]))]),
            &user_data(&[("d", deployment(None, &[("y", y.clone())]))]),
            &user_data(&[("d", deployment(None, &[("x", x), ("y", y)]))]),
        );

        // Also into a deployment without data.
        let full = deployment(Some(routing(0, "b")), &[("b", version(0, Created))]);
        let full = user_data(&[("d", full)]);
        check(
            &user_data(&[("d", WorkerDeploymentData::default())]),
            &full,
            &full,
        );
    }

    #[test]
    fn everything_else_comes_from_the_base() {
        let full = |name: &str, ramp_percentage: f32, wall_clock| {
            let mut data = user_data(&[(name, deployment(Some(routing(1, name)), &[]))]);
            data.clock = clock(wall_clock, 1);
            data.versioning_data = Some(VersioningData {
                version_sets: vec![CompatibleVersionSet {
                    set_ids: vec![name.into()],
                    ..Default::default()
                }],
                ..Default::default()
            });
            let per_type = data.per_type.get_mut(&WORKFLOW).unwrap();
            per_type.config = Some(TaskQueueConfig {
                fairness_weight_overrides: [(name.to_owned(), ramp_percentage)].into(),
                ..Default::default()
            });
            per_type.fairness_state = wall_clock as i32;
            let legacy = DeploymentVersionData {
                ramp_percentage,
                ..Default::default()
            };
            let deployments = per_type.deployment_data.as_mut().unwrap();
            deployments.versions = vec![legacy.clone()];
            deployments.unversioned_ramp_data = Some(legacy);
            data
        };
        let (base, other) = (full("base", 25.0, 1), full("other", 50.0, 2));
        let deployments = |data: &TaskQueueUserData| {
            let data = data.per_type[&WORKFLOW].deployment_data.as_ref();
            data.unwrap().deployments_data.clone()
        };
        let mut expected = base.clone();
        let per_type = expected.per_type.get_mut(&WORKFLOW).unwrap();
        per_type
            .deployment_data
            .as_mut()
            .unwrap()
            .deployments_data
            .extend(deployments(&other));
        check(&base, &other, &expected);

        // A type that the base doesn't have only gets the deployments.
        check(
            &TaskQueueUserData::default(),
            &other,
            &user_data(&[("other", deployments(&other)["other"].clone())]),
        );

        // Without deployments it isn't added.
        let mut other = other;
        let per_type = other.per_type.get_mut(&WORKFLOW).unwrap();
        per_type
            .deployment_data
            .as_mut()
            .unwrap()
            .deployments_data
            .clear();
        let empty = TaskQueueUserData::default();
        check(&empty, &other, &empty);
    }

    #[test]
    fn reports_conflicts() {
        use WorkerDeploymentVersionStatus::{Current, Ramping};
        let data = |name, status| {
            let versions = [("build", version(4, status))];
            user_data(&[("d", deployment(Some(routing(3, name)), &versions))])
        };
        let base = data("base", Current);
        let (merged, conflicts) = merge_deployments(&base, &data("other", Ramping));
        assert_eq!(merged, base);
        let conflict = |conflict_type, build_id: &str, revision_number| Conflict {
            conflict_type,
            task_queue_type: WORKFLOW,
            deployment_name: "d".into(),
            build_id: build_id.into(),
            revision_number,
        };
        assert_eq!(
            conflicts,
            [
                conflict(ConflictType::RoutingConfig, "", 3),
                conflict(ConflictType::VersionData, "build", 4),
            ]
        );
    }
}
