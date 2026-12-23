//! The deployment data in the user data of a task queue: which versions it belongs to, and where
//! new tasks go.
//!
//! The data has an old format (`versions`, `unversioned_ramp_data`) and a new one
//! (`deployments_data`). A task queue can have both at once.

use std::cmp::Reverse;
use std::time::Duration;

use prost_types::Timestamp;
use rand::Rng;
use temporal_common::farm::fingerprint32;
use temporal_proto::temporal::api::deployment::v1::RoutingConfig;
use temporal_proto::temporal::api::enums::v1::WorkerDeploymentVersionStatus as Status;
use temporal_proto::temporal::server::api::deployment::v1::DeploymentVersionData;
use temporal_proto::temporal::server::api::persistence::v1::{
    DeploymentData, WorkerDeploymentData,
};

use crate::{Version, version};

/// The index in the old format.
pub fn find_old_version(data: &DeploymentData, version: &Version) -> Option<usize> {
    data.versions
        .iter()
        .position(|v| v.version.as_ref() == Some(version))
}

pub fn has_version(data: &DeploymentData, version: &Version) -> bool {
    let in_new_format = || {
        data.deployments_data
            .get(&version.deployment_name)
            .and_then(|d| d.versions.get(&version.build_id))
            .is_some_and(|v| !v.deleted)
    };
    find_old_version(data, version).is_some() || in_new_format()
}

pub fn count_versions(data: &DeploymentData) -> usize {
    let deployments = data.deployments_data.values();
    let new = deployments.flat_map(|d| d.versions.values());
    data.versions.len() + new.filter(|v| !v.deleted).count()
}

/// Whether a signal to reactivate the version is useless because it is current, ramping or
/// draining, and the revision of the version. The revision is 0 if it is not known, which is
/// always so in the old format.
pub fn should_skip_reactivation(
    data: &DeploymentData,
    deployment_name: &str,
    build_id: &str,
) -> (bool, i64) {
    let skippable = |s: i32| {
        [Status::Current, Status::Ramping, Status::Draining]
            .map(i32::from)
            .contains(&s)
    };
    let version = Version {
        deployment_name: deployment_name.to_owned(),
        build_id: build_id.to_owned(),
    };
    if let Some(i) = find_old_version(data, &version) {
        return (skippable(data.versions[i].status), 0);
    }
    data.deployments_data
        .get(deployment_name)
        .and_then(|d| d.versions.get(build_id))
        .filter(|v| !v.deleted)
        .map_or((false, 0), |v| (skippable(v.status), v.revision_number))
}

/// The current and ramping versions of a task queue. A `None` version is unversioned.
#[derive(Debug, Clone, PartialEq)]
pub struct VersioningInfo {
    pub current: Option<Version>,
    /// 0 for the old format, like the ramping revision.
    pub current_revision: i64,
    pub current_update_time: Timestamp,
    pub ramping: Option<Version>,
    /// Tells a ramp to unversioned from no ramp.
    pub is_ramping: bool,
    pub ramp_percentage: f32,
    pub ramping_revision: i64,
    pub ramping_update_time: Timestamp,
}

/// Go's zero time, which can be observed in responses for task queues without any data.
const GO_ZERO_TIME: Timestamp = Timestamp {
    seconds: -62_135_596_800,
    nanos: 0,
};

/// Go reads an absent timestamp as the Unix epoch.
fn time(t: Option<Timestamp>) -> (i64, i32) {
    let t = t.unwrap_or_default();
    (t.seconds, t.nanos)
}

fn timestamp((seconds, nanos): (i64, i32)) -> Timestamp {
    Timestamp { seconds, nanos }
}

fn is_after(t: Option<Timestamp>, other: Option<Timestamp>) -> bool {
    time(t) > time(other)
}

/// Keeps the candidate with the latest time. The epoch does not count.
fn latest<'a, T>(best: &mut Option<&'a T>, candidate: &'a T, at: impl Fn(&T) -> Option<Timestamp>) {
    if is_after(at(candidate), best.and_then(&at)) {
        *best = Some(candidate);
    }
}

impl VersioningInfo {
    pub fn new(data: Option<&DeploymentData>) -> Self {
        let Some(data) = data else {
            return Self {
                current: None,
                current_revision: 0,
                current_update_time: GO_ZERO_TIME,
                ramping: None,
                is_ramping: false,
                ramp_percentage: 0.0,
                ramping_revision: 0,
                ramping_update_time: GO_ZERO_TIME,
            };
        };

        let mut current = None;
        let mut ramping = data.unversioned_ramp_data.as_ref();
        for v in &data.versions {
            if v.current_since_time.is_some() {
                latest(&mut current, v, |v| v.routing_update_time);
            }
            if v.ramping_since_time.is_some() {
                latest(&mut ramping, v, |v| v.routing_update_time);
            }
        }

        // A version only counts if the task queue belongs to it: the task queue also learns about
        // a new current version that it was not moved to. A version always wins over an
        // unversioned config of another deployment, even if that is newer.
        let mut versioned_current = None;
        let mut unversioned_current = None;
        let mut versioned_ramping = None;
        let mut unversioned_ramping = None;
        let configs = data.deployments_data.values();
        for config in configs.filter_map(|d| d.routing_config.as_ref()) {
            let best = match &config.current_deployment_version {
                None => Some(&mut unversioned_current),
                Some(v) => {
                    has_version(data, &version::from_external(v)).then_some(&mut versioned_current)
                }
            };
            if let Some(best) = best {
                latest(best, config, |c| c.current_version_changed_time);
            }
            let best = match &config.ramping_deployment_version {
                None => Some(&mut unversioned_ramping),
                Some(v) => {
                    has_version(data, &version::from_external(v)).then_some(&mut versioned_ramping)
                }
            };
            if let Some(best) = best {
                latest(best, config, |c| c.ramping_version_percentage_changed_time);
            }
        }

        // The same holds against a version in the old format.
        let has_old = |v: Option<&DeploymentVersionData>| v.is_some_and(|v| v.version.is_some());
        let new_current = versioned_current.or(unversioned_current.filter(|_| !has_old(current)));
        let new_ramping = versioned_ramping.or(unversioned_ramping.filter(|_| !has_old(ramping)));
        Self::pick(current, ramping, new_current, new_ramping)
    }

    /// Takes the newer of both formats, and the new format if they are equally old.
    pub fn pick(
        old_current: Option<&DeploymentVersionData>,
        old_ramping: Option<&DeploymentVersionData>,
        new_current: Option<&RoutingConfig>,
        new_ramping: Option<&RoutingConfig>,
    ) -> Self {
        let old_time = time(old_current.and_then(|v| v.routing_update_time));
        let new_time = time(new_current.and_then(|c| c.current_version_changed_time));
        let (current, current_revision) = if new_time >= old_time {
            let version = new_current.and_then(|c| c.current_deployment_version.as_ref());
            (
                version.map(version::from_external),
                new_current.map_or(0, |c| c.revision_number),
            )
        } else {
            (old_current.and_then(|v| v.version.clone()), 0)
        };
        let current_update_time = timestamp(new_time.max(old_time));

        let old_time = time(old_ramping.and_then(|v| v.routing_update_time));
        let new_time = time(new_ramping.and_then(|c| c.ramping_version_percentage_changed_time));
        let ramping_update_time = timestamp(new_time.max(old_time));
        if new_time >= old_time {
            let version = new_ramping.and_then(|c| c.ramping_deployment_version.as_ref());
            let ramp_percentage = new_ramping.map_or(0.0, |c| c.ramping_version_percentage);
            Self {
                current,
                current_revision,
                current_update_time,
                ramping: version.map(version::from_external),
                is_ramping: version.is_some() || ramp_percentage != 0.0,
                ramp_percentage,
                ramping_revision: new_ramping.map_or(0, |c| c.revision_number),
                ramping_update_time,
            }
        } else {
            Self {
                current,
                current_revision,
                current_update_time,
                ramping: old_ramping.and_then(|v| v.version.clone()),
                is_ramping: old_ramping.is_some_and(|v| v.ramping_since_time.is_some()),
                ramp_percentage: old_ramping.map_or(0.0, |v| v.ramp_percentage),
                ramping_revision: 0,
                ramping_update_time,
            }
        }
    }

    /// See [`target_version`].
    pub fn target_version(
        &self,
        workflow_id: &str,
        use_ramping_version: bool,
    ) -> (Option<&Version>, i64) {
        target_version(
            (self.current.as_ref(), self.current_revision),
            (self.ramping.as_ref(), self.ramping_revision),
            self.ramp_percentage,
            workflow_id,
            use_ramping_version,
        )
    }
}

/// Chooses between the current and the ramping version, each with its revision, for a workflow.
/// A given workflow ID always gets the same answer.
pub fn target_version<'a>(
    current: (Option<&'a Version>, i64),
    ramping: (Option<&'a Version>, i64),
    ramp_percentage: f32,
    workflow_id: &str,
    use_ramping_version: bool,
) -> (Option<&'a Version>, i64) {
    let ramp = if use_ramping_version && ramping.0.is_some() {
        true
    } else if ramp_percentage <= 0.0 {
        false
    } else {
        ramp_percentage == 100.0 || ramp_threshold(workflow_id) <= f64::from(ramp_percentage)
    };
    if ramp { ramping } else { current }
}

/// A number from 0 to 100 that depends only on the ID.
fn ramp_threshold(id: &str) -> f64 {
    if id.is_empty() {
        // Go picks from 0 to 1 here, so tasks without a workflow ID nearly always ramp.
        return rand::rng().random();
    }
    100.0 * (f64::from(fingerprint32(id.as_bytes())) / (f64::from(u32::MAX) + 1.0))
}

/// Removes versions that were deleted over a week ago, and further deleted versions, oldest
/// first, while there are more than `max_versions`. Returns whether it removed any.
pub fn clean_up_deleted_versions(
    data: &mut WorkerDeploymentData,
    max_versions: usize,
    now: Timestamp,
) -> bool {
    const WEEK: Duration = Duration::from_secs(7 * 24 * 3600);
    let week_ago = (now.seconds - WEEK.as_secs() as i64, now.nanos);

    let mut deleted: Vec<_> = data
        .versions
        .iter()
        .filter(|(_, v)| v.deleted)
        .map(|(build_id, v)| Reverse((time(v.update_time), build_id.clone())))
        .collect();
    deleted.sort_unstable();
    let before = data.versions.len();
    // The oldest is last.
    while let Some(Reverse((updated, build_id))) = deleted.pop() {
        if updated >= week_ago && data.versions.len() <= max_versions {
            break;
        }
        data.versions.remove(&build_id);
    }
    data.versions.len() < before
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ExternalVersion;
    use temporal_proto::temporal::server::api::deployment::v1::WorkerDeploymentVersionData;

    fn v(name: &str, build_id: &str) -> Version {
        Version {
            deployment_name: name.to_owned(),
            build_id: build_id.to_owned(),
        }
    }

    fn v1() -> Version {
        v("foo", "v1")
    }

    fn v2() -> Version {
        v("foo", "v2")
    }

    fn v3() -> Version {
        v("foo", "v3")
    }

    fn v4() -> Version {
        v("bar", "v4")
    }

    fn at(seconds: i64) -> Option<Timestamp> {
        Some(Timestamp { seconds, nanos: 0 })
    }

    #[test]
    fn reactivation() {
        let new = |status: Status, revision_number, deleted| DeploymentData {
            deployments_data: [(
                "dep".to_owned(),
                WorkerDeploymentData {
                    versions: [(
                        "build".to_owned(),
                        WorkerDeploymentVersionData {
                            status: status as i32,
                            revision_number,
                            deleted,
                            ..Default::default()
                        },
                    )]
                    .into(),
                    ..Default::default()
                },
            )]
            .into(),
            ..Default::default()
        };
        let old = |status: Status| DeploymentData {
            versions: vec![DeploymentVersionData {
                version: Some(v("dep", "build")),
                status: status as i32,
                ..Default::default()
            }],
            ..Default::default()
        };
        for (data, want) in [
            (DeploymentData::default(), (false, 0)),
            (new(Status::Drained, 42, false), (false, 42)),
            (new(Status::Inactive, 7, false), (false, 7)),
            (new(Status::Current, 3, false), (true, 3)),
            (new(Status::Ramping, 0, false), (true, 0)),
            (new(Status::Draining, 11, false), (true, 11)),
            (new(Status::Drained, 99, true), (false, 0)),
            (old(Status::Drained), (false, 0)),
            (old(Status::Current), (true, 0)),
        ] {
            let got = should_skip_reactivation(&data, "dep", "build");
            assert_eq!(got, want, "{data:?}");
        }
    }

    /// An entry of the old format.
    fn current(version: Version, t: i64) -> DeploymentVersionData {
        DeploymentVersionData {
            version: Some(version),
            current_since_time: at(t),
            routing_update_time: at(t),
            ..Default::default()
        }
    }

    fn ramping(version: Option<Version>, percentage: f32, t: i64) -> DeploymentVersionData {
        DeploymentVersionData {
            version,
            ramp_percentage: percentage,
            ramping_since_time: at(t),
            routing_update_time: at(t),
            ..Default::default()
        }
    }

    /// A deployment in the new format. Members are `(build ID, deleted)`.
    #[derive(Default)]
    struct New {
        name: &'static str,
        current: Option<(Option<Version>, i64)>,
        ramping: Option<(Option<Version>, f32, i64)>,
        members: &'static [(&'static str, bool)],
    }

    fn data(
        versions: Vec<DeploymentVersionData>,
        unversioned_ramp_data: Option<DeploymentVersionData>,
        deployments: impl IntoIterator<Item = New>,
    ) -> DeploymentData {
        let external = |v: Option<Version>| -> Option<ExternalVersion> {
            v.as_ref().map(version::to_external)
        };
        let convert = |d: New| {
            let mut config = RoutingConfig::default();
            if let Some((version, t)) = d.current {
                config.current_deployment_version = external(version);
                config.current_version_changed_time = at(t);
            }
            if let Some((version, percentage, t)) = d.ramping {
                config.ramping_deployment_version = external(version);
                config.ramping_version_percentage = percentage;
                config.ramping_version_percentage_changed_time = at(t);
            }
            let member = |&(build_id, deleted): &(&str, bool)| {
                let data = WorkerDeploymentVersionData {
                    deleted,
                    ..Default::default()
                };
                (build_id.to_owned(), data)
            };
            let data = WorkerDeploymentData {
                routing_config: Some(config),
                versions: d.members.iter().map(member).collect(),
            };
            (d.name.to_owned(), data)
        };
        DeploymentData {
            versions,
            unversioned_ramp_data,
            deployments_data: deployments.into_iter().map(convert).collect(),
        }
    }

    type Want = (Option<Version>, Option<Version>, f32);

    fn check(name: &str, data: &DeploymentData, want: Want) {
        let info = VersioningInfo::new(Some(data));
        let got = (info.current, info.ramping, info.ramp_percentage);
        assert_eq!(got, want, "{name}");
    }

    #[test]
    fn info_without_data() {
        let info = VersioningInfo::new(None);
        assert_eq!((info.current, info.ramping), (None, None));
        assert_eq!(info.current_update_time, GO_ZERO_TIME);
        let info = VersioningInfo::new(Some(&DeploymentData::default()));
        assert!(!info.is_ramping);
        assert_eq!(info.current_update_time, Timestamp::default());
    }

    #[test]
    fn info_from_the_old_format() {
        let without_current = DeploymentVersionData {
            current_since_time: None,
            ..current(v1(), 1)
        };
        for (name, versions, unversioned, want) in [
            (
                "two current and two ramping",
                vec![
                    current(v1(), 1),
                    current(v2(), 2),
                    ramping(Some(v1()), 50.0, 2),
                    ramping(Some(v3()), 20.0, 3),
                ],
                None,
                (Some(v2()), Some(v3()), 20.0),
            ),
            (
                "ramp without current",
                vec![ramping(Some(v1()), 50.0, 2), ramping(Some(v3()), 20.0, 3)],
                None,
                (None, Some(v3()), 20.0),
            ),
            (
                "ramp to unversioned",
                vec![ramping(Some(v1()), 50.0, 1)],
                Some(ramping(None, 20.0, 2)),
                (None, None, 20.0),
            ),
            (
                "full ramp",
                vec![current(v1(), 1), ramping(Some(v2()), 100.0, 2)],
                None,
                (Some(v1()), Some(v2()), 100.0),
            ),
            (
                "full ramp to unversioned",
                vec![current(v1(), 1)],
                Some(ramping(None, 100.0, 2)),
                (Some(v1()), None, 100.0),
            ),
            (
                "full ramp to unversioned without current",
                vec![without_current],
                Some(ramping(None, 100.0, 2)),
                (None, None, 100.0),
            ),
        ] {
            check(name, &data(versions, unversioned, []), want);
        }
    }

    #[test]
    fn info_from_the_new_format() {
        let foo = |current, ramping, members| New {
            name: "foo",
            current,
            ramping,
            members,
        };
        let c = |v: Version, t| Some((Some(v), t));
        let r = |v: Version, percentage, t| Some((Some(v), percentage, t));
        for (name, deployments, want) in [
            (
                "unversioned current",
                vec![foo(Some((None, 3)), None, &[])],
                (None, None, 0.0),
            ),
            (
                "unversioned ramp",
                vec![foo(None, Some((None, 25.0, 3)), &[])],
                (None, None, 25.0),
            ),
            (
                "version wins over newer unversioned current",
                vec![
                    foo(c(v1(), 2), None, &[("v1", false)]),
                    New {
                        name: "bar",
                        current: Some((None, 3)),
                        ..Default::default()
                    },
                ],
                (Some(v1()), None, 0.0),
            ),
            (
                "version wins over newer unversioned ramp",
                vec![
                    foo(None, r(v1(), 30.0, 2), &[("v1", false)]),
                    New {
                        name: "bar",
                        ramping: Some((None, 20.0, 3)),
                        ..Default::default()
                    },
                ],
                (None, Some(v1()), 30.0),
            ),
            (
                "current with ramp to unversioned",
                vec![foo(c(v1(), 2), Some((None, 20.0, 3)), &[("v1", false)])],
                (Some(v1()), None, 20.0),
            ),
            (
                "current deleted",
                vec![foo(
                    c(v1(), 1),
                    r(v2(), 30.0, 2),
                    &[("v1", true), ("v2", false)],
                )],
                (None, Some(v2()), 30.0),
            ),
            (
                "ramping deleted",
                vec![foo(
                    c(v1(), 1),
                    r(v2(), 30.0, 2),
                    &[("v1", false), ("v2", true)],
                )],
                (Some(v1()), None, 0.0),
            ),
            (
                "both deleted",
                vec![foo(
                    c(v1(), 1),
                    r(v2(), 30.0, 2),
                    &[("v1", true), ("v2", true)],
                )],
                (None, None, 0.0),
            ),
            (
                "others deleted",
                vec![foo(
                    c(v2(), 2),
                    None,
                    &[("v1", true), ("v2", false), ("v3", true)],
                )],
                (Some(v2()), None, 0.0),
            ),
        ] {
            check(name, &data(vec![], None, deployments), want);
        }
    }

    #[test]
    fn info_from_both_formats() {
        let new = |current, ramping, members| New {
            name: "foo",
            current,
            ramping,
            members,
        };
        let c = |v: Version, t| Some((Some(v), t));
        let r = |v: Version, percentage, t| Some((Some(v), percentage, t));
        for (name, old, new, want) in [
            (
                "newer current",
                current(v1(), 1),
                new(c(v2(), 2), None, &[("v2", false)]),
                (Some(v2()), None, 0.0),
            ),
            (
                "current without membership",
                current(v1(), 1),
                new(c(v2(), 2), None, &[]),
                (Some(v1()), None, 0.0),
            ),
            (
                "newer ramping",
                ramping(Some(v2()), 30.0, 1),
                new(None, r(v3(), 20.0, 2), &[("v3", false)]),
                (None, Some(v3()), 20.0),
            ),
            (
                "ramping without membership",
                ramping(Some(v2()), 30.0, 1),
                new(None, r(v3(), 20.0, 2), &[]),
                (None, Some(v2()), 30.0),
            ),
            (
                "newer unversioned current",
                current(v4(), 1),
                new(Some((None, 3)), None, &[]),
                (Some(v4()), None, 0.0),
            ),
            (
                "newer unversioned ramp",
                ramping(Some(v4()), 30.0, 1),
                new(None, Some((None, 20.0, 3)), &[]),
                (None, Some(v4()), 30.0),
            ),
            (
                "deleted current",
                current(v1(), 1),
                new(c(v2(), 2), None, &[("v2", true)]),
                (Some(v1()), None, 0.0),
            ),
            (
                "deleted ramping",
                ramping(Some(v1()), 40.0, 1),
                new(None, r(v2(), 50.0, 2), &[("v2", true)]),
                (None, Some(v1()), 40.0),
            ),
        ] {
            check(name, &data(vec![old], None, [new]), want);
        }
    }

    #[test]
    fn target_of_a_workflow() {
        let (a, b) = (v1(), v2());
        let (a, b) = (Some(&a), Some(&b));
        for (current, ramping, percentage, use_ramping, want) in [
            (None, None, 0.0, false, None),
            (a, None, 0.0, false, a),
            (a, b, 100.0, false, b),
            (a, None, 100.0, false, None),
            (None, a, 100.0, false, a),
            (a, b, 30.0, true, b),
            (a, b, 0.0, true, b),
            (a, None, 0.0, true, a),
            (None, None, 0.0, true, None),
        ] {
            let target = target_version(
                (current, 1),
                (ramping, 2),
                percentage,
                "my-wf-id",
                use_ramping,
            );
            assert_eq!(target.0, want);
        }
    }

    #[test]
    fn a_partial_ramp_splits_workflows() {
        let (a, b) = (v1(), v2());
        let runs = 200_000;
        let ramped = (0..runs)
            .filter(|i| {
                let id = format!("wf-{i}");
                target_version((Some(&a), 1), (Some(&b), 2), 30.0, &id, false).1 == 2
            })
            .count();
        let share = ramped as f64 / f64::from(runs);
        assert!((share - 0.3).abs() < 0.006, "{share}");
    }

    const DAY: i64 = 24 * 3600;
    const NOW: i64 = 1000 * DAY;

    /// Versions are `(build ID, deleted, age in hours)`.
    fn clean_up(versions: &[(&str, bool, i64)], max: usize) -> (bool, Vec<String>) {
        let mut data = WorkerDeploymentData::default();
        for &(build_id, deleted, hours) in versions {
            let version = WorkerDeploymentVersionData {
                deleted,
                update_time: at(NOW - hours * 3600),
                ..Default::default()
            };
            data.versions.insert(build_id.to_owned(), version);
        }
        let cleaned = clean_up_deleted_versions(&mut data, max, at(NOW).unwrap());
        (cleaned, data.versions.into_keys().collect())
    }

    #[test]
    fn cleans_up_deleted_versions() {
        let days = |d: i64| d * 24;
        for (name, versions, max, want) in [
            (
                "only old ones below the limit",
                vec![
                    ("v1", true, days(8)),
                    ("v2", true, days(6)),
                    ("v3", false, days(1)),
                ],
                10,
                (true, vec!["v2", "v3"]),
            ),
            (
                "recent ones above the limit",
                vec![
                    ("v1", false, days(8)),
                    ("v2", false, days(6)),
                    ("v3", false, days(5)),
                    ("v4", true, days(6)),
                    ("v5", true, days(1)),
                ],
                3,
                (true, vec!["v1", "v2", "v3"]),
            ),
            (
                "never those that are not deleted",
                vec![
                    ("v1", false, days(8)),
                    ("v2", false, days(6)),
                    ("v3", false, days(5)),
                    ("v4", false, days(1)),
                    ("v5", true, days(6)),
                ],
                3,
                (true, vec!["v1", "v2", "v3", "v4"]),
            ),
            (
                "oldest first",
                vec![
                    ("v1", false, 0),
                    ("v2", true, days(1)),
                    ("v3", true, days(5)),
                    ("v4", true, days(8)),
                ],
                2,
                (true, vec!["v1", "v2"]),
            ),
            (
                "none if recent and below the limit",
                vec![
                    ("v1", false, 0),
                    ("v2", false, days(1)),
                    ("v3", true, days(6)),
                    ("v4", true, days(1)),
                ],
                10,
                (false, vec!["v1", "v2", "v3", "v4"]),
            ),
            ("empty", vec![], 10, (false, vec![])),
            (
                "all old ones",
                vec![
                    ("d1", true, days(8)),
                    ("d2", true, days(8) + 1),
                    ("d3", true, days(8) + 2),
                    ("d4", true, days(8) + 3),
                    ("d5", true, days(6)),
                    ("v1", false, 0),
                ],
                2,
                (true, vec!["d5", "v1"]),
            ),
        ] {
            let (cleaned, left) = clean_up(&versions, max);
            assert_eq!(
                (cleaned, left.iter().map(String::as_str).collect()),
                want,
                "{name}"
            );
        }
    }
}
