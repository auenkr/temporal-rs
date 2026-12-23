//! Version sets: the first generation of worker versioning. Port of `version_sets.go` and
//! `version_sets_merge.go`.
//!
//! Sets are ordered with the queue's default last, and so are the build IDs of a set.

use std::collections::{BTreeMap, BTreeSet};

use base64::Engine;
use base64::prelude::BASE64_URL_SAFE;
use sha2::{Digest, Sha256};
use temporal_proto::temporal::api::taskqueue::v1::CompatibleVersionSet as PublicVersionSet;
use temporal_proto::temporal::api::workflowservice::v1::{
    GetWorkerBuildIdCompatibilityResponse, UpdateWorkerBuildIdCompatibilityRequest,
    update_worker_build_id_compatibility_request::Operation,
};
use temporal_proto::temporal::server::api::persistence::v1::{
    BuildId, CompatibleVersionSet, VersioningData, build_id::State,
};

use crate::error::{Error, Result};
use crate::hlc::{self, Clock};

/// Signals that a queue has no versioning data. This shouldn't escape matching.
pub fn empty_versioning_data() -> Error {
    Error::internal("versioning data is empty")
}

/// The index of the set with `build_id`, and the index of the build ID in it.
pub fn find_build_id(data: &VersioningData, build_id: &str) -> Option<(usize, usize)> {
    data.version_sets.iter().enumerate().find_map(|(i, set)| {
        let j = set.build_ids.iter().position(|b| b.id == build_id)?;
        Some((i, j))
    })
}

/// The public representation of the last `max_sets` sets, or of all sets if that is 0.
pub fn to_build_id_ordering_response(
    data: &VersioningData,
    max_sets: usize,
) -> GetWorkerBuildIdCompatibilityResponse {
    let sets = &data.version_sets;
    let skip = if max_sets > 0 {
        sets.len().saturating_sub(max_sets)
    } else {
        0
    };
    GetWorkerBuildIdCompatibilityResponse {
        major_version_sets: sets[skip..]
            .iter()
            .map(|set| PublicVersionSet {
                build_ids: active(set).map(str::to_owned).collect(),
            })
            .collect(),
    }
}

fn active(set: &CompatibleVersionSet) -> impl Iterator<Item = &str> {
    set.build_ids
        .iter()
        .filter(|b| b.state == State::Active as i32)
        .map(|b| b.id.as_str())
}

fn check_limits(data: &VersioningData, max_sets: usize, max_build_ids: usize) -> Result<()> {
    let sets = data.version_sets.len();
    if max_sets > 0 && sets > max_sets {
        return Err(Error::failed_precondition(format!(
            "update would exceed number of compatible version sets permitted in namespace dynamic config ({sets}/{max_sets})"
        )));
    }
    let build_ids: usize = data.version_sets.iter().map(|s| s.build_ids.len()).sum();
    if max_build_ids > 0 && build_ids > max_build_ids {
        return Err(Error::failed_precondition(format!(
            "update would exceed number of build IDs permitted in namespace dynamic config ({build_ids}/{max_build_ids})"
        )));
    }
    Ok(())
}

/// Turns the given build IDs into tombstones. The caller has checked that they can be removed.
pub fn remove_build_ids(
    clock: &Clock,
    data: &VersioningData,
    build_ids: &[String],
) -> VersioningData {
    let mut data = data.clone();
    for build_id in data.version_sets.iter_mut().flat_map(|s| &mut s.build_ids) {
        if build_ids.contains(&build_id.id) {
            build_id.state = State::Deleted as i32;
            build_id.state_update_timestamp = Some(*clock);
        }
    }
    data
}

/// The active build IDs that were added and removed between `prev` and `curr`, sorted.
pub fn build_id_deltas(prev: &VersioningData, curr: &VersioningData) -> (Vec<String>, Vec<String>) {
    fn gather(data: &VersioningData) -> BTreeSet<&str> {
        data.version_sets.iter().flat_map(active).collect()
    }
    let (prev, curr) = (gather(prev), gather(curr));
    let difference = |a: &BTreeSet<&str>, b: &BTreeSet<&str>| {
        a.difference(b).map(|id| (*id).to_owned()).collect()
    };
    (difference(&curr, &prev), difference(&prev, &curr))
}

/// The set ID for a set that starts with `build_id`. It is persisted, so it can never change.
pub fn hash_build_id(build_id: &str) -> String {
    let mut encoded = BASE64_URL_SAFE.encode(Sha256::digest(build_id.as_bytes()));
    // 20 base64 characters of entropy are enough here.
    encoded.truncate(20);
    encoded
}

/// Applies an already validated update request. Fails with `FailedPrecondition` if the result would
/// exceed a limit; a limit of 0 is no limit.
pub fn update_version_sets(
    clock: &Clock,
    data: &VersioningData,
    request: &UpdateWorkerBuildIdCompatibilityRequest,
    max_sets: usize,
    max_build_ids: usize,
) -> Result<VersioningData> {
    let data = apply_update(clock, data.clone(), request)?;
    check_limits(&data, max_sets, max_build_ids)?;
    Ok(data)
}

fn apply_update(
    clock: &Clock,
    mut data: VersioningData,
    request: &UpdateWorkerBuildIdCompatibilityRequest,
) -> Result<VersioningData> {
    let set_count = data.version_sets.len();
    let new_build_id = |id: &str| BuildId {
        id: id.to_owned(),
        state: State::Active as i32,
        state_update_timestamp: Some(*clock),
        became_default_timestamp: Some(*clock),
    };
    match &request.operation {
        Some(Operation::AddNewBuildIdInNewDefaultSet(id)) if !id.is_empty() => {
            if let Some((set, index)) = find_build_id(&data, id) {
                let only_one = index == 0 && data.version_sets[set].build_ids.len() == 1;
                if set + 1 == set_count && only_one {
                    return Ok(data); // idempotent
                }
                return Err(Error::invalid_argument(format!(
                    "version {id} already exists"
                )));
            }
            data.version_sets.push(CompatibleVersionSet {
                set_ids: vec![hash_build_id(id)],
                build_ids: vec![new_build_id(id)],
                became_default_timestamp: Some(*clock),
            });
        }
        Some(Operation::AddNewCompatibleBuildId(add)) => {
            let (id, compatible) = (&add.new_build_id, &add.existing_compatible_build_id);
            let Some((compatible_set, _)) = find_build_id(&data, compatible) else {
                return Err(Error::not_found(format!(
                    "targeted compatible_version {compatible} not found"
                )));
            };
            if let Some((set, index)) = find_build_id(&data, id) {
                // Nothing to do, but the request may contradict what is there.
                let problem = if set != compatible_set {
                    format!(
                        "{id} requested to be made compatible with {compatible} but both versions exist and are incompatible"
                    )
                } else if add.make_set_default && set + 1 != set_count {
                    format!("version {id} already exists and is not default for queue")
                } else if index + 1 != data.version_sets[set].build_ids.len() {
                    format!("version {id} already exists and is not default in set")
                } else {
                    return Ok(data); // idempotent
                };
                return Err(Error::invalid_argument(problem));
            }
            data.version_sets[compatible_set]
                .build_ids
                .push(new_build_id(id));
            if add.make_set_default {
                make_default_set(&mut data, compatible_set, clock);
            }
        }
        Some(Operation::PromoteSetByBuildId(id)) if !id.is_empty() => {
            let (set, _) = find_target(&data, "version", id)?;
            if set + 1 != set_count {
                make_default_set(&mut data, set, clock);
            }
        }
        Some(Operation::PromoteBuildIdWithinSet(id)) if !id.is_empty() => {
            let (set, index) = find_target(&data, "version", id)?;
            let build_ids = &mut data.version_sets[set].build_ids;
            if index + 1 != build_ids.len() {
                let mut build_id = build_ids.remove(index);
                build_id.became_default_timestamp = Some(*clock);
                build_ids.push(build_id);
            }
        }
        Some(Operation::MergeSets(merge)) => {
            let (primary, _) = find_target(&data, "primary version", &merge.primary_set_build_id)?;
            let (secondary, _) =
                find_target(&data, "secondary version", &merge.secondary_set_build_id)?;
            if primary == secondary {
                return Ok(data);
            }
            // The latest timestamp keeps the primary set's default.
            if let Some(default) = data.version_sets[primary].build_ids.last_mut() {
                default.became_default_timestamp = Some(*clock);
            }
            // Sets that share a set ID are merged.
            let set_ids = merge_set_ids(
                &data.version_sets[primary].set_ids,
                &data.version_sets[secondary].set_ids,
            );
            data.version_sets[secondary].set_ids = set_ids;
            return Ok(merge_versioning_data(&data, &VersioningData::default()));
        }
        // Like Go, ignore an empty build ID.
        _ => {}
    }
    Ok(data)
}

fn find_target(data: &VersioningData, what: &str, id: &str) -> Result<(usize, usize)> {
    find_build_id(data, id)
        .ok_or_else(|| Error::not_found(format!("targeted {what} {id} not found")))
}

fn make_default_set(data: &mut VersioningData, index: usize, clock: &Clock) {
    let mut set = data.version_sets.remove(index);
    set.became_default_timestamp = Some(*clock);
    data.version_sets.push(set);
}

/// Where a versioned poll goes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PollSet {
    pub set_id: String,
    /// The other IDs of the set.
    pub demoted_set_ids: Vec<String>,
    /// The build ID is not in the versioning data, and the set ID is a guess.
    pub unknown_build_id: bool,
}

/// The set for a poller with `build_id`. Only the latest build ID of a set gets tasks; the others
/// get `NewerBuildExists`.
///
/// Pollers of a passive cluster may use a build ID before the versioning data has been replicated.
/// The set ID is then guessed from the build ID, which is right if that is the first of its set.
/// When the data arrives, the poll is redirected to the right set.
pub fn lookup_set_for_poll(data: &VersioningData, build_id: &str) -> Result<PollSet> {
    let Some((set, index)) = find_build_id(data, build_id) else {
        return Ok(PollSet {
            set_id: hash_build_id(build_id),
            demoted_set_ids: Vec::new(),
            unknown_build_id: true,
        });
    };
    let set = &data.version_sets[set];
    check_is_latest(set, index)?;
    let (set_id, demoted) = split_set_ids(set);
    Ok(PollSet {
        set_id,
        demoted_set_ids: demoted.to_vec(),
        unknown_build_id: false,
    })
}

fn check_is_latest(set: &CompatibleVersionSet, index: usize) -> Result<()> {
    match set.build_ids.last() {
        Some(last) if index + 1 != set.build_ids.len() => Err(Error::NewerBuildExists {
            default_build_id: last.id.clone(),
        }),
        _ => Ok(()),
    }
}

/// Like [`lookup_set_for_poll`] for a sticky queue, which never redirects. Returns whether the
/// build ID is known.
pub fn check_sticky_poll(data: &VersioningData, build_id: &str) -> Result<bool> {
    let Some((set, index)) = find_build_id(data, build_id) else {
        return Ok(false);
    };
    check_is_latest(&data.version_sets[set], index)?;
    Ok(true)
}

/// The set ID for a task with `build_id`, or for the queue's default if that is empty, and whether
/// the build ID is unknown. If it is, the guessed set ID must be persisted (with
/// [`persist_unknown_build_id`]) before the task is accepted.
pub fn lookup_set_for_add(data: &VersioningData, build_id: &str) -> Result<(String, bool)> {
    let set = if build_id.is_empty() {
        data.version_sets.last().ok_or_else(empty_versioning_data)?
    } else {
        match find_build_id(data, build_id) {
            Some((set, _)) => &data.version_sets[set],
            None => return Ok((hash_build_id(build_id), true)),
        }
    };
    Ok((split_set_ids(set).0, false))
}

/// Checks a task for a sticky queue; `StickyWorkerUnavailable` sends it to the normal queue.
/// Returns whether the build ID is unknown.
pub fn check_sticky_add(data: &VersioningData, build_id: &str) -> Result<bool> {
    if build_id.is_empty() {
        return Err(Error::internal(
            "should have a build ID directive on versioned sticky queue",
        ));
    }
    let Some((set, index)) = find_build_id(data, build_id) else {
        return Ok(true);
    };
    if index + 1 != data.version_sets[set].build_ids.len() {
        return Err(Error::StickyWorkerUnavailable);
    }
    Ok(false)
}

/// A set ID that adds and polls agree on as long as the versioning data doesn't change, and the
/// other set IDs. A set has more than one ID after some failovers.
fn split_set_ids(set: &CompatibleVersionSet) -> (String, &[String]) {
    match set.set_ids.split_first() {
        Some((first, rest)) => (first.clone(), rest),
        None => Default::default(),
    }
}

/// Removes the tombstones, and the sets that only have tombstones.
pub fn clear_tombstones(data: &VersioningData) -> VersioningData {
    let mut data = data.clone();
    for set in &mut data.version_sets {
        set.build_ids.retain(|b| b.state != State::Deleted as i32);
    }
    data.version_sets.retain(|set| !set.build_ids.is_empty());
    data
}

/// Adds a build ID that was seen on a task but is not in the versioning data, with its guessed set
/// ID. `None` if everything is there already.
pub fn persist_unknown_build_id(
    clock: &Clock,
    data: &VersioningData,
    build_id: &str,
) -> Option<VersioningData> {
    let set_id = hash_build_id(build_id);
    if let Some((set, _)) = find_build_id(data, build_id) {
        if data.version_sets[set].set_ids.contains(&set_id) {
            return None;
        }
        let mut data = data.clone();
        data.version_sets[set].set_ids.push(set_id);
        return Some(data);
    }
    // With a zero time, any set this is merged with becomes the default.
    let clock = Some(hlc::zero(clock.cluster_id));
    let mut data = data.clone();
    data.version_sets.insert(
        0,
        CompatibleVersionSet {
            set_ids: vec![set_id],
            build_ids: vec![BuildId {
                id: build_id.to_owned(),
                state: State::Active as i32,
                state_update_timestamp: clock,
                became_default_timestamp: clock,
            }],
            became_default_timestamp: clock,
        },
    );
    Some(data)
}

fn merge_set_ids(a: &[String], b: &[String]) -> Vec<String> {
    a.iter()
        .chain(b)
        .collect::<BTreeSet<_>>()
        .into_iter()
        .cloned()
        .collect()
}

struct BuildIdInfo {
    build_id: BuildId,
    set_ids: Vec<String>,
    set_became_default: Option<Clock>,
}

/// Merges the version sets of two clusters. The latest state and timestamps of each build ID win,
/// sets that share a build ID or a set ID become one set, and the latest timestamps select the
/// defaults.
///
/// Like Go this drops assignment and redirect rules. Go visits build IDs in random order, and may
/// leave two sets apart that a later build ID links; this always merges them.
pub fn merge_versioning_data(a: &VersioningData, b: &VersioningData) -> VersioningData {
    let mut infos = BTreeMap::<&str, BuildIdInfo>::new();
    for set in a.version_sets.iter().chain(&b.version_sets) {
        for build_id in &set.build_ids {
            let Some(info) = infos.get_mut(build_id.id.as_str()) else {
                infos.insert(
                    &build_id.id,
                    BuildIdInfo {
                        build_id: build_id.clone(),
                        set_ids: set.set_ids.clone(),
                        set_became_default: set.became_default_timestamp,
                    },
                );
                continue;
            };
            let merged = &mut info.build_id;
            let updated = build_id.state_update_timestamp.as_ref();
            if hlc::compare_optional(updated, merged.state_update_timestamp.as_ref()).is_ge() {
                merged.state = build_id.state;
                merged.state_update_timestamp = updated.copied();
            }
            merged.became_default_timestamp = hlc::max_optional(
                build_id.became_default_timestamp.as_ref(),
                merged.became_default_timestamp.as_ref(),
            );
            info.set_ids = merge_set_ids(&info.set_ids, &set.set_ids);
            info.set_became_default = hlc::max_optional(
                set.became_default_timestamp.as_ref(),
                info.set_became_default.as_ref(),
            );
        }
    }

    let mut sets = Vec::<CompatibleVersionSet>::new();
    for info in infos.into_values() {
        let mut merged = CompatibleVersionSet {
            set_ids: info.set_ids,
            build_ids: vec![info.build_id],
            became_default_timestamp: info.set_became_default,
        };
        let (linked, others) = sets
            .into_iter()
            .partition::<Vec<_>, _>(|s| s.set_ids.iter().any(|id| merged.set_ids.contains(id)));
        sets = others;
        for set in linked {
            merged.set_ids = merge_set_ids(&merged.set_ids, &set.set_ids);
            merged.build_ids.extend(set.build_ids);
            merged.became_default_timestamp = hlc::max_optional(
                merged.became_default_timestamp.as_ref(),
                set.became_default_timestamp.as_ref(),
            );
        }
        sets.push(merged);
    }
    for set in &mut sets {
        set.build_ids.sort_by(|a, b| {
            let clocks = (&a.became_default_timestamp, &b.became_default_timestamp);
            hlc::compare_optional(clocks.0.as_ref(), clocks.1.as_ref()).then(a.id.cmp(&b.id))
        });
    }
    sets.sort_by(|a, b| {
        let clocks = (&a.became_default_timestamp, &b.became_default_timestamp);
        hlc::compare_optional(clocks.0.as_ref(), clocks.1.as_ref()).then(a.set_ids.cmp(&b.set_ids))
    });
    VersioningData {
        version_sets: sets,
        ..Default::default()
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use temporal_proto::temporal::api::workflowservice::v1::update_worker_build_id_compatibility_request::{
        AddNewCompatibleVersion, MergeSets,
    };

    use super::*;

    /// The clock `n` ticks after the zero clock of cluster 1.
    fn tick(n: i64) -> Clock {
        Clock {
            wall_clock: n,
            ..hlc::zero(1)
        }
    }

    fn build_id(id: &str, clock: Clock) -> BuildId {
        BuildId {
            id: id.to_owned(),
            state: State::Active as i32,
            state_update_timestamp: Some(clock),
            became_default_timestamp: Some(clock),
        }
    }

    fn set_of(
        set_ids: Vec<String>,
        build_ids: Vec<BuildId>,
        became_default: Clock,
    ) -> CompatibleVersionSet {
        CompatibleVersionSet {
            set_ids,
            build_ids,
            became_default_timestamp: Some(became_default),
        }
    }

    fn single(id: &str, clock: Clock) -> CompatibleVersionSet {
        set_of(vec![hash_build_id(id)], vec![build_id(id, clock)], clock)
    }

    fn data(version_sets: Vec<CompatibleVersionSet>) -> VersioningData {
        VersioningData {
            version_sets,
            ..Default::default()
        }
    }

    pub(crate) fn initial_data(sets: usize, clock: Clock) -> VersioningData {
        data((0..sets).map(|i| single(&i.to_string(), clock)).collect())
    }

    fn request(operation: Operation) -> UpdateWorkerBuildIdCompatibilityRequest {
        UpdateWorkerBuildIdCompatibilityRequest {
            operation: Some(operation),
            ..Default::default()
        }
    }

    fn new_default(id: &str) -> UpdateWorkerBuildIdCompatibilityRequest {
        request(Operation::AddNewBuildIdInNewDefaultSet(id.to_owned()))
    }

    fn new_compatible(
        id: &str,
        compatible: &str,
        make_set_default: bool,
    ) -> UpdateWorkerBuildIdCompatibilityRequest {
        request(Operation::AddNewCompatibleBuildId(
            AddNewCompatibleVersion {
                new_build_id: id.to_owned(),
                existing_compatible_build_id: compatible.to_owned(),
                make_set_default,
            },
        ))
    }

    fn promote_set(id: &str) -> UpdateWorkerBuildIdCompatibilityRequest {
        request(Operation::PromoteSetByBuildId(id.to_owned()))
    }

    fn promote_in_set(id: &str) -> UpdateWorkerBuildIdCompatibilityRequest {
        request(Operation::PromoteBuildIdWithinSet(id.to_owned()))
    }

    fn merge_sets(primary: &str, secondary: &str) -> UpdateWorkerBuildIdCompatibilityRequest {
        request(Operation::MergeSets(MergeSets {
            primary_set_build_id: primary.to_owned(),
            secondary_set_build_id: secondary.to_owned(),
        }))
    }

    fn update(
        clock: Clock,
        data: &VersioningData,
        request: &UpdateWorkerBuildIdCompatibilityRequest,
    ) -> Result<VersioningData> {
        update_version_sets(&clock, data, request, 0, 0)
    }

    #[test]
    fn new_default_set() {
        let updated = update(tick(1), &initial_data(2, tick(0)), &new_default("2")).unwrap();
        assert_eq!(
            updated,
            data(vec![
                single("0", tick(0)),
                single("1", tick(0)),
                single("2", tick(1)),
            ])
        );
        let response = to_build_id_ordering_response(&updated, 0);
        assert_eq!(response.major_version_sets[2].build_ids, ["2"]);

        assert_eq!(
            update(tick(1), &VersioningData::default(), &new_default("1")).unwrap(),
            data(vec![single("1", tick(1))])
        );
    }

    #[test]
    fn new_compatible_version_that_becomes_the_queue_default() {
        for (compatible, other) in [("1", "0"), ("0", "1")] {
            let id = format!("{compatible}.1");
            let updated = update(
                tick(1),
                &initial_data(2, tick(0)),
                &new_compatible(&id, compatible, true),
            )
            .unwrap();
            let expected = data(vec![
                single(other, tick(0)),
                set_of(
                    vec![hash_build_id(compatible)],
                    vec![build_id(compatible, tick(0)), build_id(&id, tick(1))],
                    tick(1),
                ),
            ]);
            assert_eq!(updated, expected);
        }
    }

    #[test]
    fn new_compatible_versions_in_an_older_set() {
        let mut updated = initial_data(2, tick(0));
        let mut build_ids = vec![build_id("0", tick(0))];
        // The last request targets a version that is not the default of the set.
        for (i, compatible) in [(1, "0"), (2, "0.1"), (3, "0.1")] {
            let id = format!("0.{i}");
            updated = update(tick(i), &updated, &new_compatible(&id, compatible, false)).unwrap();
            build_ids.push(build_id(&id, tick(i)));
            let expected = data(vec![
                set_of(vec![hash_build_id("0")], build_ids.clone(), tick(0)),
                single("1", tick(0)),
            ]);
            assert_eq!(updated, expected);
        }
        let response = to_build_id_ordering_response(&updated, 0);
        assert_eq!(response.major_version_sets[0].build_ids[1], "0.1");
    }

    #[test]
    fn make_existing_set_default() {
        let updated = update(tick(1), &initial_data(3, tick(0)), &promote_set("1")).unwrap();
        let promoted = set_of(
            vec![hash_build_id("1")],
            vec![build_id("1", tick(0))],
            tick(1),
        );
        assert_eq!(
            updated,
            data(vec![
                single("0", tick(0)),
                single("2", tick(0)),
                promoted.clone(),
            ])
        );
        let updated = update(tick(2), &updated, &new_compatible("0.1", "0", true)).unwrap();
        assert_eq!(
            updated,
            data(vec![
                single("2", tick(0)),
                promoted,
                set_of(
                    vec![hash_build_id("0")],
                    vec![build_id("0", tick(0)), build_id("0.1", tick(2))],
                    tick(2),
                ),
            ])
        );
    }

    #[test]
    fn limits() {
        let data = initial_data(10, tick(0));
        for (sets, build_ids) in [(10, 0), (0, 10)] {
            let result = update_version_sets(&tick(0), &data, &new_default("10"), sets, build_ids);
            assert!(matches!(result, Err(Error::FailedPrecondition(_))));
        }
        assert!(update_version_sets(&tick(0), &data, &new_default("10"), 11, 11).is_ok());
    }

    #[test]
    fn promote_within_set() {
        let mut updated = initial_data(2, tick(0));
        for (i, request) in [
            (1, new_compatible("0.1", "0", false)),
            (2, new_compatible("0.2", "0", false)),
            (3, promote_in_set("0.1")),
        ] {
            updated = update(tick(i), &updated, &request).unwrap();
        }
        let promoted = BuildId {
            became_default_timestamp: Some(tick(3)),
            ..build_id("0.1", tick(1))
        };
        let expected = data(vec![
            set_of(
                vec![hash_build_id("0")],
                vec![build_id("0", tick(0)), build_id("0.2", tick(2)), promoted],
                tick(0),
            ),
            single("1", tick(0)),
        ]);
        assert_eq!(updated, expected);
    }

    #[test]
    fn repeated_requests_change_nothing() {
        let initial = initial_data(3, tick(0));
        let compatible = new_compatible("1.1", "1", false);
        let added = update(tick(1), &initial, &compatible).unwrap();
        for (data, request) in [
            (&initial, new_default("2")),
            (&added, compatible),
            (&initial, promote_in_set("1")),
            (&initial, promote_set("2")),
        ] {
            assert_eq!(&update(tick(9), data, &request).unwrap(), data);
        }
    }

    #[test]
    fn rejects_contradictions_and_unknown_versions() {
        let initial = initial_data(3, tick(0));
        let with = |request| update(tick(1), &initial, &request).unwrap();
        let invalid = [
            // already exists, and not in the default set or in another set
            update(tick(2), &initial, &new_default("0")),
            update(tick(2), &initial, &new_compatible("0", "1", false)),
            update(
                tick(2),
                &with(new_compatible("0.1", "0", false)),
                &new_compatible("0.1", "1", false),
            ),
            // not the default of its set
            update(
                tick(2),
                &with(new_compatible("1.1", "1", true)),
                &new_compatible("1", "1.1", true),
            ),
            // not in the default set
            update(
                tick(2),
                &with(new_compatible("1.1", "1", false)),
                &new_compatible("1.1", "1", true),
            ),
        ];
        for result in invalid {
            assert!(
                matches!(result, Err(Error::InvalidArgument(_))),
                "{result:?}"
            );
        }
        for request in [
            new_compatible("9.1", "9", false),
            promote_set("crab boi"),
            promote_in_set("i'd rather be writing rust ;)"),
            merge_sets("lol", "2"),
            merge_sets("2", "nope"),
        ] {
            let result = update(tick(1), &initial, &request);
            assert!(matches!(result, Err(Error::NotFound(_))), "{result:?}");
        }
    }

    #[test]
    fn ordering_response_trims_sets_and_omits_deleted() {
        let response = to_build_id_ordering_response(&initial_data(3, tick(0)), 2);
        let ids: Vec<_> = response
            .major_version_sets
            .into_iter()
            .map(|s| s.build_ids)
            .collect();
        assert_eq!(ids, [["1"], ["2"]]);

        let set = set_of(
            vec![hash_build_id("0")],
            vec![deleted("0", tick(0)), build_id("0.1", tick(0))],
            tick(0),
        );
        let response = to_build_id_ordering_response(&data(vec![set]), 0);
        assert_eq!(response.major_version_sets[0].build_ids, ["0.1"]);
    }

    fn deleted(id: &str, clock: Clock) -> BuildId {
        BuildId {
            state: State::Deleted as i32,
            ..build_id(id, clock)
        }
    }

    #[test]
    fn hash_never_changes() {
        assert_eq!(hash_build_id("my-build-id"), "ftrPuUeORv2JD4Wp2wTU");
    }

    #[test]
    fn deltas() {
        let c = tick(0);
        let sets = |a: Vec<BuildId>, b: Vec<BuildId>| {
            data(vec![
                set_of(vec![hash_build_id("0")], a, c),
                set_of(vec![hash_build_id("1")], b, c),
            ])
        };
        let prev = sets(
            vec![deleted("0", c), build_id("0.1", c)],
            vec![build_id("1", c)],
        );
        let curr = sets(
            vec![build_id("0.1", c)],
            vec![deleted("1", c), build_id("1.1", c)],
        );
        let (added, removed) = build_id_deltas(&prev, &curr);
        assert_eq!((added, removed), (vec!["1.1".into()], vec!["1".into()]));
        let empty = VersioningData::default();
        assert_eq!(build_id_deltas(&empty, &empty), (vec![], vec![]));
    }

    #[test]
    fn remove_and_clear_tombstones() {
        let (c0, c1) = (tick(0), tick(1));
        let tombstone = |id| BuildId {
            became_default_timestamp: Some(c0),
            ..deleted(id, c1)
        };
        let removed = remove_build_ids(&c1, &initial_data(3, c0), &["0".into(), "1".into()]);
        let expected = data(vec![
            set_of(vec![hash_build_id("0")], vec![tombstone("0")], c0),
            set_of(vec![hash_build_id("1")], vec![tombstone("1")], c0),
            single("2", c0),
        ]);
        assert_eq!(removed, expected);

        let set1 = |build_ids| set_of(vec![hash_build_id("1")], build_ids, c0);
        let cleared = clear_tombstones(&data(vec![
            set_of(vec![hash_build_id("0")], vec![deleted("0", c0)], c0),
            set1(vec![deleted("1", c0), build_id("1.1", c0)]),
            single("2", c0),
        ]));
        let expected = data(vec![set1(vec![build_id("1.1", c0)]), single("2", c0)]);
        assert_eq!(cleared, expected);
    }

    #[test]
    fn merge_request() {
        let mut initial = initial_data(4, tick(0));
        for (i, set) in initial.version_sets.iter_mut().enumerate().skip(1) {
            set.became_default_timestamp = Some(tick(i as i64));
        }
        let ids = |data: &VersioningData| -> Vec<Vec<String>> {
            data.version_sets
                .iter()
                .map(|s| s.build_ids.iter().map(|b| b.id.clone()).collect())
                .collect()
        };
        let default_clock =
            |set: &CompatibleVersionSet| set.build_ids.last().unwrap().became_default_timestamp;

        let merged = update(tick(10), &initial, &merge_sets("1", "2")).unwrap();
        // The queue default is unchanged, and 1 is the default of the merged set.
        assert_eq!(ids(&merged), [vec!["0"], vec!["2", "1"], vec!["3"]]);
        let set = &merged.version_sets[1];
        assert_eq!(
            set.set_ids,
            merge_set_ids(&[hash_build_id("1")], &[hash_build_id("2")])
        );
        assert_eq!(set.became_default_timestamp, Some(tick(2)));
        assert_eq!(default_clock(set), Some(tick(10)));

        let again = update(tick(11), &merged, &merge_sets("1", "2")).unwrap();
        assert_eq!(again, merged);

        // Merging into the queue's default keeps it the default.
        let merged = update(tick(12), &merged, &merge_sets("3", "0")).unwrap();
        assert_eq!(ids(&merged), [["2", "1"], ["0", "3"]]);
        let set = &merged.version_sets[1];
        assert_eq!(set.became_default_timestamp, Some(tick(3)));
        assert_eq!(default_clock(set), Some(tick(12)));
    }

    #[test]
    fn unknown_build_id() {
        let clock = tick(5);
        let actual = persist_unknown_build_id(&clock, &initial_data(2, clock), "new").unwrap();
        assert_eq!(actual.version_sets.len(), 3);
        assert_eq!(actual.version_sets[0], single("new", tick(0)));

        let set_with = |set_ids| {
            let build_ids = vec![build_id("1", clock), build_id("2", clock)];
            data(vec![set_of(set_ids, build_ids, clock)])
        };
        let initial = set_with(vec![hash_build_id("1")]);
        assert_eq!(persist_unknown_build_id(&clock, &initial, "1"), None);
        assert_eq!(
            persist_unknown_build_id(&clock, &initial, "2"),
            Some(set_with(vec![hash_build_id("1"), hash_build_id("2")]))
        );
    }

    #[test]
    fn lookups() {
        let data = update(
            tick(1),
            &initial_data(2, tick(0)),
            &new_compatible("0.1", "0", false),
        )
        .unwrap();
        let newer = Error::NewerBuildExists {
            default_build_id: "0.1".into(),
        };

        let poll = lookup_set_for_poll(&data, "0.1").unwrap();
        assert_eq!(poll.set_id, hash_build_id("0"));
        assert!(!poll.unknown_build_id);
        assert_eq!(lookup_set_for_poll(&data, "0"), Err(newer.clone()));
        let poll = lookup_set_for_poll(&data, "x").unwrap();
        assert_eq!(poll.set_id, hash_build_id("x"));
        assert!(poll.unknown_build_id);

        assert_eq!(check_sticky_poll(&data, "0.1"), Ok(true));
        assert_eq!(check_sticky_poll(&data, "0"), Err(newer));
        assert_eq!(check_sticky_poll(&data, "x"), Ok(false));

        let add = |id| lookup_set_for_add(&data, id);
        assert_eq!(add(""), Ok((hash_build_id("1"), false)));
        assert_eq!(add("0"), Ok((hash_build_id("0"), false)));
        assert_eq!(add("0.1"), Ok((hash_build_id("0"), false)));
        assert_eq!(add("x"), Ok((hash_build_id("x"), true)));
        assert_eq!(
            lookup_set_for_add(&VersioningData::default(), ""),
            Err(empty_versioning_data())
        );

        assert_eq!(check_sticky_add(&data, "0.1"), Ok(false));
        assert_eq!(check_sticky_add(&data, "x"), Ok(true));
        assert_eq!(
            check_sticky_add(&data, "0"),
            Err(Error::StickyWorkerUnavailable)
        );
        assert!(matches!(
            check_sticky_add(&data, ""),
            Err(Error::Internal(_))
        ));
    }

    /// A set whose ID is `set_id` and whose default time is that of its last build ID.
    fn set(set_id: &str, build_ids: Vec<BuildId>) -> CompatibleVersionSet {
        let clock = build_ids.last().unwrap().became_default_timestamp.unwrap();
        set_of(vec![set_id.to_owned()], build_ids, clock)
    }

    fn b(clock: i64, id: &str) -> BuildId {
        build_id(id, tick(clock))
    }

    #[track_caller]
    fn check_merge(x: &VersioningData, y: &VersioningData, expected: &VersioningData) {
        assert_eq!(&merge_versioning_data(x, y), expected);
        assert_eq!(&merge_versioning_data(y, x), expected);
    }

    #[test]
    fn merge_takes_the_latest_timestamps_and_all_build_ids() {
        let one = |build_ids| data(vec![set("0.1", build_ids)]);
        let x = one(vec![b(1, "0.1"), b(6, "0.2")]);
        check_merge(&x, &one(vec![b(1, "0.1"), b(3, "0.2")]), &x);
        check_merge(
            &one(vec![b(6, "0.1")]),
            &one(vec![b(1, "0.1"), b(3, "0.2")]),
            &one(vec![b(3, "0.2"), b(6, "0.1")]),
        );
        check_merge(
            &one(vec![b(1, "0.1"), b(6, "0.3")]),
            &one(vec![b(1, "0.1"), b(3, "0.2")]),
            &one(vec![b(1, "0.1"), b(3, "0.2"), b(6, "0.3")]),
        );
        let y = one(vec![deleted("0.1", tick(3)), b(7, "0.2"), b(8, "0.3")]);
        check_merge(
            &one(vec![
                b(1, "0.1"),
                deleted("0.2", tick(6)),
                deleted("0.3", tick(7)),
            ]),
            &y,
            &y,
        );
    }

    #[test]
    fn merge_selects_the_latest_queue_default() {
        let x = data(vec![
            set("0.1", vec![b(2, "0.1")]),
            set("1.0", vec![b(3, "1.0")]),
        ]);
        let y = data(vec![
            set("1.0", vec![b(3, "1.0")]),
            set("0.1", vec![b(2, "0.1"), b(4, "0.2")]),
        ]);
        check_merge(&x, &y, &y);

        // A set that was promoted after its build ID was added.
        let mut promoted = set("0.1", vec![b(1, "0.1")]);
        promoted.became_default_timestamp = Some(tick(3));
        let x = data(vec![set("0.2", vec![b(2, "0.2")]), promoted]);
        check_merge(&x, &x, &x);
        // The same within a set.
        let mut last = b(1, "0.2");
        last.became_default_timestamp = Some(tick(3));
        let x = data(vec![set_of(
            vec!["0.1".into()],
            vec![b(2, "0.1"), last],
            tick(1),
        )]);
        check_merge(&x, &x, &x);
    }

    #[test]
    fn merge_joins_sets() {
        let both = |clock| {
            data(vec![set_of(
                vec!["0.1".into(), "0.2".into()],
                vec![b(1, "0.1"), b(clock, "0.2")],
                tick(clock),
            )])
        };
        check_merge(
            &data(vec![set("0.1", vec![b(1, "0.1"), b(6, "0.2")])]),
            &data(vec![set("0.2", vec![b(3, "0.2")])]),
            &both(6),
        );
        check_merge(
            &data(vec![set("0.1", vec![b(1, "0.1"), b(3, "0.2")])]),
            &data(vec![
                set("0.1", vec![b(1, "0.1")]),
                set("0.2", vec![b(2, "0.2")]),
            ]),
            &both(3),
        );
        // "c" links the sets of "a" and "b", which are visited first.
        check_merge(
            &data(vec![
                set("A", vec![b(1, "a"), b(3, "c")]),
                set("B", vec![b(2, "b")]),
            ]),
            &data(vec![set("B", vec![b(3, "c")])]),
            &data(vec![set_of(
                vec!["A".into(), "B".into()],
                vec![b(1, "a"), b(2, "b"), b(3, "c")],
                tick(3),
            )]),
        );
    }

    #[test]
    fn merge_with_unknown_build_id() {
        let clock = tick(1);
        let initial = initial_data(2, clock);
        // One side saw 1.1 on a task, the other side added it to the set of 1.
        let x = persist_unknown_build_id(&clock, &initial, "1.1").unwrap();
        let y = update(tick(2), &initial, &new_compatible("1.1", "1", true)).unwrap();
        let expected = data(vec![
            single("0", clock),
            set_of(
                vec![hash_build_id("1"), hash_build_id("1.1")],
                vec![build_id("1", clock), build_id("1.1", tick(2))],
                tick(2),
            ),
        ]);
        check_merge(&x, &y, &expected);
    }
}
