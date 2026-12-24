//! Assignment and redirect rules: the second generation of worker versioning. Port of
//! `version_rule_helpers.go`.
//!
//! Deleted rules stay in the lists as tombstones until [`cleanup_tombstones`], so that a merge
//! with another cluster does not bring them back.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use prost::Message;
use temporal_common::farm::fingerprint32;
use temporal_proto::temporal::api::taskqueue::v1::build_id_assignment_rule::Ramp;
use temporal_proto::temporal::api::taskqueue::v1::{
    BuildIdAssignmentRule, CompatibleBuildIdRedirectRule, RampByPercentage,
    TimestampedBuildIdAssignmentRule, TimestampedCompatibleBuildIdRedirectRule,
};
use temporal_proto::temporal::api::workflowservice::v1::GetWorkerVersioningRulesResponse as PublicResponse;
use temporal_proto::temporal::api::workflowservice::v1::update_worker_versioning_rules_request::{
    AddCompatibleBuildIdRedirectRule, CommitBuildId, DeleteBuildIdAssignmentRule,
    DeleteCompatibleBuildIdRedirectRule, InsertBuildIdAssignmentRule, ReplaceBuildIdAssignmentRule,
    ReplaceCompatibleBuildIdRedirectRule,
};
use temporal_proto::temporal::server::api::matchingservice::v1::GetWorkerVersioningRulesResponse;
use temporal_proto::temporal::server::api::persistence::v1::{
    AssignmentRule, RedirectRule, VersioningData,
};

use crate::clock::{TimeSource, duration_nanos, unix_nanos};
use crate::error::{Error, Result};
use crate::hlc::{self, Clock};
use crate::version_sets::find_build_id;

/// How recently a poller of a build ID must have been seen to commit it without `force`.
pub const VERSIONING_POLLER_SEEN_WINDOW: Duration = Duration::from_secs(70);

fn target_is_version_set_member() -> Error {
    Error::failed_precondition(
        "update breaks requirement, target build ID is already a member of a version set",
    )
}

fn source_is_version_set_member() -> Error {
    Error::failed_precondition(
        "update breaks requirement, source build ID is already a member of a version set",
    )
}

fn index_out_of_bounds(index: i32, rules: &[AssignmentRule]) -> Error {
    let active = active_assignment_rules(rules).count();
    Error::invalid_argument(format!(
        "rule index {index} is out of bounds for assignment rule list of length {active}"
    ))
}

fn source_not_found(source: &str) -> Error {
    Error::not_found(format!("no redirect rule found with source ID {source}"))
}

/// Checks a new assignment rule against the other rules and sets. A missing ramp becomes 100%.
fn new_assignment_rule(
    clock: &Clock,
    data: &VersioningData,
    rule: Option<&BuildIdAssignmentRule>,
) -> Result<AssignmentRule> {
    let mut rule = rule.cloned().unwrap_or_default();
    let ramp = rule.ramp.get_or_insert(percentage_ramp(100.0));
    let Ramp::PercentageRamp(ramp) = ramp;
    if !(0.0..=100.0).contains(&ramp.ramp_percentage) {
        return Err(Error::invalid_argument(
            "ramp percentage must be in range [0, 100]",
        ));
    }
    if find_build_id(data, &rule.target_build_id).is_some() {
        return Err(target_is_version_set_member());
    }
    let is_source = active_redirect_rules(&data.redirect_rules)
        .any(|r| r.source_build_id == rule.target_build_id);
    if !is_fully_ramped(&rule) && is_source {
        return Err(Error::failed_precondition(
            "update breaks requirement, this build ID cannot be the target of a partially-ramped assignment rule because it is the source of a redirect rule",
        ));
    }
    Ok(AssignmentRule {
        rule: Some(rule),
        create_timestamp: Some(*clock),
        delete_timestamp: None,
    })
}

/// Inserts at an index that counts active rules, or at the end if that is too large. For all
/// updates a limit of 0 is no limit.
pub fn insert_assignment_rule(
    clock: &Clock,
    data: &VersioningData,
    request: &InsertBuildIdAssignmentRule,
    max_rules: usize,
) -> Result<VersioningData> {
    if request.rule_index < 0 {
        return Err(Error::invalid_argument("rule index cannot be negative"));
    }
    let rule = new_assignment_rule(clock, data, request.rule.as_ref())?;
    let mut data = data.clone();
    let rules = &mut data.assignment_rules;
    let index = actual_index(request.rule_index, rules).unwrap_or(rules.len());
    rules.insert(index, rule);
    check_assignment_rules(&data, max_rules, false)?;
    Ok(data)
}

pub fn replace_assignment_rule(
    clock: &Clock,
    data: &VersioningData,
    request: &ReplaceBuildIdAssignmentRule,
) -> Result<VersioningData> {
    let rule = new_assignment_rule(clock, data, request.rule.as_ref())?;
    let mut data = data.clone();
    let rules = &mut data.assignment_rules;
    let had_fully_ramped = contains_fully_ramped(rules);
    let index = actual_index(request.rule_index, rules)
        .ok_or_else(|| index_out_of_bounds(request.rule_index, rules))?;
    rules[index].delete_timestamp = Some(*clock);
    rules.insert(index, rule);
    check_assignment_rules(&data, 0, had_fully_ramped && !request.force)?;
    Ok(data)
}

pub fn delete_assignment_rule(
    clock: &Clock,
    data: &VersioningData,
    request: &DeleteBuildIdAssignmentRule,
) -> Result<VersioningData> {
    let mut data = data.clone();
    let rules = &mut data.assignment_rules;
    let had_fully_ramped = contains_fully_ramped(rules);
    let index = actual_index(request.rule_index, rules)
        .ok_or_else(|| index_out_of_bounds(request.rule_index, rules))?;
    rules[index].delete_timestamp = Some(*clock);
    check_assignment_rules(&data, 0, had_fully_ramped && !request.force)?;
    Ok(data)
}

fn check_redirect_build_ids(
    data: &VersioningData,
    rule: &CompatibleBuildIdRedirectRule,
) -> Result<()> {
    if rule.target_build_id.is_empty() {
        return Err(Error::invalid_argument(
            "the unversioned build ID cannot be the target of a redirect rule",
        ));
    }
    if find_build_id(data, &rule.source_build_id).is_some() {
        return Err(source_is_version_set_member());
    }
    if find_build_id(data, &rule.target_build_id).is_some() {
        return Err(target_is_version_set_member());
    }
    Ok(())
}

pub fn add_redirect_rule(
    clock: &Clock,
    data: &VersioningData,
    request: &AddCompatibleBuildIdRedirectRule,
    max_rules: usize,
    max_upstream_build_ids: usize,
) -> Result<VersioningData> {
    let rule = request.rule.clone().unwrap_or_default();
    check_redirect_build_ids(data, &rule)?;
    let source = &rule.source_build_id;
    // Part of the tasks for the source would be redirected, and the rest would go on to the next
    // assignment rule, which makes no sense.
    let partially_ramped = active_assignment_rules(&data.assignment_rules)
        .any(|r| !is_fully_ramped(r) && &r.target_build_id == source);
    if partially_ramped {
        return Err(Error::failed_precondition(
            "redirect rule source build ID cannot be the target of any partially-ramped assignment rule",
        ));
    }
    let existing =
        active_redirect_rules(&data.redirect_rules).find(|r| &r.source_build_id == source);
    if let Some(existing) = existing {
        return Err(Error::already_exists(format!(
            "source {source} already redirects to target {}",
            existing.target_build_id
        )));
    }
    insert_redirect_rule(clock, data.clone(), rule, max_rules, max_upstream_build_ids)
}

fn insert_redirect_rule(
    clock: &Clock,
    mut data: VersioningData,
    rule: CompatibleBuildIdRedirectRule,
    max_rules: usize,
    max_upstream_build_ids: usize,
) -> Result<VersioningData> {
    data.redirect_rules.insert(
        0,
        RedirectRule {
            rule: Some(rule),
            create_timestamp: Some(*clock),
            delete_timestamp: None,
        },
    );
    check_redirect_rules(&data, max_rules, max_upstream_build_ids)?;
    Ok(data)
}

/// Marks the active rule for `source` as deleted.
fn delete_redirect(clock: &Clock, data: &mut VersioningData, source: &str) -> Result<()> {
    let rule = data
        .redirect_rules
        .iter_mut()
        .find(|r| {
            let rule = r.rule.as_ref();
            r.delete_timestamp.is_none() && rule.map_or("", |r| &r.source_build_id) == source
        })
        .ok_or_else(|| source_not_found(source))?;
    rule.delete_timestamp = Some(*clock);
    Ok(())
}

pub fn replace_redirect_rule(
    clock: &Clock,
    data: &VersioningData,
    request: &ReplaceCompatibleBuildIdRedirectRule,
    max_upstream_build_ids: usize,
) -> Result<VersioningData> {
    let rule = request.rule.clone().unwrap_or_default();
    check_redirect_build_ids(data, &rule)?;
    let mut data = data.clone();
    delete_redirect(clock, &mut data, &rule.source_build_id)?;
    insert_redirect_rule(clock, data, rule, 0, max_upstream_build_ids)
}

pub fn delete_redirect_rule(
    clock: &Clock,
    data: &VersioningData,
    request: &DeleteCompatibleBuildIdRedirectRule,
) -> Result<VersioningData> {
    let mut data = data.clone();
    delete_redirect(clock, &mut data, &request.source_build_id)?;
    Ok(data)
}

/// Removes the rules that were deleted at least `retention` ago.
pub fn cleanup_tombstones(
    data: &VersioningData,
    retention: Duration,
    time: &dyn TimeSource,
) -> VersioningData {
    let now = unix_nanos(time);
    let keep = |deleted: Option<&Clock>| {
        let age = |c| now.saturating_sub(hlc::unix_nanos(Some(c)));
        deleted.is_none_or(|c| age(c) < duration_nanos(retention))
    };
    let mut data = data.clone();
    data.assignment_rules
        .retain(|r| keep(r.delete_timestamp.as_ref()));
    data.redirect_rules
        .retain(|r| keep(r.delete_timestamp.as_ref()));
    data
}

/// Makes a build ID the default: adds a fully-ramped rule for it at the end, and deletes its other
/// rules and all fully-ramped rules.
pub fn commit_build_id(
    clock: &Clock,
    data: &VersioningData,
    request: &CommitBuildId,
    has_recent_poller: bool,
    max_rules: usize,
) -> Result<VersioningData> {
    let target = &request.target_build_id;
    if !has_recent_poller && !request.force {
        let window = VERSIONING_POLLER_SEEN_WINDOW.as_secs();
        return Err(Error::failed_precondition(format!(
            "no versioned poller with build ID '{target}' seen within the last {}m{}s, use force=true to commit anyways",
            window / 60,
            window % 60,
        )));
    }
    if find_build_id(data, target).is_some() {
        return Err(target_is_version_set_member());
    }
    let mut data = data.clone();
    for rule in &mut data.assignment_rules {
        let replaced = rule
            .rule
            .as_ref()
            .is_none_or(|r| is_fully_ramped(r) || &r.target_build_id == target);
        if rule.delete_timestamp.is_none() && replaced {
            rule.delete_timestamp = Some(*clock);
        }
    }
    data.assignment_rules.push(AssignmentRule {
        rule: Some(BuildIdAssignmentRule {
            target_build_id: target.clone(),
            ramp: Some(percentage_ramp(100.0)),
        }),
        create_timestamp: Some(*clock),
        delete_timestamp: None,
    });
    check_assignment_rules(&data, max_rules, false)?;
    Ok(data)
}

/// The active rules, with `clock` as the conflict token.
pub fn timestamped_rules(data: &VersioningData, clock: &Clock) -> GetWorkerVersioningRulesResponse {
    let create_time = |clock: Option<&Clock>| clock.map(hlc::timestamp);
    let assignment_rules = data.assignment_rules.iter();
    let redirect_rules = data.redirect_rules.iter();
    GetWorkerVersioningRulesResponse {
        response: Some(PublicResponse {
            assignment_rules: assignment_rules
                .filter(|r| r.delete_timestamp.is_none())
                .map(|r| TimestampedBuildIdAssignmentRule {
                    rule: r.rule.clone(),
                    create_time: create_time(r.create_timestamp.as_ref()),
                })
                .collect(),
            compatible_redirect_rules: redirect_rules
                .filter(|r| r.delete_timestamp.is_none())
                .map(|r| TimestampedCompatibleBuildIdRedirectRule {
                    rule: r.rule.clone(),
                    create_time: create_time(r.create_timestamp.as_ref()),
                })
                .collect(),
            conflict_token: clock.encode_to_vec().into(),
        }),
    }
}

fn check_assignment_rules(
    data: &VersioningData,
    max_rules: usize,
    require_fully_ramped: bool,
) -> Result<()> {
    let count = active_assignment_rules(&data.assignment_rules).count();
    if max_rules > 0 && count > max_rules {
        return Err(Error::failed_precondition(format!(
            "update exceeds number of assignment rules permitted in namespace ({count}/{max_rules})"
        )));
    }
    // Without a fully-ramped rule the unversioned queue becomes the default, and its workers may
    // be gone already.
    if require_fully_ramped && !active_assignment_rules(&data.assignment_rules).any(is_fully_ramped)
    {
        return Err(Error::failed_precondition(
            "at least one fully-ramped assignment rule must exist (use force=true to bypass this requirement and set the unversioned queue as the default)",
        ));
    }
    Ok(())
}

fn check_redirect_rules(
    data: &VersioningData,
    max_rules: usize,
    max_upstream_build_ids: usize,
) -> Result<()> {
    let rules: Vec<_> = active_redirect_rules(&data.redirect_rules).collect();
    let count = rules.len();
    if max_rules > 0 && count > max_rules {
        return Err(Error::failed_precondition(format!(
            "update exceeds number of redirect rules permitted in namespace ({count}/{max_rules})"
        )));
    }
    if is_cyclic(&rules) {
        return Err(Error::failed_precondition(
            "update would break acyclic requirement",
        ));
    }
    for rule in &rules {
        let upstream = upstream_build_ids(&rule.target_build_id, &rules).len();
        if upstream > max_upstream_build_ids {
            return Err(Error::failed_precondition(format!(
                "update exceeds number of upstream build ids permitted in namespace ({upstream}/{max_upstream_build_ids})"
            )));
        }
    }
    Ok(())
}

pub fn active_assignment_rules(
    rules: &[AssignmentRule],
) -> impl Iterator<Item = &BuildIdAssignmentRule> {
    rules
        .iter()
        .filter(|r| r.delete_timestamp.is_none())
        .filter_map(|r| r.rule.as_ref())
}

pub fn active_redirect_rules(
    rules: &[RedirectRule],
) -> impl Iterator<Item = &CompatibleBuildIdRedirectRule> {
    rules
        .iter()
        .filter(|r| r.delete_timestamp.is_none())
        .filter_map(|r| r.rule.as_ref())
}

/// The target of the last rule in the chain from `build_id`, or `None` if the rules have a cycle.
pub fn find_terminal_build_id<'a>(
    mut build_id: &'a str,
    active_rules: &[&'a CompatibleBuildIdRedirectRule],
) -> Option<&'a str> {
    for _ in 0..=active_rules.len() {
        match active_rules.iter().find(|r| r.source_build_id == build_id) {
            Some(rule) => build_id = &rule.target_build_id,
            None => return Some(build_id),
        }
    }
    None
}

/// Like Go this also counts deleted rules.
fn contains_fully_ramped(rules: &[AssignmentRule]) -> bool {
    rules
        .iter()
        .any(|r| r.rule.as_ref().is_none_or(is_fully_ramped))
}

/// Converts an index that counts active rules to an index into `rules`.
fn actual_index(index: i32, rules: &[AssignmentRule]) -> Option<usize> {
    let index = usize::try_from(index).ok()?;
    rules
        .iter()
        .enumerate()
        .filter(|(_, r)| r.delete_timestamp.is_none())
        .nth(index)
        .map(|(i, _)| i)
}

fn percentage_ramp(ramp_percentage: f32) -> Ramp {
    Ramp::PercentageRamp(RampByPercentage { ramp_percentage })
}

fn ramp_percentage(rule: &BuildIdAssignmentRule) -> f32 {
    match &rule.ramp {
        Some(Ramp::PercentageRamp(ramp)) => ramp.ramp_percentage,
        None => 100.0,
    }
}

pub(crate) fn is_fully_ramped(rule: &BuildIdAssignmentRule) -> bool {
    ramp_percentage(rule) == 100.0
}

/// The target of the first fully ramped rule, or the empty string for the unversioned queue.
pub(crate) fn default_build_id(rules: &[AssignmentRule]) -> &str {
    active_assignment_rules(rules)
        .find(|rule| is_fully_ramped(rule))
        .map_or("", |rule| rule.target_build_id.as_str())
}

fn is_cyclic(rules: &[&CompatibleBuildIdRedirectRule]) -> bool {
    // Remove rules whose source is not a target until only cycles are left.
    let mut outgoing = BTreeMap::<&str, Vec<&str>>::new();
    let mut incoming = BTreeMap::<&str, usize>::new();
    for rule in rules {
        let (source, target) = (&rule.source_build_id, &rule.target_build_id);
        outgoing.entry(source).or_default().push(target);
        incoming.entry(source).or_default();
        *incoming.entry(target).or_default() += 1;
    }
    let mut roots: Vec<&str> = incoming
        .iter()
        .filter(|(_, count)| **count == 0)
        .map(|(id, _)| *id)
        .collect();
    let mut removed = 0;
    while let Some(id) = roots.pop() {
        removed += 1;
        for &target in outgoing.get(id).into_iter().flatten() {
            if let Some(count) = incoming.get_mut(target) {
                *count -= 1;
                if *count == 0 {
                    roots.push(target);
                }
            }
        }
    }
    removed != incoming.len()
}

/// The build IDs that redirect to `build_id`, directly or not, without itself.
pub fn upstream_build_ids<'a>(
    build_id: &'a str,
    rules: &[&'a CompatibleBuildIdRedirectRule],
) -> BTreeSet<&'a str> {
    let mut upstream = BTreeSet::new();
    let mut pending = vec![build_id];
    while let Some(target) = pending.pop() {
        for rule in rules.iter().filter(|r| r.target_build_id == target) {
            let source = rule.source_build_id.as_str();
            if source != build_id && upstream.insert(source) {
                pending.push(source);
            }
        }
    }
    upstream
}

/// The build ID for a new run, or the empty string for the unversioned queue. A run ID always gets
/// the same ramp threshold; without a run ID it is random.
pub fn find_assignment_build_id<'a>(rules: &'a [AssignmentRule], run_id: &str) -> &'a str {
    let mut threshold = None;
    for rule in active_assignment_rules(rules) {
        let ramp = ramp_percentage(rule);
        if ramp == 100.0
            || f64::from(ramp) > *threshold.get_or_insert_with(|| ramp_threshold(run_id))
        {
            return &rule.target_build_id;
        }
    }
    ""
}

/// A number in [0, 100) that depends only on the ID. For an empty ID Go returns a random number in
/// [0, 1), so that such tasks nearly always go to the first rule with a ramp. Matching must route
/// like Go, so this does the same.
fn ramp_threshold(id: &str) -> f64 {
    if id.is_empty() {
        return rand::random::<f64>();
    }
    100.0 * (f64::from(fingerprint32(id.as_bytes())) / (f64::from(u32::MAX) + 1.0))
}

/// The end of the chain of active redirect rules from `source`, which is `source` itself if no rule
/// applies. Updates prevent cycles. If there is one nevertheless, this returns `source`, where Go
/// would loop forever.
pub fn find_redirect_build_id<'a>(source: &'a str, rules: &'a [RedirectRule]) -> &'a str {
    let rules: Vec<_> = active_redirect_rules(rules).collect();
    find_terminal_build_id(source, &rules).unwrap_or(source)
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;
    use crate::clock::EventTimeSource;
    use crate::version_sets::tests::initial_data;

    const NO_LIMIT: usize = 1000;

    fn tick(n: i64) -> Clock {
        Clock {
            wall_clock: n,
            ..hlc::zero(1)
        }
    }

    fn full(target: &str) -> BuildIdAssignmentRule {
        BuildIdAssignmentRule {
            target_build_id: target.into(),
            ramp: None,
        }
    }

    fn ramped(target: &str, percentage: f32) -> BuildIdAssignmentRule {
        BuildIdAssignmentRule {
            target_build_id: target.into(),
            ramp: Some(percentage_ramp(percentage)),
        }
    }

    fn stored(
        rule: BuildIdAssignmentRule,
        created: i64,
        deleted: impl Into<Option<i64>>,
    ) -> AssignmentRule {
        AssignmentRule {
            rule: Some(rule),
            create_timestamp: Some(tick(created)),
            delete_timestamp: deleted.into().map(tick),
        }
    }

    fn redirect(source: &str, target: &str) -> CompatibleBuildIdRedirectRule {
        CompatibleBuildIdRedirectRule {
            source_build_id: source.into(),
            target_build_id: target.into(),
        }
    }

    fn stored_redirect(
        source: &str,
        target: &str,
        created: i64,
        deleted: impl Into<Option<i64>>,
    ) -> RedirectRule {
        RedirectRule {
            rule: Some(redirect(source, target)),
            create_timestamp: Some(tick(created)),
            delete_timestamp: deleted.into().map(tick),
        }
    }

    /// Data with version sets 0 to `sets` - 1.
    fn data(
        sets: usize,
        assignment_rules: Vec<AssignmentRule>,
        redirect_rules: Vec<RedirectRule>,
    ) -> VersioningData {
        VersioningData {
            assignment_rules,
            redirect_rules,
            ..initial_data(sets, tick(0))
        }
    }

    fn insert(
        data: &VersioningData,
        clock: i64,
        rule: BuildIdAssignmentRule,
        rule_index: i32,
        max_rules: usize,
    ) -> Result<VersioningData> {
        let request = InsertBuildIdAssignmentRule {
            rule_index,
            rule: Some(rule),
        };
        insert_assignment_rule(&tick(clock), data, &request, max_rules)
    }

    fn replace(
        data: &VersioningData,
        clock: i64,
        rule: BuildIdAssignmentRule,
        rule_index: i32,
        force: bool,
    ) -> Result<VersioningData> {
        let request = ReplaceBuildIdAssignmentRule {
            rule_index,
            rule: Some(rule),
            force,
        };
        replace_assignment_rule(&tick(clock), data, &request)
    }

    fn delete(
        data: &VersioningData,
        clock: i64,
        rule_index: i32,
        force: bool,
    ) -> Result<VersioningData> {
        let request = DeleteBuildIdAssignmentRule { rule_index, force };
        delete_assignment_rule(&tick(clock), data, &request)
    }

    fn add_redirect(
        data: &VersioningData,
        source: &str,
        target: &str,
        max_rules: usize,
        max_upstream: usize,
    ) -> Result<VersioningData> {
        let request = AddCompatibleBuildIdRedirectRule {
            rule: Some(redirect(source, target)),
        };
        add_redirect_rule(&tick(0), data, &request, max_rules, max_upstream)
    }

    fn replace_redirect(
        data: &VersioningData,
        source: &str,
        target: &str,
        max_upstream: usize,
    ) -> Result<VersioningData> {
        let request = ReplaceCompatibleBuildIdRedirectRule {
            rule: Some(redirect(source, target)),
        };
        replace_redirect_rule(&tick(1), data, &request, max_upstream)
    }

    #[track_caller]
    fn check_error(result: Result<VersioningData>, message: &str) {
        let error = result.unwrap_err().to_string();
        assert!(error.contains(message), "{error}");
    }

    const TARGET_IN_SET: &str = "target build ID is already a member of a version set";
    const PARTIAL_IS_SOURCE: &str = "because it is the source of a redirect rule";
    const NEEDS_FULL: &str = "at least one fully-ramped assignment rule must exist";
    const CYCLE: &str = "update would break acyclic requirement";

    #[test]
    fn insert_assignment_rules() {
        let mut current = VersioningData::default();
        let mut expected = Vec::new();
        // The last index is too large, which appends.
        for (target, index, actual) in [
            ("1", 0, 0),
            ("2", 0, 0),
            ("3", 0, 0),
            ("4", 2, 2),
            ("5", 100, 4),
        ] {
            current = insert(&current, 0, full(target), index, 10).unwrap();
            expected.insert(actual, stored(ramped(target, 100.0), 0, None));
            assert_eq!(current.assignment_rules, expected);
        }
        assert!(insert(&current, 0, full("1"), 0, 6).is_ok());
        check_error(
            insert(&current, 0, full("1"), 0, 5),
            "update exceeds number of assignment rules permitted in namespace (6/5)",
        );
    }

    #[test]
    fn insert_checks_the_rule() {
        let empty = VersioningData::default();
        check_error(
            insert(&data(1, vec![], vec![]), 0, full("0"), 0, 9),
            TARGET_IN_SET,
        );
        let redirects = data(0, vec![], vec![stored_redirect("0", "1", 0, None)]);
        check_error(
            insert(&redirects, 0, ramped("0", 10.0), 0, 9),
            PARTIAL_IS_SOURCE,
        );
        assert!(insert(&redirects, 0, full("0"), 0, 9).is_ok());
        check_error(insert(&empty, 0, full("0"), -1, 9), "cannot be negative");
        for ramp in [-1.0, 101.0, f32::NAN] {
            check_error(insert(&empty, 0, ramped("0", ramp), 0, 9), "[0, 100]");
        }
    }

    #[test]
    fn replace_assignment_rules() {
        let one = |deleted: Option<i64>| stored(full("1"), 0, deleted);
        let new = |target, clock| stored(ramped(target, 100.0), clock, None);
        let mut current = data(0, vec![one(None), one(None), one(None)], vec![]);
        current = replace(&current, 1, full("2"), 2, false).unwrap();
        let expected = [one(None), one(None), new("2", 1), one(Some(1))];
        assert_eq!(current.assignment_rules, expected);
        current = replace(&current, 2, full("0"), 0, false).unwrap();
        let expected = [
            new("0", 2),
            one(Some(2)),
            one(None),
            new("2", 1),
            one(Some(1)),
        ];
        assert_eq!(current.assignment_rules, expected);
        current = replace(&current, 3, full("11"), 1, false).unwrap();
        let expected = [
            new("0", 2),
            one(Some(2)),
            new("11", 3),
            one(Some(3)),
            new("2", 1),
            one(Some(1)),
        ];
        assert_eq!(current.assignment_rules, expected);

        for index in [-1, 3] {
            let message =
                format!("rule index {index} is out of bounds for assignment rule list of length 3");
            check_error(replace(&current, 4, full("5"), index, false), &message);
            check_error(delete(&current, 4, index, false), &message);
        }
    }

    #[test]
    fn replace_checks_the_rule() {
        let rules = || vec![stored(full("9"), 0, None), stored(full("10"), 0, None)];
        check_error(
            replace(&data(1, rules(), vec![]), 0, full("0"), 0, false),
            TARGET_IN_SET,
        );
        let redirects = data(0, rules(), vec![stored_redirect("0", "1", 0, None)]);
        check_error(
            replace(&redirects, 0, ramped("0", 10.0), 0, false),
            PARTIAL_IS_SOURCE,
        );
        for ramp in [-1.0, 101.0] {
            check_error(
                replace(&redirects, 0, ramped("1", ramp), 0, false),
                "[0, 100]",
            );
        }
        let single = data(0, vec![stored(full("1"), 0, None)], vec![]);
        check_error(replace(&single, 0, ramped("2", 20.0), 0, false), NEEDS_FULL);
        assert!(replace(&single, 0, ramped("2", 20.0), 0, true).is_ok());
    }

    #[test]
    fn delete_assignment_rules() {
        let rule = |created, deleted: Option<i64>| stored(full("1"), created, deleted);
        let current = data(0, vec![rule(2, None), rule(1, None), rule(0, None)], vec![]);
        let current = delete(&current, 3, 2, false).unwrap();
        let expected = [rule(2, None), rule(1, None), rule(0, Some(3))];
        assert_eq!(current.assignment_rules, expected);
        let current = delete(&current, 4, 0, false).unwrap();
        let expected = [rule(2, Some(4)), rule(1, None), rule(0, Some(3))];
        assert_eq!(current.assignment_rules, expected);
        // This is the last one.
        check_error(delete(&current, 5, 0, false), NEEDS_FULL);
        assert!(delete(&current, 5, 0, true).is_ok());
    }

    #[test]
    fn add_redirect_rules() {
        let mut current = VersioningData::default();
        for source in ["1", "2", "3"] {
            current = add_redirect(&current, source, "0", 3, NO_LIMIT).unwrap();
        }
        let expected = ["3", "2", "1"].map(|source| stored_redirect(source, "0", 0, None));
        assert_eq!(current.redirect_rules, expected);
        check_error(
            add_redirect(&current, "10", "20", 3, NO_LIMIT),
            "update exceeds number of redirect rules permitted in namespace (4/3)",
        );
        check_error(
            add_redirect(&current, "1", "6", 9, NO_LIMIT),
            "source 1 already redirects to target 0",
        );
        check_error(add_redirect(&current, "0", "1", 9, NO_LIMIT), CYCLE);
        check_error(add_redirect(&current, "7", "7", 9, NO_LIMIT), CYCLE);
        check_error(
            add_redirect(&current, "7", "", 9, NO_LIMIT),
            "the unversioned build ID cannot be the target",
        );

        let sets = data(1, vec![], vec![]);
        check_error(
            add_redirect(&sets, "0", "1", 9, NO_LIMIT),
            "source build ID is already a member of a version set",
        );
        check_error(add_redirect(&sets, "1", "0", 9, NO_LIMIT), TARGET_IN_SET);

        let rules = vec![
            stored(ramped("1", 10.0), 0, None),
            stored(full("2"), 0, None),
        ];
        let assigned = data(0, rules, vec![]);
        check_error(
            add_redirect(&assigned, "1", "0", 9, NO_LIMIT),
            "cannot be the target of any partially-ramped assignment rule",
        );
        assert!(add_redirect(&assigned, "2", "0", 9, NO_LIMIT).is_ok());
    }

    #[test]
    fn limits_upstream_build_ids() {
        let mut current = VersioningData::default();
        for (source, target) in [("4", "5"), ("5", "6")] {
            current = add_redirect(&current, source, target, 9, 2).unwrap();
        }
        let message = "update exceeds number of upstream build ids permitted in namespace (3/2)";
        check_error(add_redirect(&current, "6", "7", 9, 2), message);

        let current = add_redirect(&current, "2", "3", 9, 2).unwrap();
        let current = replace_redirect(&current, "2", "1", 2).unwrap();
        check_error(replace_redirect(&current, "2", "4", 2), message);
    }

    #[test]
    fn replace_redirect_rules() {
        let sources = ["1", "2", "3"];
        let rules = sources.map(|s| stored_redirect(s, "0", 0, None)).to_vec();
        let mut current = data(0, vec![], rules);
        for source in sources {
            current = replace_redirect(&current, source, "100", NO_LIMIT).unwrap();
        }
        let new = ["3", "2", "1"].map(|s| stored_redirect(s, "100", 1, None));
        let old = sources.map(|s| stored_redirect(s, "0", 0, 1));
        assert_eq!(current.redirect_rules, [new, old].concat());

        check_error(
            replace_redirect(&current, "4", "100", NO_LIMIT),
            "no redirect rule found with source ID 4",
        );
        check_error(
            replace_redirect(&current, "1", "", NO_LIMIT),
            "the unversioned build ID cannot be the target",
        );
        let sets = data(1, vec![], vec![stored_redirect("1", "2", 0, None)]);
        check_error(replace_redirect(&sets, "1", "0", NO_LIMIT), TARGET_IN_SET);

        let chain = [("0", "1"), ("1", "2"), ("2", "3")]
            .map(|(s, t)| stored_redirect(s, t, 0, None))
            .to_vec();
        let chain = data(0, vec![], chain);
        for (source, target) in [("0", "0"), ("2", "0"), ("1", "0"), ("2", "1")] {
            check_error(replace_redirect(&chain, source, target, NO_LIMIT), CYCLE);
        }
    }

    #[test]
    fn delete_redirect_rules() {
        let rules = vec![
            stored_redirect("0", "1", 0, None),
            stored_redirect("1", "2", 0, None),
        ];
        let request = DeleteCompatibleBuildIdRedirectRule {
            source_build_id: "1".into(),
        };
        let current = delete_redirect_rule(&tick(1), &data(0, vec![], rules), &request).unwrap();
        let expected = [
            stored_redirect("0", "1", 0, None),
            stored_redirect("1", "2", 0, 1),
        ];
        assert_eq!(current.redirect_rules, expected);
        check_error(
            delete_redirect_rule(&tick(2), &current, &request),
            "no redirect rule found with source ID 1",
        );
    }

    #[test]
    fn lists_active_rules() {
        let current = data(
            0,
            vec![
                stored(full("1"), 1, None),
                stored(full("10"), 2, None),
                stored(full("10"), 1, 2),
                stored(full("100"), 1002, None),
            ],
            vec![
                stored_redirect("1", "2", 1, None),
                stored_redirect("4", "6", 1, 2),
            ],
        );
        let response = timestamped_rules(&current, &tick(99)).response.unwrap();
        let time = |seconds, nanos| Some(prost_types::Timestamp { seconds, nanos });
        let expected = [
            ("1", time(0, 1_000_000)),
            ("10", time(0, 2_000_000)),
            ("100", time(1, 2_000_000)),
        ]
        .map(|(id, create_time)| TimestampedBuildIdAssignmentRule {
            rule: Some(full(id)),
            create_time,
        });
        assert_eq!(response.assignment_rules, expected);
        let expected = [TimestampedCompatibleBuildIdRedirectRule {
            rule: Some(redirect("1", "2")),
            create_time: time(0, 1_000_000),
        }];
        assert_eq!(response.compatible_redirect_rules, expected);
        let token = Clock::decode(response.conflict_token).unwrap();
        assert_eq!(token, tick(99));
    }

    #[test]
    fn cleans_up_tombstones() {
        const MINUTE: i64 = 60_000;
        let time = EventTimeSource::new();
        time.advance(temporal_common::go::Duration::HOUR);
        let current = data(
            0,
            vec![stored(full("a"), 0, 0), stored(full("b"), 0, None)],
            vec![
                stored_redirect("1", "10", 0, 0),
                stored_redirect("2", "10", 0, 35 * MINUTE),
                stored_redirect("3", "10", 0, 60 * MINUTE),
            ],
        );
        let sources = |data: &VersioningData| -> Vec<String> {
            let rules = data.redirect_rules.iter();
            rules
                .map(|r| r.rule.clone().unwrap().source_build_id)
                .collect()
        };
        let current = cleanup_tombstones(&current, Duration::from_secs(30 * 60), &time);
        assert_eq!(sources(&current), ["2", "3"]);
        assert_eq!(current.assignment_rules, [stored(full("b"), 0, None)]);
        let current = cleanup_tombstones(&current, Duration::from_secs(5 * 60), &time);
        assert_eq!(sources(&current), ["3"]);
    }

    #[test]
    fn commit() {
        let request = |target: &str, force| CommitBuildId {
            target_build_id: target.into(),
            force,
        };
        let initial = data(
            0,
            vec![
                stored(ramped("1", 1.0), 0, None),
                stored(ramped("10", 1.0), 0, None),
                stored(ramped("100", 100.0), 0, None),
            ],
            vec![],
        );
        let ten = request("10", false);
        let current = commit_build_id(&tick(1), &initial, &ten, true, NO_LIMIT).unwrap();
        let expected = [
            stored(ramped("1", 1.0), 0, None),
            stored(ramped("10", 1.0), 0, 1),
            stored(ramped("100", 100.0), 0, 1),
            stored(ramped("10", 100.0), 1, None),
        ];
        assert_eq!(current.assignment_rules, expected);

        // Repeating it only changes timestamps.
        let current = commit_build_id(&tick(2), &current, &ten, true, NO_LIMIT).unwrap();
        assert_eq!(current.assignment_rules[..3], expected[..3]);
        let expected = [
            stored(ramped("10", 100.0), 1, 2),
            stored(ramped("10", 100.0), 2, None),
        ];
        assert_eq!(current.assignment_rules[3..], expected);

        check_error(
            commit_build_id(&tick(1), &initial, &ten, false, NO_LIMIT),
            "no versioned poller with build ID '10' seen within the last 1m10s, use force=true to commit anyways",
        );
        let forced = request("10", true);
        assert!(commit_build_id(&tick(1), &initial, &forced, false, NO_LIMIT).is_ok());
        check_error(
            commit_build_id(
                &tick(1),
                &data(1, vec![], vec![]),
                &request("0", false),
                true,
                9,
            ),
            TARGET_IN_SET,
        );
        // 100 is replaced, so there are three again.
        let new = request("1000", false);
        assert!(commit_build_id(&tick(1), &initial, &new, true, 3).is_ok());
        check_error(
            commit_build_id(&tick(1), &initial, &new, true, 2),
            "update exceeds number of assignment rules permitted in namespace (3/2)",
        );
    }

    fn graph(edges: &[(&str, &str)]) -> Vec<CompatibleBuildIdRedirectRule> {
        edges.iter().map(|(s, t)| redirect(s, t)).collect()
    }

    #[test]
    fn detects_cycles() {
        let mut edges = vec![("1", "2"), ("5", "1"), ("3", "4"), ("3", "5"), ("2", "3")];
        let check = |edges: &[(&str, &str)]| is_cyclic(&graph(edges).iter().collect::<Vec<_>>());
        assert!(check(&edges));
        edges.remove(3);
        assert!(!check(&edges));
        edges.push(("4", "2"));
        assert!(check(&edges));
        assert!(!check(&[]));
    }

    #[test]
    fn follows_redirects() {
        let edges = [("1", "10"), ("2", "1"), ("3", "5"), ("4", "3"), ("5", "1")];
        let rules = graph(&edges);
        let rules: Vec<_> = rules.iter().collect();
        for id in ["1", "2", "3", "4", "5", "10"] {
            assert_eq!(find_terminal_build_id(id, &rules), Some("10"));
        }
        assert_eq!(find_terminal_build_id("11", &rules), Some("11"));
        let upstream: Vec<_> = upstream_build_ids("1", &rules).into_iter().collect();
        assert_eq!(upstream, ["2", "3", "4", "5"]);

        let cycle = [("1", "2"), ("2", "1")];
        let rules = graph(&cycle);
        let rules: Vec<_> = rules.iter().collect();
        assert_eq!(find_terminal_build_id("1", &rules), None);

        let deleted = stored_redirect("1", "9", 0, 1);
        let active = stored_redirect("1", "2", 0, None);
        let rules = [deleted.clone(), active.clone()];
        assert_eq!(find_redirect_build_id("1", &rules), "2");
        assert_eq!(find_redirect_build_id("3", &rules), "3");
        let rules = [active, stored_redirect("2", "1", 0, None)];
        assert_eq!(find_redirect_build_id("1", &rules), "1");
    }

    #[test]
    fn finds_upstream_build_ids_in_cycles() {
        for (edges, expected) in [
            (
                [("1", "2"), ("2", "3"), ("3", "4"), ("3", "5"), ("5", "1")],
                vec!["2", "3", "5"],
            ),
            (
                [("2", "3"), ("3", "4"), ("3", "5"), ("4", "2"), ("5", "1")],
                vec!["2", "3", "4", "5"],
            ),
        ] {
            let rules = graph(&edges);
            let rules: Vec<_> = rules.iter().collect();
            let upstream: Vec<_> = upstream_build_ids("1", &rules).into_iter().collect();
            assert_eq!(upstream, expected);
        }
    }

    #[test]
    fn assigns_build_ids() {
        assert_eq!(find_assignment_build_id(&[], ""), "");
        let rules = [
            stored(full("0"), 0, 1),
            stored(full("1"), 0, None),
            stored(full("2"), 0, None),
        ];
        assert_eq!(find_assignment_build_id(&rules, ""), "1");

        let rules = [
            stored(ramped("1", 0.0), 0, None),
            stored(ramped("2", 20.0), 0, None),
            stored(ramped("3", 70.0), 0, None),
            stored(full("4"), 0, None),
            stored(ramped("5", 90.0), 0, None),
        ];
        const RUNS: i32 = 200_000;
        let mut counts = HashMap::<&str, i32>::new();
        for i in 0..RUNS {
            let id = find_assignment_build_id(&rules, &format!("run-{i}"));
            *counts.entry(id).or_default() += 1;
        }
        assert_eq!(counts.len(), 3);
        for (id, share) in [("2", 0.2), ("3", 0.5), ("4", 0.3)] {
            let actual = f64::from(counts[id]) / f64::from(RUNS);
            assert!((actual / share - 1.0).abs() < 0.03, "{id}: {actual}");
        }
    }

    #[test]
    fn ramp_thresholds() {
        assert_eq!(ramp_threshold("A"), ramp_threshold("A"));
        assert_ne!(ramp_threshold(""), ramp_threshold(""));
        let mut histogram = [0_i32; 100];
        for i in 0..200_000 {
            histogram[ramp_threshold(&format!("bldXYZ-{i}")) as usize] += 1;
        }
        assert!(histogram.iter().all(|count| (1700..2300).contains(count)));
    }
}
