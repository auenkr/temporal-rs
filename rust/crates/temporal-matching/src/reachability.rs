//! Whether tasks can still reach the workers of a build ID. Port of `reachability.go`.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use temporal_common::cache::{Lru, Options};
use temporal_common::metrics::{Handler, Tag, defs, tags};
use temporal_dynamicconfig::{Collection, keys};
use temporal_proto::temporal::api::enums::v1::BuildIdTaskReachability as Reachability;
use temporal_proto::temporal::server::api::persistence::v1::{RedirectRule, VersioningData};
use temporal_sqlparser::Literal;
use temporal_worker_versioning::search_attributes::{
    UNVERSIONED, WorkflowCounter, assigned, versioned,
};

use crate::clock::{TimeSource, duration_nanos, unix_nanos};
use crate::error::Result;
use crate::hlc;
use crate::version_rules::{
    active_assignment_rules, active_redirect_rules, is_fully_ramped, upstream_build_ids,
};
use crate::workers::task_queue_tag;

const CACHE_SIZE: i64 = 10_000;

/// The namespace ID and the query.
type Key = (String, String);

/// Remembers for which queries there are workflows.
pub(crate) struct WorkflowsExist {
    visibility: Arc<dyn WorkflowCounter>,
    open: Lru<Key, bool>,
    closed: Lru<Key, bool>,
}

impl WorkflowsExist {
    pub fn new(
        config: &Arc<Collection>,
        visibility: Arc<dyn WorkflowCounter>,
        time: &Arc<dyn TimeSource>,
    ) -> Self {
        let cache = |ttl| {
            Lru::new(
                CACHE_SIZE,
                Options {
                    ttl,
                    time_source: time.clone(),
                    ..Default::default()
                },
            )
        };
        let open = keys::REACHABILITY_CACHE_OPEN_W_FS_TTL.get(config).get();
        let closed = keys::REACHABILITY_CACHE_CLOSED_W_FS_TTL.get(config).get();
        Self {
            visibility,
            open: cache(open),
            closed: cache(closed),
        }
    }

    /// Returns whether there are workflows, and whether that was in the cache.
    async fn get(
        &self,
        namespace_id: &str,
        namespace: &str,
        query: String,
        open: bool,
    ) -> Result<(bool, bool)> {
        let cache = if open { &self.open } else { &self.closed };
        let key = (namespace_id.to_owned(), query);
        if let Some(exist) = cache.get(&key) {
            return Ok((exist, true));
        }
        let count = self
            .visibility
            .count_workflows(namespace_id, namespace, &key.1)
            .await?;
        cache.put(key, count > 0);
        Ok((count > 0, false))
    }
}

/// The versioning rules of a task queue and what is needed to evaluate them.
pub(crate) struct Calculator<'a> {
    pub workflows: &'a WorkflowsExist,
    pub time: &'a dyn TimeSource,
    pub namespace_id: &'a str,
    pub namespace: &'a str,
    pub task_queue: &'a str,
    pub rules: &'a VersioningData,
    /// For how long deleted redirect rules count, because visibility lags behind.
    pub grace_period: Duration,
}

/// Which check has decided.
type ExitPoint = &'static str;

impl Calculator<'_> {
    pub async fn reachability(
        &self,
        build_id: &str,
        metrics: &Handler,
        by_task_queue: bool,
        by_build_id: bool,
    ) -> Result<Reachability> {
        let (result, exit_point) = self.run(build_id).await;
        let name = task_queue_tag(self.task_queue, by_task_queue);
        let metrics = metrics.with_tags(&[
            tags::namespace(self.namespace),
            tags::unsafe_task_queue(name),
        ]);
        defs::REACHABILITY_EXIT_POINT_COUNTER
            .with(&metrics)
            .record_with(
                1,
                &[
                    tags::worker_version(build_id, by_build_id),
                    Tag::new("reachability_exit_point", exit_point),
                ],
            );
        tracing::info!(
            build_id,
            ?result,
            exit_point,
            namespace = self.namespace,
            task_queue = self.task_queue,
            "Calculated reachability for build id"
        );
        result
    }

    async fn run(&self, build_id: &str) -> (Result<Reachability>, ExitPoint) {
        if active_redirect_rules(&self.rules.redirect_rules).any(|r| r.source_build_id == build_id)
        {
            return (
                Ok(Reachability::Unreachable),
                "checked_rule_sources_for_input",
            );
        }
        // Go has a place for a check of the backlog after this one, but it does nothing.
        let now = self.with_upstream(build_id, Duration::ZERO);
        if now.iter().any(|id| self.gets_new_tasks(id)) {
            return (
                Ok(Reachability::Reachable),
                "checked_rule_targets_for_upstream",
            );
        }
        let recent = self.with_upstream(build_id, self.grace_period);
        match self.workflows_exist(&recent, true).await {
            Err(error) => {
                return (Err(error), "checked_open_wf_executions_for_upstream_miss");
            }
            Ok((true, true)) => {
                return (
                    Ok(Reachability::Reachable),
                    "checked_open_wf_executions_for_upstream_hit",
                );
            }
            Ok((true, false)) => {
                return (
                    Ok(Reachability::Reachable),
                    "checked_open_wf_executions_for_upstream_miss",
                );
            }
            Ok((false, _)) => {}
        }
        match self.workflows_exist(&recent, false).await {
            Err(error) => (Err(error), "checked_closed_wf_executions_for_upstream_miss"),
            Ok((exist, hit)) => (
                Ok(if exist {
                    Reachability::ClosedWorkflowsOnly
                } else {
                    Reachability::Unreachable
                }),
                if hit {
                    "checked_closed_wf_executions_for_upstream_hit"
                } else {
                    "checked_closed_wf_executions_for_upstream_miss"
                },
            ),
        }
    }

    /// The build ID and those that redirect to it, also by rules that were deleted not longer than
    /// `grace_period` ago.
    fn with_upstream<'b>(
        &'b self,
        build_id: &'b str,
        grace_period: Duration,
    ) -> BTreeSet<&'b str> {
        let now = unix_nanos(self.time);
        let counts = |rule: &&RedirectRule| {
            rule.delete_timestamp.is_none_or(|deleted| {
                now.saturating_sub(hlc::unix_nanos(Some(&deleted))) <= duration_nanos(grace_period)
            })
        };
        let rules: Vec<_> = self
            .rules
            .redirect_rules
            .iter()
            .filter(counts)
            .filter_map(|r| r.rule.as_ref())
            .collect();
        let mut build_ids = upstream_build_ids(build_id, &rules);
        build_ids.insert(build_id);
        build_ids
    }

    /// Whether the assignment rules send new workflows to the build ID.
    fn gets_new_tasks(&self, build_id: &str) -> bool {
        for rule in active_assignment_rules(&self.rules.assignment_rules) {
            if rule.target_build_id == build_id {
                return true;
            }
            if is_fully_ramped(rule) {
                // No task gets to the rules after it.
                return false;
            }
        }
        build_id.is_empty()
    }

    async fn workflows_exist(
        &self,
        build_ids: &BTreeSet<&str>,
        open: bool,
    ) -> Result<(bool, bool)> {
        let query = query(self.task_queue, build_ids, open);
        self.workflows
            .get(self.namespace_id, self.namespace, query, open)
            .await
    }
}

/// Finds open workflows that are assigned to one of the build IDs, or closed ones that finished on
/// one of them.
fn query(task_queue: &str, build_ids: &BTreeSet<&str>, open: bool) -> String {
    let quote = |s: String| Literal::Str(s).to_string();
    let values: Vec<_> = build_ids
        .iter()
        .map(|id| {
            quote(match *id {
                "" => UNVERSIONED.to_owned(),
                id if open => assigned(id),
                id => versioned(id),
            })
        })
        .collect();
    let mut filter = format!("BuildIds IN ({})", values.join(","));
    if build_ids.contains("") {
        filter = format!("(BuildIds IS NULL OR {filter})");
    }
    let operator = if open { "=" } else { "!=" };
    let task_queue = quote(task_queue.to_owned());
    format!("TaskQueue = {task_queue} AND {filter} AND ExecutionStatus {operator} \"Running\"")
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use async_trait::async_trait;
    use temporal_common::error::ServiceError;
    use temporal_dynamicconfig::MemoryClient;
    use temporal_proto::temporal::api::taskqueue::v1::{
        BuildIdAssignmentRule, CompatibleBuildIdRedirectRule, RampByPercentage,
        build_id_assignment_rule::Ramp,
    };
    use temporal_proto::temporal::server::api::persistence::v1::AssignmentRule;

    use super::*;
    use crate::clock::RealTimeSource;
    use crate::lock;

    /// Has workflows for the queries with one of the texts.
    #[derive(Default)]
    struct Workflows {
        found: Vec<&'static str>,
        queries: Mutex<Vec<String>>,
    }

    #[async_trait]
    impl WorkflowCounter for Workflows {
        async fn count_workflows(&self, _: &str, _: &str, q: &str) -> Result<i64, ServiceError> {
            lock(&self.queries).push(q.to_owned());
            Ok(self.found.iter().filter(|text| q.contains(**text)).count() as i64)
        }
    }

    fn assign(target: &str, ramp: Option<f32>) -> AssignmentRule {
        AssignmentRule {
            rule: Some(BuildIdAssignmentRule {
                target_build_id: target.into(),
                ramp: ramp
                    .map(|ramp_percentage| Ramp::PercentageRamp(RampByPercentage { ramp_percentage })),
            }),
            ..Default::default()
        }
    }

    fn redirect(source: &str, target: &str, deleted_ago: Option<Duration>) -> RedirectRule {
        let deleted = deleted_ago.map(|ago| {
            let mut clock = hlc::next(&hlc::zero(1), &RealTimeSource);
            clock.wall_clock -= ago.as_millis() as i64;
            clock
        });
        RedirectRule {
            rule: Some(CompatibleBuildIdRedirectRule {
                source_build_id: source.into(),
                target_build_id: target.into(),
            }),
            delete_timestamp: deleted,
            ..Default::default()
        }
    }

    async fn check(rules: &VersioningData, build_id: &str, cache: &WorkflowsExist) -> Reachability {
        Calculator {
            workflows: cache,
            time: &RealTimeSource,
            namespace_id: "id",
            namespace: "ns",
            task_queue: "q",
            rules,
            grace_period: Duration::from_mins(3),
        }
        .reachability(build_id, &Handler::noop(), true, true)
        .await
        .unwrap()
    }

    fn cache(visibility: Arc<Workflows>) -> WorkflowsExist {
        let time: Arc<dyn TimeSource> = Arc::new(RealTimeSource);
        WorkflowsExist::new(&Collection::new(MemoryClient::new()), visibility, &time)
    }

    #[test]
    fn queries_are_those_of_go() {
        assert_eq!(
            query("it's", &BTreeSet::from(["b", "a"]), true),
            r#"TaskQueue = 'it\'s' AND BuildIds IN ('assigned:a','assigned:b') AND ExecutionStatus = "Running""#
        );
        assert_eq!(
            query("q", &BTreeSet::from(["b", ""]), false),
            r#"TaskQueue = 'q' AND (BuildIds IS NULL OR BuildIds IN ('unversioned','versioned:b')) AND ExecutionStatus != "Running""#
        );
    }

    #[tokio::test]
    async fn rules_decide_without_visibility() {
        let visibility = Arc::new(Workflows::default());
        let cache = cache(visibility.clone());
        let rules = VersioningData {
            assignment_rules: vec![assign("ramp", Some(10.0)), assign("full", None)],
            redirect_rules: vec![redirect("old", "new", None), redirect("ramp", "next", None)],
            ..Default::default()
        };
        assert_eq!(
            check(&rules, "old", &cache).await,
            Reachability::Unreachable
        );
        assert_eq!(check(&rules, "full", &cache).await, Reachability::Reachable);
        // Through a redirect from the target of a rule.
        assert_eq!(check(&rules, "next", &cache).await, Reachability::Reachable);
        // Without rules all new workflows are unversioned.
        let none = VersioningData::default();
        assert_eq!(check(&none, "", &cache).await, Reachability::Reachable);
        assert!(lock(&visibility.queries).is_empty());
        // The fully ramped rule leaves nothing for the unversioned queue.
        assert_eq!(check(&rules, "", &cache).await, Reachability::Unreachable);
    }

    #[tokio::test]
    async fn visibility_decides_and_is_cached() {
        let visibility = Arc::new(Workflows {
            found: vec!["'assigned:open'", "'versioned:closed'", "'assigned:recent'"],
            ..Default::default()
        });
        let cache = cache(visibility.clone());
        let rules = VersioningData {
            redirect_rules: vec![
                redirect("recent", "a", Some(Duration::from_mins(1))),
                redirect("open", "b", Some(Duration::from_mins(5))),
            ],
            ..Default::default()
        };
        for _ in 0..2 {
            assert_eq!(check(&rules, "open", &cache).await, Reachability::Reachable);
            assert_eq!(
                check(&rules, "closed", &cache).await,
                Reachability::ClosedWorkflowsOnly
            );
            // The rule was deleted a moment ago, so visibility may still have the old build ID.
            assert_eq!(check(&rules, "a", &cache).await, Reachability::Reachable);
            assert_eq!(check(&rules, "b", &cache).await, Reachability::Unreachable);
            assert_eq!(lock(&visibility.queries).len(), 6);
        }
    }
}
