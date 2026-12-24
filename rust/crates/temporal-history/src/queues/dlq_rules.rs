//! Errors that send a task to the dead letter queue at once (`dlq_error_rule_matcher.go`).

use std::sync::{Arc, PoisonError, RwLock};

use temporal_dynamicconfig::converters::{TaskDlqErrorRule, validate_task_dlq_error_rules};
use temporal_dynamicconfig::{Collection, Subscription, keys};
use temporal_namespace::{Lookup, Registry};

use super::TaskError;
use crate::tasks::Task;
use crate::time::{Duration, Time, sub};

type Rules = Arc<RwLock<Arc<[TaskDlqErrorRule]>>>;

/// The rules of `history.taskDLQErrorRules`. One invalid rule disables all of them.
#[derive(Default)]
pub struct DlqErrorRules {
    rules: Rules,
    _subscription: Subscription,
}

/// A failed attempt.
pub(super) struct Failure<'a> {
    pub error: &'a TaskError,
    pub task: &'a Task,
    pub attempt: i64,
    pub now: Time,
    pub namespaces: &'a Registry,
}

fn valid(rules: Vec<TaskDlqErrorRule>) -> Arc<[TaskDlqErrorRule]> {
    match validate_task_dlq_error_rules(&rules) {
        Ok(()) => rules.into(),
        Err(error) => {
            tracing::warn!(
                key = keys::HISTORY_TASK_DLQ_ERROR_RULES.key(),
                error,
                "Invalid DLQ error rules. All rules are disabled."
            );
            Arc::default()
        }
    }
}

impl DlqErrorRules {
    /// Follows changes of the configuration.
    pub fn new(config: &Arc<Collection>) -> Self {
        let rules = Rules::default();
        // The callback can run before the initial rules are stored, so it waits for them.
        let mut current = rules.write().unwrap_or_else(PoisonError::into_inner);
        let target = rules.clone();
        let (initial, subscription) =
            keys::HISTORY_TASK_DLQ_ERROR_RULES
                .get(config)
                .subscribe((), move |rules| {
                    let rules = valid(rules);
                    *target.write().unwrap_or_else(PoisonError::into_inner) = rules;
                });
        *current = valid(initial);
        drop(current);
        Self {
            rules,
            _subscription: subscription,
        }
    }

    #[cfg(test)]
    pub fn fixed(rules: Vec<TaskDlqErrorRule>) -> Self {
        Self {
            rules: Arc::new(RwLock::new(valid(rules))),
            _subscription: Subscription::default(),
        }
    }

    /// The name of the first rule that matches.
    pub(super) fn find(&self, failure: &Failure<'_>) -> Option<String> {
        let rules = self.rules.read();
        let rules = rules.unwrap_or_else(PoisonError::into_inner).clone();
        if rules.is_empty() {
            return None;
        }
        let message = failure.error.to_string();
        let index = rules.iter().position(|rule| {
            let matches = rule.regex.as_ref().is_ok_and(|r| r.is_match(&message));
            matches && applies(rule, failure)
        })?;
        let key = keys::HISTORY_TASK_DLQ_ERROR_RULES.key();
        Some(format!("{key}[{index}]"))
    }
}

fn applies(rule: &TaskDlqErrorRule, failure: &Failure<'_>) -> bool {
    let task = failure.task;
    let expired = rule.expiry_time.is_some_and(|end| failure.now >= end);
    let age = sub(failure.now, task.visibility_time);
    if expired
        || !(rule.task_types.is_empty() || rule.task_types.contains(&task.task_type()))
        || failure.attempt < rule.min_attempts
        || (rule.min_delay > Duration::ZERO && age < rule.min_delay)
    {
        return false;
    }
    if rule.namespaces.is_empty() {
        return true;
    }
    let namespace = failure
        .namespaces
        .cached(Lookup::Id(&task.workflow_key.namespace_id));
    namespace.is_some_and(|n| rule.namespaces.iter().any(|name| name == n.name()))
}

#[cfg(test)]
mod tests {
    use temporal_common::go::{Value, yaml};
    use temporal_dynamicconfig::MemoryClient;
    use temporal_dynamicconfig::converters::task_dlq_error_rules;

    use super::*;
    use crate::queues::testing::{namespace_task, namespaces};

    #[tokio::test]
    async fn follows_the_configuration() {
        let namespaces = namespaces().await;
        let task = namespace_task("active", 1);
        let error = TaskError::Terminal("some error".into());
        let find = |rules: &DlqErrorRules| {
            rules.find(&Failure {
                error: &error,
                task: &task,
                attempt: 1,
                now: task.visibility_time,
                namespaces: &namespaces,
            })
        };
        let client = MemoryClient::new();
        let config = Collection::new(client.clone());
        config.start();
        let rules = DlqErrorRules::new(&config);
        assert_eq!(find(&rules), None);

        let key = keys::HISTORY_TASK_DLQ_ERROR_RULES.key();
        let steps = [
            ("[{ErrorPattern: other}, {ErrorPattern: some}]", Some(1)),
            ("[{ErrorPattern: some}, {ErrorPattern: \"(\"}]", None),
            ("[{ErrorPattern: some}]", Some(0)),
            ("[]", None),
        ];
        for (value, expected) in steps {
            let value: Value = yaml::from_str(value).unwrap();
            assert!(task_dlq_error_rules(&value).is_ok());
            client.override_value(key, value).forget();
            let expected = expected.map(|i: usize| format!("{key}[{i}]"));
            let changed = async {
                while find(&rules) != expected {
                    tokio::time::sleep(std::time::Duration::from_millis(1)).await;
                }
            };
            let limit = std::time::Duration::from_secs(10);
            tokio::time::timeout(limit, changed).await.unwrap();
        }
    }
}
