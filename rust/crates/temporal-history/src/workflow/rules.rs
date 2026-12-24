//! Which runs and activities a workflow rule of the namespace selects (`workflow/matcher`).

use std::cmp::Ordering;

use temporal_common::enums::GoEnum;
use temporal_proto::temporal::api::enums::v1::WorkflowExecutionStatus;
use temporal_proto::temporal::api::rules::v1::WorkflowRuleSpec;
use temporal_proto::temporal::api::rules::v1::workflow_rule_spec::Trigger;
use temporal_proto::temporal::server::api::persistence::v1::{
    ActivityInfo, WorkflowExecutionInfo, WorkflowExecutionState,
};
use temporal_sqlparser::{Expr, parse};

use super::activity;
use crate::error::{Error, Result};
use crate::time::{Time, from_proto_timestamp};

/// Whether the rule selects this activity of this run.
pub fn matches(
    info: &WorkflowExecutionInfo,
    execution: &WorkflowExecutionState,
    ai: &ActivityInfo,
    rule: &WorkflowRuleSpec,
) -> Result<bool> {
    if !rule.visibility_query.is_empty()
        && !evaluate(&Run { info, execution }, &rule.visibility_query)?
    {
        return Ok(false);
    }
    match &rule.trigger {
        Some(Trigger::ActivityStart(trigger)) => evaluate(ai, &trigger.predicate),
        None => Ok(false),
    }
}

struct Run<'a> {
    info: &'a WorkflowExecutionInfo,
    execution: &'a WorkflowExecutionState,
}

/// The fields that a query can name.
trait Fields {
    /// `value` is the literal as in the query, with quotes.
    fn compare(&self, field: &str, operator: &str, value: &str) -> Result<bool>;
    fn between(&self, field: &str, from: &str, to: &str) -> Result<bool>;
}

fn evaluate(fields: &impl Fields, query: &str) -> Result<bool> {
    let query = query.trim();
    let lower = query.to_lowercase();
    if lower.starts_with("where ") || lower.starts_with("select ") {
        return Err(invalid(format!("invalid filter: {query}")));
    }
    let sql = if query.is_empty() {
        String::new()
    } else {
        format!("select * from table1 where {query}")
    };
    let select = parse(&sql).map_err(|e| invalid(format!("malformed SQL query: {e}")))?;
    if select.limit.is_some() {
        return Err(unsupported("'limit' clause"));
    }
    let filter = select.filter;
    expression(
        fields,
        &filter.ok_or_else(|| unsupported("'where' clause is missing"))?,
    )
}

fn expression(fields: &impl Fields, expr: &Expr) -> Result<bool> {
    match expr {
        Expr::And(left, right) => Ok(expression(fields, left)? && expression(fields, right)?),
        Expr::Or(left, right) => Ok(expression(fields, left)? || expression(fields, right)?),
        Expr::Paren(inner) => expression(fields, inner),
        Expr::Comparison {
            left,
            operator,
            right,
            ..
        } => {
            let Expr::Column(_) = **left else {
                return Err(invalid(format!("invalid filter name: {left}")));
            };
            let Expr::Literal(value) = &**right else {
                return Err(invalid(format!("invalid value: {right}")));
            };
            fields.compare(&left.to_string(), operator, &value.to_string())
        }
        Expr::Range {
            left,
            operator,
            from,
            to,
        } => {
            let Expr::Column(_) = **left else {
                return Err(unknown_field(&left.to_string()));
            };
            let is_between =
                fields.between(&left.to_string(), &from.to_string(), &to.to_string())?;
            Ok(is_between == (*operator == "between"))
        }
        Expr::Is { .. } => Err(unsupported("'is' expression")),
        Expr::Not(_) => Err(unsupported("'not' expression")),
        Expr::Func(_) => Err(unsupported("function expression")),
        Expr::Column(_) => Err(invalid("incomplete expression".to_owned())),
        other => Err(unsupported(&format!("expression {other}"))),
    }
}

impl Fields for Run<'_> {
    fn compare(&self, field: &str, operator: &str, value: &str) -> Result<bool> {
        match field {
            // As in Go, `starts_with` asks here whether the value of the query starts with the
            // type of the run.
            "WorkflowType" => {
                compare_text(&self.info.workflow_type_name, text(value)?, operator, field)
            }
            "WorkflowId" => compare_text(text(value)?, &self.info.workflow_id, operator, field),
            "ExecutionStatus" => {
                let value = text(value)?;
                if value.is_empty() {
                    return Err(invalid("workflow status cannot be empty".to_owned()));
                }
                let status = WorkflowExecutionStatus::go_name_of(self.execution.status);
                match operator {
                    "=" => Ok(status == value),
                    "!=" => Ok(status != value),
                    _ => Err(wrong_operator(operator, field)),
                }
            }
            "StartTime" => {
                let start = from_proto_timestamp(self.execution.start_time.as_ref());
                // Go compares the locations here too, and only `Z` is parsed as UTC.
                let other_location = value.starts_with('\'') && !value.ends_with("Z'");
                Ok(compare_time(start, value, operator, field)?
                    || (operator == "!=" && other_location))
            }
            _ => Err(unknown_field(field)),
        }
    }

    fn between(&self, field: &str, from: &str, to: &str) -> Result<bool> {
        if field != "StartTime" {
            return Err(unknown_field(field));
        }
        let start = from_proto_timestamp(self.execution.start_time.as_ref());
        Ok((time(from)?..=time(to)?).contains(&start))
    }
}

impl Fields for ActivityInfo {
    fn compare(&self, field: &str, operator: &str, value: &str) -> Result<bool> {
        match field {
            "ActivityType" => {
                let name = self.activity_type.as_ref().map_or("", |t| &t.name);
                compare_text(text(value)?, name, operator, field)
            }
            "ActivityId" => compare_text(text(value)?, &self.activity_id, operator, field),
            "TaskQueue" => compare_text(text(value)?, &self.task_queue, operator, field),
            "ActivityState" => {
                let state = if self.paused {
                    "Paused".to_owned()
                } else if self.started_event_id != crate::constants::EMPTY_EVENT_ID {
                    // Unlike elsewhere, also if a cancellation is requested.
                    "Started".to_owned()
                } else {
                    activity::state(self).go_name()
                };
                compare_text(text(value)?, &state, operator, field)
            }
            "Attempts" => compare_order(i64::from(self.attempt).cmp(&int(value)?), operator, field),
            "BackoffInterval" => {
                let value = int(value)?;
                if self.attempt < 2 {
                    return Ok(false);
                }
                let next = from_proto_timestamp(self.scheduled_time.as_ref());
                let last = from_proto_timestamp(self.last_attempt_complete_time.as_ref());
                compare_order((next - last).num_seconds().cmp(&value), operator, field)
            }
            "LastFailure" => {
                let value = text(value)?;
                let failure = self.retry_last_failure.as_ref();
                match failure.map_or("", |failure| &failure.message) {
                    "" => Ok(false),
                    message if operator == "contains" => Ok(message.contains(value)),
                    _ => Err(wrong_operator(operator, field)),
                }
            }
            "StartedTime" => {
                let started = from_proto_timestamp(self.started_time.as_ref());
                compare_time(started, value, operator, field)
            }
            _ => Err(unknown_field(field)),
        }
    }

    fn between(&self, field: &str, from: &str, to: &str) -> Result<bool> {
        if field != "StartedTime" {
            return Err(unknown_field(field));
        }
        let range = time(from)?..=time(to)?;
        let started = self.started_time.as_ref();
        Ok(started.is_some_and(|started| range.contains(&from_proto_timestamp(Some(started)))))
    }
}

fn invalid(message: String) -> Error {
    Error::invalid_argument(message)
}

fn unsupported(what: &str) -> Error {
    invalid(format!("operation is not supported: {what}"))
}

fn unknown_field(field: &str) -> Error {
    invalid(format!("unknown or unsupported search field: {field}"))
}

fn wrong_operator(operator: &str, field: &str) -> Error {
    invalid(format!(
        "invalid expression: operation {operator} is not supported for {field} filter"
    ))
}

fn compare_text(prefix: &str, value: &str, operator: &str, field: &str) -> Result<bool> {
    if prefix.is_empty() {
        return Err(invalid(format!("{field} cannot be empty")));
    }
    match operator {
        "=" => Ok(value == prefix),
        "!=" => Ok(value != prefix),
        "starts_with" => Ok(value.starts_with(prefix)),
        "not starts_with" => Ok(!value.starts_with(prefix)),
        _ => Err(wrong_operator(operator, field)),
    }
}

/// `order` is that of the stored value to the value of the query.
fn compare_order(order: Ordering, operator: &str, field: &str) -> Result<bool> {
    match operator {
        "=" => Ok(order.is_eq()),
        "!=" => Ok(order.is_ne()),
        ">" => Ok(order.is_gt()),
        ">=" => Ok(order.is_ge()),
        "<" => Ok(order.is_lt()),
        "<=" => Ok(order.is_le()),
        _ => Err(wrong_operator(operator, field)),
    }
}

fn compare_time(stored: Time, value: &str, operator: &str, field: &str) -> Result<bool> {
    compare_order(stored.cmp(&time(value)?), operator, field)
}

/// Escapes stay as they are, like in Go.
fn text(value: &str) -> Result<&str> {
    value
        .strip_prefix('\'')
        .and_then(|value| value.strip_suffix('\''))
        .ok_or_else(|| invalid(format!("value {value} is not a string value")))
}

fn int(value: &str) -> Result<i64> {
    value
        .parse()
        .map_err(|e| invalid(format!("value {value} is not an integer: {e}")))
}

/// Nanoseconds since 1970, or RFC 3339.
fn time(value: &str) -> Result<Time> {
    if let Ok(nanos) = value.parse::<i64>() {
        return Ok(Time::from_timestamp_nanos(nanos.max(0)));
    }
    let value = text(value)?;
    temporal_persistence::time::parse_rfc3339(value)
        .ok_or_else(|| invalid(format!("cannot parse {value} as RFC 3339 time")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use temporal_proto::temporal::api::common::v1::ActivityType;
    use temporal_proto::temporal::api::failure::v1::Failure;
    use temporal_proto::temporal::api::rules::v1::workflow_rule_spec::ActivityStartingTrigger;

    const START: &str = "2023-10-26T14:30:00Z";
    const BEFORE: &str = "2023-10-26T13:00:00Z";
    const AFTER: &str = "2023-10-26T15:00:00Z";
    const LATER: &str = "2023-10-26T16:00:00Z";

    fn at(time: &str, seconds: i64) -> Option<prost_types::Timestamp> {
        let time = temporal_persistence::time::parse_rfc3339(time).unwrap();
        Some(prost_types::Timestamp {
            seconds: time.timestamp() + seconds,
            nanos: 0,
        })
    }

    fn activity() -> ActivityInfo {
        ActivityInfo {
            activity_id: "activity_id".to_owned(),
            activity_type: Some(ActivityType {
                name: "activity_type".to_owned(),
            }),
            task_queue: "task_queue".to_owned(),
            started_time: at(START, 0),
            started_event_id: 1,
            scheduled_event_id: 1,
            attempt: 2,
            last_attempt_complete_time: at(START, 0),
            scheduled_time: at(START, 10),
            retry_last_failure: Some(Failure {
                message: "disk is full".to_owned(),
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    fn run() -> (WorkflowExecutionInfo, WorkflowExecutionState) {
        let info = WorkflowExecutionInfo {
            workflow_id: "workflow_id".to_owned(),
            workflow_type_name: "workflow_type".to_owned(),
            ..Default::default()
        };
        let execution = WorkflowExecutionState {
            start_time: at(START, 0),
            status: WorkflowExecutionStatus::Running as i32,
            ..Default::default()
        };
        (info, execution)
    }

    fn check(fields: &impl Fields, query: &str, expected: Option<bool>) {
        assert_eq!(evaluate(fields, query).ok(), expected, "{query}");
    }

    fn check_times(fields: &impl Fields, field: &str) {
        for (operator, before, same, after) in [
            ("=", false, true, false),
            ("!=", true, false, true),
            (">", true, false, false),
            (">=", true, true, false),
            ("<", false, false, true),
            ("<=", false, true, true),
        ] {
            for (time, expected) in [(BEFORE, before), (START, same), (AFTER, after)] {
                check(
                    fields,
                    &format!("{field} {operator} '{time}'"),
                    Some(expected),
                );
            }
        }
        for (from, to, expected) in [
            (BEFORE, AFTER, true),
            (AFTER, LATER, false),
            (BEFORE, START, true),
            (START, AFTER, true),
        ] {
            let range = format!("'{from}' and '{to}'");
            check(fields, &format!("{field} between {range}"), Some(expected));
            check(
                fields,
                &format!("{field} not between {range}"),
                Some(!expected),
            );
        }
        check(fields, &format!("{field} > 0"), Some(true));
        check(fields, &format!("{field} > 'yesterday'"), None);
        check(fields, &format!("{field} starts_with '{START}'"), None);
    }

    /// The cases of `activity_evaluator_test.go`, and errors.
    #[test]
    fn activities() {
        let ai = activity();
        for (query, expected) in [
            ("", None),
            ("where ActivityId = 'activity_id'", None),
            ("select * where ActivityId = 'activity_id'", None),
            ("ActivityId = 'activity_id'", Some(true)),
            ("ActivityId starts_with 'activity_'", Some(true)),
            ("ActivityId not starts_with 'other_activity_'", Some(true)),
            ("ActivityType = 'activity_type'", Some(true)),
            ("ActivityType starts_with 'activity_'", Some(true)),
            ("ActivityType not starts_with 'activity_'", Some(false)),
            ("TaskQueue = 'task_queue'", Some(true)),
            ("TaskQueue starts_with 'task_q'", Some(true)),
            ("TaskQueue != 'task_queue'", Some(false)),
            ("ActivityState = 'Started'", Some(true)),
            ("ActivityState = 'Terminated'", Some(false)),
            (
                "ActivityId = 'activity_id' AND ActivityType = 'x'",
                Some(false),
            ),
            (
                "ActivityId = 'x' OR ActivityType = 'activity_type'",
                Some(true),
            ),
            ("ActivityId = 'x' OR ActivityType = 'x'", Some(false)),
            (
                "(ActivityId = 'x' OR Attempts = 2) AND TaskQueue = 'task_queue'",
                Some(true),
            ),
            // The right side is not evaluated.
            ("ActivityId = 'x' AND Unknown = 'x'", Some(false)),
            ("ActivityId = 'activity_id' OR Unknown = 'x'", Some(true)),
            ("ActivityId = 'activity_id' AND Unknown = 'x'", None),
            ("Attempts = 2", Some(true)),
            ("Attempts != 2", Some(false)),
            ("Attempts = 'two'", None),
            ("Attempts >= 3", Some(false)),
            ("Attempts > 1", Some(true)),
            ("Attempts <= 1", Some(false)),
            ("Attempts < 3", Some(true)),
            ("BackoffInterval = 10", Some(true)),
            ("BackoffInterval = 'two'", None),
            ("BackoffInterval >= 12", Some(false)),
            ("BackoffInterval > 10", Some(false)),
            ("BackoffInterval <= 10", Some(true)),
            ("BackoffInterval < 10", Some(false)),
            // Go's parser does not know the only operator that Go's matcher accepts.
            ("LastFailure contains 'full'", None),
            ("LastFailure = 'disk is full'", None),
            ("ActivityId = ''", None),
            ("ActivityId = 5", None),
            ("ActivityId > 'a'", None),
            ("activityid = 'activity_id'", None),
            ("not ActivityId = 'activity_id'", None),
            ("ActivityId is null", None),
            ("ActivityId in ('activity_id')", None),
            ("ActivityId", None),
            ("ActivityId = 'activity_id' limit 1", None),
        ] {
            check(&ai, query, expected);
        }
        check_times(&ai, "StartedTime");
    }

    #[test]
    fn activity_states() {
        let mut ai = activity();
        ai.cancel_requested = true;
        check(&ai, "ActivityState = 'Started'", Some(true));
        ai.started_event_id = 0;
        check(&ai, "ActivityState = 'CancelRequested'", Some(true));
        ai.cancel_requested = false;
        check(&ai, "ActivityState = 'Scheduled'", Some(true));
        ai.paused = true;
        check(&ai, "ActivityState = 'Paused'", Some(true));
        ai.attempt = 1;
        check(&ai, "BackoffInterval < 100", Some(false));
        ai.retry_last_failure = None;
        check(&ai, "LastFailure = 'x'", Some(false));
        ai.started_time = None;
        check(
            &ai,
            &format!("StartedTime not between '{BEFORE}' and '{AFTER}'"),
            Some(true),
        );
    }

    /// The cases of `mutable_state_evaluator_test.go`, and errors.
    #[test]
    fn runs() {
        let (info, execution) = run();
        let fields = Run {
            info: &info,
            execution: &execution,
        };
        for (query, expected) in [
            ("", None),
            ("WorkflowId = 'workflow_id'", Some(true)),
            ("WorkflowId starts_with 'workflow_'", Some(true)),
            ("WorkflowId not starts_with 'other_workflow_'", Some(true)),
            ("WorkflowType = 'workflow_type'", Some(true)),
            ("WorkflowType starts_with 'workflow_'", Some(false)),
            ("WorkflowType starts_with 'workflow_type_2'", Some(true)),
            ("ExecutionStatus = 'Running'", Some(true)),
            ("ExecutionStatus = 'Terminated'", Some(false)),
            ("ExecutionStatus != 'Terminated'", Some(true)),
            ("ExecutionStatus starts_with 'Run'", None),
            (
                "WorkflowId = 'workflow_id' AND WorkflowType = 'x'",
                Some(false),
            ),
            (
                "WorkflowId = 'x' OR WorkflowType = 'workflow_type'",
                Some(true),
            ),
            ("RunId = 'x'", None),
        ] {
            check(&fields, query, expected);
        }
        check_times(&fields, "StartTime");
        check(
            &fields,
            "StartTime != '2023-10-26T14:30:00+00:00'",
            Some(true),
        );
    }

    #[test]
    fn rules_need_a_trigger() {
        let (info, execution) = run();
        let rule = |query: &str, predicate: Option<&str>| {
            let trigger = predicate.map(|predicate| {
                Trigger::ActivityStart(ActivityStartingTrigger {
                    predicate: predicate.to_owned(),
                })
            });
            let rule = WorkflowRuleSpec {
                visibility_query: query.to_owned(),
                trigger,
                ..Default::default()
            };
            matches(&info, &execution, &activity(), &rule).ok()
        };
        let activity = Some("ActivityType = 'activity_type'");
        assert_eq!(rule("", activity), Some(true));
        assert_eq!(rule("WorkflowId = 'workflow_id'", activity), Some(true));
        assert_eq!(rule("WorkflowId = 'x'", activity), Some(false));
        assert_eq!(rule("Unknown = 'x'", activity), None);
        assert_eq!(rule("", Some("ActivityType = 'x'")), Some(false));
        assert_eq!(rule("", None), Some(false));
    }
}
