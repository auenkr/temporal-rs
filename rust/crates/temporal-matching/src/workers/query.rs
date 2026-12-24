//! Filters of workers, written like the condition of a SQL query. Port of
//! `worker_query_engine.go`, which documents the columns and operators.

use chrono::{DateTime, Utc};
use prost_types::Timestamp;
use temporal_common::enums::GoEnum;
use temporal_persistence::time::{Time, epoch, parse_rfc3339, zero};
use temporal_proto::temporal::api::enums::v1::WorkerStatus;
use temporal_proto::temporal::api::worker::v1::WorkerHeartbeat;
use temporal_sqlparser::{Expr, parse};

use crate::error::{Error, Result};

/// Matches all workers if there is no condition.
pub struct Query(Option<Expr>);

impl Query {
    pub fn parse(query: &str) -> Result<Self> {
        if query.is_empty() {
            return Ok(Self(None));
        }
        let mut sql = query.trim().to_owned();
        if !sql.is_empty() {
            let lower = sql.to_lowercase();
            if lower.starts_with("where ") || lower.starts_with("select ") {
                return Err(Error::unknown(format!("invalid filter: {sql}")));
            }
            sql = format!("select * from table1 where {sql}");
        }
        let select =
            parse(&sql).map_err(|e| Error::invalid_argument(format!("malformed query: {e}")))?;
        let unsupported =
            |what| Error::invalid_argument(format!("operation is not supported: {what}"));
        if select.limit.is_some() {
            return Err(unsupported("'limit' clause"));
        }
        let filter = select.filter;
        Ok(Self(Some(filter.ok_or_else(|| {
            unsupported("'where' clause is missing")
        })?)))
    }

    /// A condition that cannot be evaluated matches no worker.
    pub fn matches(&self, worker: &WorkerHeartbeat) -> bool {
        let Self(Some(condition)) = self else {
            return true;
        };
        evaluate(condition, worker).unwrap_or(false)
    }
}

/// Nothing if the condition is not supported.
fn evaluate(condition: &Expr, worker: &WorkerHeartbeat) -> Option<bool> {
    match condition {
        Expr::And(left, right) => Some(evaluate(left, worker)? && evaluate(right, worker)?),
        Expr::Or(left, right) => Some(evaluate(left, worker)? || evaluate(right, worker)?),
        Expr::Paren(inner) => evaluate(inner, worker),
        Expr::Comparison {
            left,
            operator,
            right,
            ..
        } => {
            let column = column(left)?;
            if !matches!(**right, Expr::Literal(_)) {
                return None;
            }
            let value = right.to_string();
            if let Some(actual) = text(&column, worker) {
                return compare_text(&actual, operator, unquote(&value)?);
            }
            // A missing time is the Unix epoch here, as in Go.
            let actual = time(&column, worker)?.unwrap_or_else(epoch);
            compare_time(actual, operator, parse_time(&value)?)
        }
        Expr::Range {
            left,
            operator,
            from,
            to,
        } => {
            let column = column(left)?;
            let actual = time(&column, worker)?;
            let range = parse_time(&from.to_string())?..=parse_time(&to.to_string())?;
            let Some(actual) = actual.filter(|t| *t != zero()) else {
                return Some(false);
            };
            match *operator {
                "between" => Some(range.contains(&actual)),
                "not between" => Some(!range.contains(&actual)),
                _ => None,
            }
        }
        Expr::Is { expr, operator } => {
            let column = column(expr)?;
            let is_null = match *operator {
                "is null" => true,
                "is not null" => false,
                _ => return None,
            };
            let is_missing = match text(&column, worker) {
                Some(value) => value.is_empty(),
                None => time(&column, worker)?.is_none_or(|t| t == zero()),
            };
            Some(is_missing == is_null)
        }
        _ => None,
    }
}

fn column(expr: &Expr) -> Option<String> {
    // The parser quotes reserved words such as `status`.
    matches!(expr, Expr::Column(_)).then(|| expr.to_string().replace('`', ""))
}

/// The value of a text column. Nothing if there is no such column.
fn text(column: &str, worker: &WorkerHeartbeat) -> Option<String> {
    let version = worker.deployment_version.as_ref();
    Some(match column {
        "WorkerInstanceKey" => worker.worker_instance_key.clone(),
        "WorkerIdentity" => worker.worker_identity.clone(),
        "HostName" => {
            let host = worker.host_info.as_ref();
            host.map(|h| h.host_name.clone()).unwrap_or_default()
        }
        "TaskQueue" => worker.task_queue.clone(),
        "DeploymentName" => version
            .map(|v| v.deployment_name.clone())
            .unwrap_or_default(),
        "BuildId" => version.map(|v| v.build_id.clone()).unwrap_or_default(),
        "SdkName" => worker.sdk_name.clone(),
        "SdkVersion" => worker.sdk_version.clone(),
        // The parser makes the reserved word `Status` lowercase.
        "WorkerStatus" | "status" => WorkerStatus::go_name_of(worker.status).into_owned(),
        _ => return None,
    })
}

/// The value of a time column, if the worker sent it. Nothing if there is no such column.
fn time(column: &str, worker: &WorkerHeartbeat) -> Option<Option<Time>> {
    let value = match column {
        "StartTime" => &worker.start_time,
        "HeartbeatTime" => &worker.heartbeat_time,
        _ => return None,
    };
    Some(value.as_ref().map(from_proto))
}

fn from_proto(t: &Timestamp) -> Time {
    let nanos = u32::try_from(t.nanos).unwrap_or_default();
    DateTime::<Utc>::from_timestamp(t.seconds, nanos).unwrap_or(if t.seconds < 0 {
        DateTime::<Utc>::MIN_UTC
    } else {
        DateTime::<Utc>::MAX_UTC
    })
}

fn unquote(literal: &str) -> Option<&str> {
    literal.strip_prefix('\'')?.strip_suffix('\'')
}

/// Nanoseconds since the epoch, or RFC 3339 in quotes.
fn parse_time(literal: &str) -> Option<Time> {
    if let Ok(nanos) = literal.parse::<i64>() {
        return Some(DateTime::from_timestamp_nanos(nanos.max(0)));
    }
    parse_rfc3339(unquote(literal)?)
}

fn compare_text(actual: &str, operator: &str, value: &str) -> Option<bool> {
    if value.is_empty() {
        return None;
    }
    Some(match operator {
        "=" => actual == value,
        "!=" => actual != value,
        "starts_with" => actual.starts_with(value),
        "not starts_with" => !actual.starts_with(value),
        _ => return None,
    })
}

fn compare_time(actual: Time, operator: &str, value: Time) -> Option<bool> {
    Some(match operator {
        "=" => actual == value,
        "!=" => actual != value,
        ">" => actual > value,
        ">=" => actual >= value,
        "<" => actual < value,
        "<=" => actual <= value,
        _ => return None,
    })
}
