use chrono::{DateTime, FixedOffset, TimeDelta, Utc};
use temporal_proto::temporal::api::enums::v1::WorkflowExecutionStatus as Status;
use temporal_sqlparser::Expr;

use super::VisibilityRecord;

pub(super) struct Filter {
    pub earliest: DateTime<Utc>,
    pub latest: DateTime<Utc>,
    pub empty: bool,
    workflow_id: Option<String>,
    run_id: Option<String>,
    workflow_type: Option<String>,
    status: Option<Status>,
}

impl Filter {
    pub fn parse(query: &str) -> Result<Self, String> {
        let mut filter = Self {
            earliest: DateTime::from_timestamp(-62_135_596_800, 0).expect("Go zero time"),
            latest: Utc::now(),
            empty: false,
            workflow_id: None,
            run_id: None,
            workflow_type: None,
            status: None,
        };
        if !query.trim().is_empty() {
            let statement =
                temporal_sqlparser::parse(&format!("select * from dummy where {query}"))
                    .map_err(|error| error.to_string())?;
            let expression = statement.filter.ok_or("where expression is nil")?;
            filter.apply(&expression)?;
        }
        Ok(filter)
    }

    fn apply(&mut self, expression: &Expr) -> Result<(), String> {
        match expression {
            Expr::Paren(inner) => self.apply(inner),
            Expr::And(left, right) => {
                self.apply(left)?;
                self.apply(right)
            }
            Expr::Comparison {
                left,
                operator,
                right,
                ..
            } => {
                if !matches!(**left, Expr::Column(_)) {
                    return Err(format!("invalid filter name: {left}"));
                }
                if !matches!(**right, Expr::Literal(_)) {
                    return Err(format!("invalid value: {right}"));
                }
                self.compare(&left.to_string(), operator, &right.to_string())
            }
            _ => Err("only comparison and \"and\" expression is supported".into()),
        }
    }

    fn compare(&mut self, field: &str, op: &str, literal: &str) -> Result<(), String> {
        let equality = || {
            if op == "=" {
                Ok(())
            } else {
                Err(format!("only operation = is support for {field}"))
            }
        };
        match field {
            "WorkflowId" | "RunId" | "WorkflowType" => {
                let value = unquote(literal)?;
                equality()?;
                let slot = match field {
                    "WorkflowId" => &mut self.workflow_id,
                    "RunId" => &mut self.run_id,
                    _ => &mut self.workflow_type,
                };
                self.empty |= slot.get_or_insert_with(|| value.to_owned()).as_str() != value;
            }
            "ExecutionStatus" => {
                equality()?;
                let value = unquote(literal).unwrap_or(literal).trim().to_lowercase();
                let status = match value.as_str() {
                    "completed" | "2" => Status::Completed,
                    "failed" | "3" => Status::Failed,
                    "canceled" | "4" => Status::Canceled,
                    "terminated" | "5" => Status::Terminated,
                    "continuedasnew" | "continued_as_new" | "6" => Status::ContinuedAsNew,
                    "timedout" | "timed_out" | "7" => Status::TimedOut,
                    _ => return Err(format!("unknown workflow close status: {value}")),
                };
                self.empty |= *self.status.get_or_insert(status) != status;
            }
            "CloseTime" => {
                let time = go_time(literal)?.to_utc();
                let tick = TimeDelta::nanoseconds(1);
                match op {
                    "=" => {
                        self.earliest = self.earliest.max(time);
                        self.latest = self.latest.min(time);
                    }
                    ">" => self.earliest = self.earliest.max(time + tick),
                    ">=" => self.earliest = self.earliest.max(time),
                    "<" => self.latest = self.latest.min(time - tick),
                    "<=" => self.latest = self.latest.min(time),
                    _ => return Err(format!("operator {op} is not supported for close time")),
                }
            }
            _ => return Err(format!("unknown filter name: {field}")),
        }
        Ok(())
    }

    pub fn matches(&self, record: &VisibilityRecord) -> bool {
        self.workflow_id
            .as_ref()
            .is_none_or(|id| *id == record.workflow_id)
            && self.run_id.as_ref().is_none_or(|id| *id == record.run_id)
            && self
                .workflow_type
                .as_ref()
                .is_none_or(|name| *name == record.workflow_type_name)
            && self
                .status
                .is_none_or(|status| status as i32 == record.status)
    }
}

pub(super) fn unquote(literal: &str) -> Result<&str, String> {
    literal
        .strip_prefix('\'')
        .and_then(|text| text.strip_suffix('\''))
        .ok_or_else(|| format!("value {literal} is not a string value"))
}

pub(super) fn go_time(literal: &str) -> Result<DateTime<FixedOffset>, String> {
    // Go's time.Parse(time.RFC3339, ...) accepts a single-digit hour.
    if let Ok(text) = unquote(literal)
        && let Some([b'T', b'0'..=b'9', b':']) = text.as_bytes().get(10..13)
    {
        return close_time(&literal.replacen('T', "T0", 1));
    }
    close_time(literal)
}

pub(super) fn close_time(literal: &str) -> Result<DateTime<FixedOffset>, String> {
    if let Ok(nanos) = literal.parse::<i64>() {
        let time = DateTime::from_timestamp_nanos(nanos.max(0));
        return Ok(time.fixed_offset());
    }
    let text = unquote(literal)?;
    let invalid = || format!("invalid RFC3339 close time: {text}");
    if text.as_bytes().get(10) != Some(&b'T') || text.ends_with('z') {
        return Err(invalid());
    }
    let time = DateTime::parse_from_rfc3339(&text.replace(',', ".")).map_err(|_| invalid())?;
    if time.timestamp_subsec_nanos() >= 1_000_000_000 {
        return Err(invalid());
    }
    Ok(time)
}
