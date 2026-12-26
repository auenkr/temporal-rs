use chrono::{DateTime, Utc};
use temporal_sqlparser::Expr;

use super::query::{close_time, unquote};

#[derive(Default)]
struct Index {
    primary: Option<(&'static str, String)>,
    time: Option<(&'static str, DateTime<Utc>)>,
    precision: Option<&'static str>,
}

pub fn visibility_prefix(query: &str) -> Result<String, String> {
    if query.trim().is_empty() {
        return Ok("workflowTypeName".into());
    }
    let statement = temporal_sqlparser::parse(&format!("select * from dummy where {query}"))
        .map_err(|error| error.to_string())?;
    let mut index = Index::default();
    index.apply(&statement.filter.ok_or("where expression is nil")?)?;
    let (key, value) = index
        .primary
        .ok_or("WorkflowId or WorkflowType is required in query")?;
    match (index.time, index.precision) {
        (None, None) => Ok(format!("{key}/{value}/closeTimeout/")),
        (Some((field, time)), Some(format)) => {
            Ok(format!("{key}/{value}/{field}/{}", time.format(format)))
        }
        (None, Some(_)) => Err("SearchPrecision requires a StartTime or CloseTime".into()),
        _ => Err("SearchPrecision is required when searching for a StartTime or CloseTime".into()),
    }
}

impl Index {
    fn apply(&mut self, expr: &Expr) -> Result<(), String> {
        let (field, operator, value) = match expr {
            Expr::Paren(inner) => return self.apply(inner),
            Expr::And(left, right) => {
                self.apply(left)?;
                return self.apply(right);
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
                (left.to_string(), *operator, right.to_string())
            }
            _ => return Err("only comparison and \"and\" expression is supported".into()),
        };
        if operator != "=" {
            return Err(format!("only operation = is support for {field}"));
        }
        match field.as_str() {
            "WorkflowId" | "WorkflowTypeName" | "WorkflowType" => {
                let key = if field == "WorkflowId" {
                    "workflowID"
                } else {
                    "workflowTypeName"
                };
                if let Some((previous, _)) = &self.primary {
                    return Err(if *previous == key {
                        format!("can not query {field} multiple times")
                    } else {
                        "only one of WorkflowId or WorkflowType can be specified in a query".into()
                    });
                }
                self.primary = Some((key, unquote(&value)?.into()));
            }
            "StartTime" | "CloseTime" => {
                let key = if field == "StartTime" {
                    "startTimeout"
                } else {
                    "closeTimeout"
                };
                if self.time.is_some_and(|(previous, _)| previous != key) {
                    return Err(
                        "only one of StartTime or CloseTime can be specified in a query".into(),
                    );
                }
                self.time = Some((key, close_time(&value)?));
            }
            "SearchPrecision" => {
                let precision = match unquote(&value)? {
                    "Day" => "%Y-%m-%dT",
                    "Hour" => "%Y-%m-%dT%H",
                    "Minute" => "%Y-%m-%dT%H:%M",
                    "Second" => "%Y-%m-%dT%H:%M:%S",
                    other => return Err(format!("invalid value for SearchPrecision: {other}")),
                };
                if self
                    .precision
                    .replace(precision)
                    .is_some_and(|old| old != precision)
                {
                    return Err("only one expression is allowed for SearchPrecision".into());
                }
            }
            _ => return Err(format!("unknown filter name: {field}")),
        }
        Ok(())
    }
}
