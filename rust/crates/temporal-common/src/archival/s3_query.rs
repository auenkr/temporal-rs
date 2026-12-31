use chrono::{DateTime, FixedOffset};
use temporal_sqlparser::Expr;

use super::query::{close_time, go_time, unquote};

#[derive(Default)]
struct Index {
    gcs: bool,
    hashes: [Option<String>; 3],
    empty: bool,
    primary: Option<(&'static str, String)>,
    time: Option<(&'static str, DateTime<FixedOffset>)>,
    precision: Option<&'static str>,
}

pub fn gcs_filter(query: &str) -> Result<(String, impl Fn(&str) -> bool), String> {
    let mut index = Index {
        gcs: true,
        ..Default::default()
    };
    let prefix = if query.trim().is_empty() {
        "closeTimeout".to_owned()
    } else {
        let statement = temporal_sqlparser::parse(&format!("select * from dummy where {query}"))
            .map_err(|error| error.to_string())?;
        index.apply(&statement.filter.ok_or("where expression is nil")?)?;
        let (field, time) = index.time.ok_or("requires a StartTime or CloseTime")?;
        let precision = index
            .precision
            .ok_or("SearchPrecision is required when searching for a StartTime or CloseTime")?;
        format!("{field}_{}", time.to_utc().format(precision))
    };
    Ok((prefix, move |key: &str| {
        let Some(name) = key
            .rsplit('/')
            .next()
            .and_then(|name| name.strip_suffix(".visibility"))
        else {
            return false;
        };
        let mut parts = name.split('_').skip(2);
        !index.empty
            && index.hashes.iter().all(|hash| {
                parts
                    .next()
                    .is_some_and(|part| hash.as_deref().is_none_or(|value| value == part))
            })
            && parts.next().is_none()
    }))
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
            "WorkflowId" | "WorkflowType" | "RunId" if self.gcs => {
                let position = match field.as_str() {
                    "WorkflowType" => 0,
                    "WorkflowId" => 1,
                    _ => 2,
                };
                let value = unquote(&value)?;
                let hash = crate::farm::fingerprint64(value.as_bytes()).to_string();
                self.empty |= self.hashes[position]
                    .replace(hash.clone())
                    .is_some_and(|old| old != hash);
            }
            "WorkflowTypeName" if self.gcs => return Err(format!("unknown filter name: {field}")),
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
                // Go's S3 key builder formats the supplied wall time in its own offset.
                let time = if self.gcs {
                    close_time(&value)?
                } else {
                    s3_time(&value)?
                };
                self.time = Some((key, time));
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

fn s3_time(literal: &str) -> Result<DateTime<FixedOffset>, String> {
    if let Ok(text) = unquote(literal)
        && text.as_bytes().get(10) == Some(&b'T')
        && let Some(hour) = text.get(11..13)
        && hour.parse::<u8>().is_ok_and(|value| value >= 24)
    {
        return Err(format!("parsing time {text:?}: hour out of range"));
    }
    go_time(literal)
}
