use std::fmt;

use chrono::{DateTime, Utc};
use temporal_common::{enums::GoEnum, go};
use temporal_persistence::{sql::db::Dialect, time};
use temporal_proto::temporal::api::enums::v1::WorkflowExecutionStatus;
use temporal_searchattribute::sadefs;

use crate::query::{Error, Result, SaColumn, StoreQueryConverter, Value};

/// SQLite has no default escape character, and MySQL would need `\` to be escaped itself.
const LIKE_ESCAPE: char = '!';

const KEYWORD_LIST_FTS_TABLE: &str = "executions_visibility_fts_keyword_list";
const TEXT_FTS_TABLE: &str = "executions_visibility_fts_text";

/// A condition as SQL text.
#[derive(Clone, Debug, PartialEq)]
pub struct SqlExpr {
    text: String,
    /// `not`, `and` or `or` without parentheses around it.
    compound: bool,
}

impl SqlExpr {
    fn simple(text: String) -> Self {
        Self {
            text,
            compound: false,
        }
    }

    fn compound(text: String) -> Self {
        Self {
            text,
            compound: true,
        }
    }

    fn not_if(self, negate: bool) -> Self {
        if negate {
            Self::compound(format!("not {self}"))
        } else {
            self
        }
    }
}

impl fmt::Display for SqlExpr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.text)
    }
}

/// A value as SQL text.
enum Operand {
    /// Escaped, without the quotes.
    Text(String),
    Raw(String),
    Tuple(Vec<Operand>),
}

impl fmt::Display for Operand {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Text(text) => write!(f, "'{text}'"),
            Self::Raw(text) => f.write_str(text),
            Self::Tuple(items) => {
                f.write_str("(")?;
                for (i, item) in items.iter().enumerate() {
                    write!(f, "{}{item}", if i == 0 { "" } else { ", " })?;
                }
                f.write_str(")")
            }
        }
    }
}

impl Operand {
    fn new(column: &SaColumn, value: &Value) -> Self {
        match value {
            Value::String(name) if column.field_name == sadefs::EXECUTION_STATUS => {
                // The query converter has checked the name.
                let status = WorkflowExecutionStatus::parse_go_name(name).unwrap_or_default();
                Self::Raw((status as i32).to_string())
            }
            Value::String(text) => Self::Text(escape(text)),
            Value::Int(v) => Self::Raw(v.to_string()),
            // Without an exponent, like Go's format 'f'.
            Value::Float(v) => Self::Raw(v.to_string()),
            Value::Bool(v) => Self::Raw(v.to_string()),
            Value::Tuple(items) => {
                Self::Tuple(items.iter().map(|item| Self::new(column, item)).collect())
            }
        }
    }

    fn text(&self) -> Result<&str> {
        match self {
            Self::Text(text) => Ok(text),
            other => Err(Error::invalid(format_args!(
                "unexpected value type (expected string, got {other})"
            ))),
        }
    }

    fn tuple(&self) -> Result<&[Operand]> {
        match self {
            Self::Tuple(items) => Ok(items),
            other => Err(Error::invalid(format_args!(
                "unexpected value type (expected tuple of strings, got {other})"
            ))),
        }
    }

    fn texts(&self) -> Result<Vec<&str>> {
        self.tuple()?
            .iter()
            .map(|item| match item {
                Self::Text(text) => Ok(text.as_str()),
                other => Err(Error::invalid(format_args!(
                    "unexpected value type in tuple (expected string, got {other})"
                ))),
            })
            .collect()
    }

    fn tokens(&self) -> Result<Vec<&str>> {
        let tokens: Vec<&str> = self.text()?.split(' ').filter(|t| !t.is_empty()).collect();
        if tokens.is_empty() {
            return Err(Error::invalid(
                "unexpected value for Text type search attribute (no tokens found)",
            ));
        }
        Ok(tokens)
    }
}

/// The same for all databases, although only MySQL reads `\` as an escape character, so that the
/// others look for the text with backslashes. Kept, because Go does it.
fn escape(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        match c {
            '\'' => out.push_str("''"),
            '"' => out.push_str("\\\""),
            '\x08' => out.push_str("\\b"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\\' => out.push_str("\\\\"),
            c => out.push(c),
        }
    }
    out
}

/// A pattern for `like`.
fn prefix_pattern(prefix: &str) -> String {
    let mut out = String::with_capacity(prefix.len() + 1);
    for c in prefix.chars() {
        if matches!(c, '%' | '_' | LIKE_ESCAPE) {
            out.push(LIKE_ESCAPE);
        }
        out.push(c);
    }
    out.push('%');
    out
}

/// Builds conditions for `executions_visibility`.
#[derive(Clone, Copy, Debug)]
pub struct SqlQueryConverter {
    dialect: Dialect,
}

impl SqlQueryConverter {
    pub fn new(dialect: Dialect) -> Self {
        Self { dialect }
    }

    pub fn dialect(&self) -> Dialect {
        self.dialect
    }

    /// The close time, which is the largest datetime for open executions.
    pub(super) fn close_time(&self) -> &'static str {
        // The schemas have an index on each of these expressions.
        match self.dialect {
            Dialect::Postgres => "coalesce(close_time, '9999-12-31 23:59:59')",
            Dialect::MySql => "coalesce(close_time, cast('9999-12-31 23:59:59' as datetime))",
            Dialect::Sqlite => "coalesce(close_time, '9999-12-31 23:59:59+00:00')",
        }
    }
}

impl StoreQueryConverter for SqlQueryConverter {
    type Expr = SqlExpr;

    fn format_datetime(&self, time: DateTime<Utc>) -> String {
        let text = time::to_sqlite_text(time::truncate_micros(time));
        match self.dialect {
            Dialect::Sqlite => text,
            Dialect::Postgres | Dialect::MySql => text.trim_end_matches("+00:00").to_owned(),
        }
    }

    fn paren(&self, expr: SqlExpr) -> SqlExpr {
        if expr.compound {
            SqlExpr::simple(format!("({expr})"))
        } else {
            expr
        }
    }

    fn not(&self, expr: SqlExpr) -> SqlExpr {
        self.paren(expr).not_if(true)
    }

    fn and(&self, left: SqlExpr, right: SqlExpr) -> SqlExpr {
        let (left, right) = (self.paren(left), self.paren(right));
        SqlExpr::compound(format!("{left} and {right}"))
    }

    fn or(&self, left: SqlExpr, right: SqlExpr) -> SqlExpr {
        SqlExpr::compound(format!("{left} or {right}"))
    }

    fn comparison(&self, operator: &str, column: &SaColumn, value: &Value) -> Result<SqlExpr> {
        let value = Operand::new(column, value);
        Ok(SqlExpr::simple(format!(
            "{} {operator} {value}",
            column.sql_name()
        )))
    }

    fn keyword_comparison(
        &self,
        operator: &str,
        column: &SaColumn,
        value: &Value,
    ) -> Result<SqlExpr> {
        let like = match operator {
            "starts_with" => "like",
            "not starts_with" => "not like",
            _ => return self.comparison(operator, column, value),
        };
        let Operand::Text(prefix) = Operand::new(column, value) else {
            return Err(Error::invalid(format_args!(
                "right-hand side of \"{operator}\" operator must be a literal string (got: {value})"
            )));
        };
        Ok(SqlExpr::simple(format!(
            "{} {like} '{}' escape '{LIKE_ESCAPE}'",
            column.sql_name(),
            prefix_pattern(&prefix)
        )))
    }

    fn keyword_list_comparison(
        &self,
        operator: &str,
        column: &SaColumn,
        value: &Value,
    ) -> Result<SqlExpr> {
        let value = Operand::new(column, value);
        let name = column.sql_name();
        let negate = matches!(operator, "!=" | "not in");
        let list = matches!(operator, "in" | "not in");
        Ok(match (self.dialect, list) {
            (Dialect::Postgres, false) => pg_contains(name, &value).not_if(negate),
            (Dialect::Postgres, true) => {
                let any = value
                    .tuple()?
                    .iter()
                    .map(|item| pg_contains(name, item))
                    .reduce(|left, right| self.or(left, right))
                    .ok_or_else(|| Error::invalid("empty tuple"))?;
                // Around a single condition too.
                SqlExpr::simple(format!("({any})")).not_if(negate)
            }
            (Dialect::MySql, false) => {
                SqlExpr::simple(format!("{value} member of ({name})")).not_if(negate)
            }
            (Dialect::MySql, true) => {
                let json =
                    go::json::to_vec(&value.texts()?).map_err(|e| Error::invalid(e.to_string()))?;
                SqlExpr::simple(format!(
                    "json_overlaps({name}, cast('{}' as json))",
                    String::from_utf8_lossy(&json)
                ))
                .not_if(negate)
            }
            (Dialect::Sqlite, false) => {
                sqlite_match(KEYWORD_LIST_FTS_TABLE, name, &[value.text()?], negate)
            }
            (Dialect::Sqlite, true) => {
                sqlite_match(KEYWORD_LIST_FTS_TABLE, name, &value.texts()?, negate)
            }
        })
    }

    fn text_comparison(&self, operator: &str, column: &SaColumn, value: &Value) -> Result<SqlExpr> {
        let value = Operand::new(column, value);
        let name = column.sql_name();
        let negate = operator == "!=";
        Ok(match self.dialect {
            Dialect::Postgres => {
                let tokens = value.tokens()?.join(" | ");
                SqlExpr::simple(format!("{name} @@ '{tokens}'::tsquery")).not_if(negate)
            }
            Dialect::MySql => SqlExpr::simple(format!(
                "match({name}) against ({value} in natural language mode)"
            ))
            .not_if(negate),
            Dialect::Sqlite => sqlite_match(TEXT_FTS_TABLE, name, &value.tokens()?, negate),
        })
    }

    fn range(
        &self,
        operator: &str,
        column: &SaColumn,
        from: &Value,
        to: &Value,
    ) -> Result<SqlExpr> {
        let (from, to) = (Operand::new(column, from), Operand::new(column, to));
        Ok(SqlExpr::simple(format!(
            "{} {operator} {from} and {to}",
            column.sql_name()
        )))
    }

    fn is(&self, operator: &str, column: &SaColumn) -> Result<SqlExpr> {
        Ok(SqlExpr::simple(format!("{} {operator}", column.sql_name())))
    }
}

fn pg_contains(name: &str, value: &Operand) -> SqlExpr {
    SqlExpr::simple(format!("{name} @> jsonb_build_array({value})"))
}

fn sqlite_match(table: &str, name: &str, values: &[&str], negate: bool) -> SqlExpr {
    let operator = if negate { "not in" } else { "in" };
    SqlExpr::simple(format!(
        "rowid {operator} (select rowid from {table} where {table} = '{name} : (\"{}\")')",
        values.join("\" OR \"")
    ))
}

#[cfg(test)]
mod tests {
    use temporal_proto::temporal::api::enums::v1::IndexedValueType;

    use super::*;

    #[test]
    fn escapes_values() {
        assert_eq!(escape("a'b\"c\\d\n"), "a''b\\\"c\\\\d\\n");
        assert_eq!(prefix_pattern("a%b_c!d"), "a!%b!_c!!d%");
    }

    #[test]
    fn writes_numbers_without_an_exponent() {
        let column = SaColumn::new("Double01", "Double01", IndexedValueType::Double);
        for (value, text) in [
            (1e21, "1000000000000000000000"),
            (1.0, "1"),
            (-1e-7, "-0.0000001"),
        ] {
            assert_eq!(
                Operand::new(&column, &Value::Float(value)).to_string(),
                text
            );
        }
    }

    #[test]
    fn formats_datetimes_like_the_columns() {
        let time = "2026-01-01T00:00:00.123400789Z".parse().unwrap();
        for (dialect, text) in [
            (Dialect::Postgres, "2026-01-01 00:00:00.1234"),
            (Dialect::MySql, "2026-01-01 00:00:00.1234"),
            (Dialect::Sqlite, "2026-01-01 00:00:00.1234+00:00"),
        ] {
            assert_eq!(SqlQueryConverter::new(dialect).format_datetime(time), text);
        }
    }
}
