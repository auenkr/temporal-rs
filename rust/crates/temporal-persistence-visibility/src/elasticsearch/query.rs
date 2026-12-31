//! Elasticsearch expressions for the shared visibility query parser.
use serde_json::{Value as Json, json};
use temporal_persistence::time::{Time, to_rfc3339_nano};

use crate::query::{Error, Result, SaColumn, StoreQueryConverter, Value};

pub(super) struct Converter;

fn literal(value: &Value) -> Json {
    match value {
        Value::String(v) => json!(v),
        Value::Int(v) => json!(v),
        Value::Float(v) => json!(v),
        Value::Bool(v) => json!(v),
        Value::Tuple(v) => Json::Array(v.iter().map(literal).collect()),
    }
}

impl StoreQueryConverter for Converter {
    type Expr = Json;

    fn format_datetime(&self, time: Time) -> String {
        to_rfc3339_nano(time)
    }
    fn paren(&self, expr: Json) -> Json {
        expr
    }
    fn not(&self, expr: Json) -> Json {
        json!({"bool":{"must_not":[expr]}})
    }
    fn and(&self, left: Json, right: Json) -> Json {
        json!({"bool":{"filter":[left,right]}})
    }
    fn or(&self, left: Json, right: Json) -> Json {
        json!({"bool":{"should":[left,right],"minimum_should_match":1}})
    }

    fn comparison(&self, op: &str, col: &SaColumn, value: &Value) -> Result<Json> {
        let name = &col.field_name;
        let v = literal(value);
        let expr = match op {
            "=" | "!=" => json!({"term":{(name):v}}),
            "in" | "not in" => json!({"terms":{(name):v}}),
            "starts_with" | "not starts_with" => json!({"prefix":{(name):v}}),
            "<" | "<=" | ">" | ">=" => {
                let bound = match op {
                    "<" => "lt",
                    "<=" => "lte",
                    ">" => "gt",
                    _ => "gte",
                };
                json!({"range":{(name):{(bound):v}}})
            }
            _ => {
                return Err(Error::operator_not_supported(
                    &col.alias,
                    col.value_type,
                    op,
                ));
            }
        };
        Ok(if op == "!=" || op.starts_with("not ") {
            self.not(expr)
        } else {
            expr
        })
    }

    fn keyword_comparison(&self, op: &str, col: &SaColumn, value: &Value) -> Result<Json> {
        self.comparison(op, col, value)
    }

    fn keyword_list_comparison(&self, op: &str, col: &SaColumn, value: &Value) -> Result<Json> {
        self.comparison(op, col, value)
    }

    fn text_comparison(&self, op: &str, col: &SaColumn, value: &Value) -> Result<Json> {
        let expr = json!({"match":{(&col.field_name):literal(value)}});
        Ok(if op == "!=" { self.not(expr) } else { expr })
    }

    fn range(&self, op: &str, col: &SaColumn, from: &Value, to: &Value) -> Result<Json> {
        let expr = json!({"range":{(&col.field_name):{"gte":literal(from),"lte":literal(to)}}});
        Ok(if op == "not between" {
            self.not(expr)
        } else {
            expr
        })
    }

    fn is(&self, op: &str, col: &SaColumn) -> Result<Json> {
        let expr = json!({"exists":{"field":col.field_name}});
        Ok(if op == "is null" {
            self.not(expr)
        } else {
            expr
        })
    }
}
