//! Conditions of Elasticsearch's query language. Clauses of nested conditions are combined where
//! that does not change the result, so that queries stay flat.

use std::{
    cmp::Ordering,
    collections::{BTreeMap, btree_map::Entry},
};

use chrono::{DateTime, Utc};
use serde_json::{Map, Value as Json, json};
use temporal_persistence::time;

use crate::query::{Error, Result, SaColumn, StoreQueryConverter, Value};

#[derive(Clone, Debug, PartialEq)]
pub enum EsQuery {
    Term(String, Value),
    Terms(String, Vec<Value>),
    /// Full text search.
    Match(String, Value),
    Prefix(String, String),
    Exists(String),
    Range(RangeQuery),
    Bool(BoolQuery),
}

/// A limit, and whether it is part of the range.
pub type Bound = (Value, bool);

#[derive(Clone, Debug, PartialEq)]
pub struct RangeQuery {
    pub field: String,
    pub lower: Option<Bound>,
    pub upper: Option<Bound>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct BoolQuery {
    pub must_not: Vec<EsQuery>,
    pub filter: Vec<EsQuery>,
    /// At least one must match, if there are any.
    pub should: Vec<EsQuery>,
}

impl From<&Value> for Json {
    fn from(value: &Value) -> Self {
        match value {
            Value::String(v) => v.as_str().into(),
            Value::Int(v) => (*v).into(),
            Value::Float(v) => (*v).into(),
            Value::Bool(v) => (*v).into(),
            Value::Tuple(items) => items.iter().map(Self::from).collect(),
        }
    }
}

/// `{field: value}`
fn object(field: &str, value: Json) -> Json {
    Map::from_iter([(field.to_owned(), value)]).into()
}

impl EsQuery {
    pub fn not(self) -> Self {
        BoolQuery {
            must_not: vec![self],
            ..BoolQuery::default()
        }
        .into()
    }

    pub fn to_json(&self) -> Json {
        match self {
            Self::Term(field, value) => json!({ "term": object(field, value.into()) }),
            Self::Terms(field, values) => {
                let values: Json = values.iter().map(Json::from).collect();
                json!({ "terms": object(field, values) })
            }
            Self::Match(field, value) => {
                json!({ "match": object(field, json!({ "query": Json::from(value) })) })
            }
            Self::Prefix(field, prefix) => {
                json!({ "prefix": object(field, prefix.as_str().into()) })
            }
            Self::Exists(field) => json!({ "exists": { "field": field } }),
            Self::Range(range) => json!({ "range": object(&range.field, range.bounds()) }),
            Self::Bool(query) => query.to_json(),
        }
    }
}

impl From<RangeQuery> for EsQuery {
    fn from(range: RangeQuery) -> Self {
        Self::Range(range)
    }
}

impl From<BoolQuery> for EsQuery {
    fn from(query: BoolQuery) -> Self {
        Self::Bool(query)
    }
}

impl RangeQuery {
    fn bounds(&self) -> Json {
        let mut bounds = Map::new();
        for (bound, inclusive_name, name) in
            [(&self.lower, "gte", "gt"), (&self.upper, "lte", "lt")]
        {
            if let Some((value, inclusive)) = bound {
                let name = if *inclusive { inclusive_name } else { name };
                bounds.insert(name.to_owned(), value.into());
            }
        }
        bounds.into()
    }

    /// The range in which both match. `None` if their limits cannot be compared.
    fn intersect(&self, other: &Self) -> Option<Self> {
        Some(Self {
            field: self.field.clone(),
            lower: stricter(&self.lower, &other.lower, Ordering::Greater)?,
            upper: stricter(&self.upper, &other.upper, Ordering::Less)?,
        })
    }
}

fn stricter(a: &Option<Bound>, b: &Option<Bound>, wanted: Ordering) -> Option<Option<Bound>> {
    let (Some((a_value, a_inclusive)), Some((b_value, _))) = (a, b) else {
        return Some(a.as_ref().or(b.as_ref()).cloned());
    };
    let order = compare(a_value, b_value)?;
    let use_a = order == wanted || (order == Ordering::Equal && !a_inclusive);
    Some(if use_a { a } else { b }.clone())
}

/// Compares datetimes by time, not by text.
#[expect(clippy::cast_precision_loss, reason = "Go converts them as well")]
fn compare(a: &Value, b: &Value) -> Option<Ordering> {
    match (a, b) {
        (Value::String(a), Value::String(b)) => {
            Some(match (time::parse_rfc3339(a), time::parse_rfc3339(b)) {
                (Some(a), Some(b)) => a.cmp(&b),
                _ => a.cmp(b),
            })
        }
        (Value::Int(a), Value::Int(b)) => Some(a.cmp(b)),
        (Value::Int(a), Value::Float(b)) => (*a as f64).partial_cmp(b),
        (Value::Float(a), Value::Int(b)) => a.partial_cmp(&(*b as f64)),
        (Value::Float(a), Value::Float(b)) => a.partial_cmp(b),
        _ => None,
    }
}

impl BoolQuery {
    pub fn all(filter: Vec<EsQuery>) -> Self {
        Self {
            filter,
            ..Self::default()
        }
    }

    fn to_json(&self) -> Json {
        let mut filter = merge_ranges(&self.filter);
        let mut should = merge_terms(&self.should);
        if should.len() == 1 {
            filter.append(&mut should);
        }
        let mut clauses = Map::new();
        for (name, queries) in [
            ("must_not", &self.must_not),
            ("filter", &filter),
            ("should", &should),
        ] {
            if !queries.is_empty() {
                clauses.insert(
                    name.to_owned(),
                    queries.iter().map(EsQuery::to_json).collect(),
                );
            }
        }
        if !should.is_empty() {
            clauses.insert("minimum_should_match".to_owned(), "1".into());
        }
        json!({ "bool": clauses })
    }
}

/// Joins queries for which `join` finds an equivalent one, by field. Changes nothing if it finds
/// none for two queries of the same field.
fn merge(
    queries: &[EsQuery],
    field: impl Fn(&EsQuery) -> Option<&str>,
    join: impl Fn(&EsQuery, &EsQuery) -> Option<EsQuery>,
) -> Vec<EsQuery> {
    let mut merged: Vec<EsQuery> = Vec::with_capacity(queries.len());
    let mut by_field = BTreeMap::new();
    for query in queries {
        if let Some(field) = field(query) {
            match by_field.entry(field) {
                Entry::Vacant(entry) => {
                    entry.insert(merged.len());
                }
                Entry::Occupied(entry) => {
                    let other = &mut merged[*entry.get()];
                    let Some(joined) = join(other, query) else {
                        return queries.to_vec();
                    };
                    *other = joined;
                    continue;
                }
            }
        }
        merged.push(query.clone());
    }
    merged
}

fn merge_ranges(queries: &[EsQuery]) -> Vec<EsQuery> {
    merge(
        queries,
        |query| match query {
            EsQuery::Range(range) => Some(&range.field),
            _ => None,
        },
        |a, b| match (a, b) {
            (EsQuery::Range(a), EsQuery::Range(b)) => Some(a.intersect(b)?.into()),
            _ => None,
        },
    )
}

fn merge_terms(queries: &[EsQuery]) -> Vec<EsQuery> {
    fn terms(query: &EsQuery) -> Option<(&str, &[Value])> {
        match query {
            EsQuery::Term(field, value) => Some((field, std::slice::from_ref(value))),
            EsQuery::Terms(field, values) => Some((field, values)),
            _ => None,
        }
    }
    merge(
        queries,
        |query| terms(query).map(|(field, _)| field),
        |a, b| {
            let ((field, a), (_, b)) = (terms(a)?, terms(b)?);
            Some(EsQuery::Terms(field.to_owned(), [a, b].concat()))
        },
    )
}

/// Builds conditions on the documents of the visibility index.
#[derive(Clone, Copy, Debug)]
pub struct EsQueryConverter;

impl EsQueryConverter {
    fn combine(
        left: EsQuery,
        right: EsQuery,
        reusable: impl Fn(&BoolQuery) -> bool,
        extend: impl Fn(&mut BoolQuery, EsQuery),
    ) -> EsQuery {
        let (mut target, others) = match (left, right) {
            (EsQuery::Bool(left), right) if reusable(&left) => (left, vec![right]),
            (left, EsQuery::Bool(right)) if reusable(&right) => (right, vec![left]),
            (left, right) => (BoolQuery::default(), vec![left, right]),
        };
        for other in others {
            extend(&mut target, other);
        }
        target.into()
    }
}

impl StoreQueryConverter for EsQueryConverter {
    type Expr = EsQuery;

    fn format_datetime(&self, time: DateTime<Utc>) -> String {
        time::to_rfc3339_nano(time)
    }

    fn paren(&self, expr: EsQuery) -> EsQuery {
        expr
    }

    fn not(&self, expr: EsQuery) -> EsQuery {
        match expr {
            EsQuery::Bool(query) if !query.should.is_empty() => BoolQuery {
                must_not: query.should,
                ..BoolQuery::default()
            }
            .into(),
            other => other.not(),
        }
    }

    fn and(&self, left: EsQuery, right: EsQuery) -> EsQuery {
        let reusable = |query: &BoolQuery| query.filter.len() + query.must_not.len() > 0;
        Self::combine(left, right, reusable, |target, other| match other {
            EsQuery::Bool(mut other) if reusable(&other) => {
                target.filter.append(&mut other.filter);
                target.must_not.append(&mut other.must_not);
            }
            other => target.filter.push(other),
        })
    }

    fn or(&self, left: EsQuery, right: EsQuery) -> EsQuery {
        let reusable = |query: &BoolQuery| !query.should.is_empty();
        Self::combine(left, right, reusable, |target, other| match other {
            EsQuery::Bool(mut other) if reusable(&other) => {
                target.should.append(&mut other.should);
            }
            other => target.should.push(other),
        })
    }

    fn comparison(&self, operator: &str, column: &SaColumn, value: &Value) -> Result<EsQuery> {
        let field = column.field_name.clone();
        let range = |lower, upper| {
            EsQuery::Range(RangeQuery {
                field: field.clone(),
                lower,
                upper,
            })
        };
        Ok(match (operator, value) {
            (">" | ">=", _) => range(Some((value.clone(), operator == ">=")), None),
            ("<" | "<=", _) => range(None, Some((value.clone(), operator == "<="))),
            ("=", _) => EsQuery::Term(field, value.clone()),
            ("!=", _) => EsQuery::Term(field, value.clone()).not(),
            ("in", Value::Tuple(values)) => EsQuery::Terms(field, values.clone()),
            ("not in", Value::Tuple(values)) => EsQuery::Terms(field, values.clone()).not(),
            _ => {
                return Err(Error::operator_not_supported(
                    &column.alias,
                    column.value_type,
                    operator,
                ));
            }
        })
    }

    fn keyword_comparison(
        &self,
        operator: &str,
        column: &SaColumn,
        value: &Value,
    ) -> Result<EsQuery> {
        if !matches!(operator, "starts_with" | "not starts_with") {
            return self.comparison(operator, column, value);
        }
        let Value::String(prefix) = value else {
            return Err(Error::invalid(format_args!(
                "right-hand side of operator '{}' must be a string",
                operator.to_uppercase()
            )));
        };
        let query = EsQuery::Prefix(column.field_name.clone(), prefix.clone());
        Ok(match operator {
            "starts_with" => query,
            _ => query.not(),
        })
    }

    fn keyword_list_comparison(
        &self,
        operator: &str,
        column: &SaColumn,
        value: &Value,
    ) -> Result<EsQuery> {
        self.keyword_comparison(operator, column, value)
    }

    fn text_comparison(&self, operator: &str, column: &SaColumn, value: &Value) -> Result<EsQuery> {
        let query = EsQuery::Match(column.field_name.clone(), value.clone());
        match operator {
            "=" => Ok(query),
            "!=" => Ok(query.not()),
            _ => Err(Error::operator_not_supported(
                &column.alias,
                column.value_type,
                operator,
            )),
        }
    }

    fn range(
        &self,
        operator: &str,
        column: &SaColumn,
        from: &Value,
        to: &Value,
    ) -> Result<EsQuery> {
        let query = EsQuery::from(RangeQuery {
            field: column.field_name.clone(),
            lower: Some((from.clone(), true)),
            upper: Some((to.clone(), true)),
        });
        Ok(match operator {
            "between" => query,
            _ => query.not(),
        })
    }

    fn is(&self, operator: &str, column: &SaColumn) -> Result<EsQuery> {
        let query = EsQuery::Exists(column.field_name.clone());
        Ok(match operator {
            "is null" => query.not(),
            _ => query,
        })
    }
}

#[cfg(test)]
mod tests {
    use temporal_proto::temporal::api::enums::v1::IndexedValueType;

    use super::*;

    const C: EsQueryConverter = EsQueryConverter;

    fn column(name: &str) -> SaColumn {
        SaColumn::new(
            format!("AliasFor{name}"),
            name,
            IndexedValueType::Keyword,
        )
    }

    fn compare_to(field: &str, operator: &str, value: impl Into<Value>) -> EsQuery {
        C.keyword_comparison(operator, &column(field), &value.into())
            .unwrap()
    }

    impl From<i64> for Value {
        fn from(value: i64) -> Self {
            Self::Int(value)
        }
    }

    impl From<&str> for Value {
        fn from(value: &str) -> Self {
            Self::String(value.to_owned())
        }
    }

    fn tuple(values: &[&str]) -> Value {
        Value::Tuple(values.iter().map(|&value| value.into()).collect())
    }

    #[test]
    fn writes_comparisons() {
        for (operator, value, expected) in [
            ("=", "a".into(), json!({"term": {"f": "a"}})),
            (
                "!=",
                1.into(),
                json!({"bool": {"must_not": [{"term": {"f": 1}}]}}),
            ),
            (">", 1.into(), json!({"range": {"f": {"gt": 1}}})),
            (">=", 1.into(), json!({"range": {"f": {"gte": 1}}})),
            ("<", 1.into(), json!({"range": {"f": {"lt": 1}}})),
            ("<=", 1.into(), json!({"range": {"f": {"lte": 1}}})),
            (
                "in",
                tuple(&["a", "b"]),
                json!({"terms": {"f": ["a", "b"]}}),
            ),
            (
                "not in",
                tuple(&["a"]),
                json!({"bool": {"must_not": [{"terms": {"f": ["a"]}}]}}),
            ),
            ("starts_with", "a".into(), json!({"prefix": {"f": "a"}})),
            (
                "not starts_with",
                "a".into(),
                json!({"bool": {"must_not": [{"prefix": {"f": "a"}}]}}),
            ),
        ] {
            assert_eq!(compare_to("f", operator, value).to_json(), expected);
        }
        let f = column("f");
        assert_eq!(
            C.text_comparison("=", &f, &"a b".into()).unwrap().to_json(),
            json!({"match": {"f": {"query": "a b"}}})
        );
        assert_eq!(
            C.is("is null", &f).unwrap().to_json(),
            json!({"bool": {"must_not": [{"exists": {"field": "f"}}]}})
        );
        assert_eq!(
            C.range("between", &f, &1.into(), &2.into())
                .unwrap()
                .to_json(),
            json!({"range": {"f": {"gte": 1, "lte": 2}}})
        );
        for (operator, value) in [("starts_with", 1.into()), ("like", Value::from("a"))] {
            assert!(C.keyword_comparison(operator, &f, &value).is_err());
        }
        assert!(C.text_comparison(">", &f, &"a".into()).is_err());
    }

    #[test]
    fn combines_conditions_without_nesting() {
        let [a, b, c, d] = ["a", "b", "c", "d"].map(|field| compare_to(field, "=", 1));
        let json = |field: &str| json!({"term": object(field, 1.into())});

        let and = C.and(C.and(a.clone(), b.clone()), C.not(c.clone()));
        assert_eq!(
            and.to_json(),
            json!({"bool": {"filter": [json("a"), json("b")], "must_not": [json("c")]}})
        );
        let or = C.or(a.clone(), C.or(b.clone(), c.clone()));
        assert_eq!(
            or.to_json(),
            json!({"bool": {
                "should": [json("b"), json("c"), json("a")],
                "minimum_should_match": "1",
            }})
        );
        assert_eq!(
            C.not(or.clone()).to_json(),
            json!({"bool": {"must_not": [json("b"), json("c"), json("a")]}})
        );
        assert_eq!(
            C.and(or.clone(), d.clone()).to_json(),
            json!({"bool": {"filter": [or.to_json(), json("d")]}})
        );
        assert_eq!(
            C.or(and.clone(), d).to_json(),
            json!({"bool": {
                "should": [and.to_json(), json("d")],
                "minimum_should_match": "1",
            }})
        );
    }

    #[test]
    fn merges_terms_and_ranges_of_one_field() {
        let or = C.or(
            C.or(compare_to("f", "=", "a"), compare_to("g", "=", "b")),
            compare_to("f", "in", tuple(&["c", "d"])),
        );
        assert_eq!(
            or.to_json(),
            json!({"bool": {
                "should": [{"terms": {"f": ["a", "c", "d"]}}, {"term": {"g": "b"}}],
                "minimum_should_match": "1",
            }})
        );
        // A single alternative is a condition like any other.
        let or = C.or(compare_to("f", "=", "a"), compare_to("f", "=", "b"));
        assert_eq!(
            or.to_json(),
            json!({"bool": {"filter": [{"terms": {"f": ["a", "b"]}}]}})
        );

        type Side<'a> = (&'a str, Value);
        let cases: [(Side<'_>, Side<'_>, Json); 7] = [
            ((">", 1.into()), ("<", 5.into()), json!({"gt": 1, "lt": 5})),
            ((">", 1.into()), (">=", 3.into()), json!({"gte": 3})),
            ((">=", 3.into()), (">", 3.into()), json!({"gt": 3})),
            (("<=", 3.into()), ("<", 3.into()), json!({"lt": 3})),
            (("<", 3.into()), ("<=", 5.into()), json!({"lt": 3})),
            (
                (">", 1.into()),
                (">", Value::Float(1.5)),
                json!({"gt": 1.5}),
            ),
            // The second is later, although its text is smaller.
            (
                (">", "2024-01-01T01:00:00+01:00".into()),
                (">", "2024-01-01T00:30:00Z".into()),
                json!({"gt": "2024-01-01T00:30:00Z"}),
            ),
        ];
        for (a, b, expected) in cases {
            let and = C.and(compare_to("f", a.0, a.1), compare_to("f", b.0, b.1));
            assert_eq!(
                and.to_json(),
                json!({"bool": {"filter": [{"range": {"f": expected}}]}})
            );
        }
        // Not comparable, so both stay.
        let and = C.and(compare_to("f", ">", 1), compare_to("f", ">", "a"));
        assert_eq!(
            and.to_json(),
            json!({"bool": {"filter": [
                {"range": {"f": {"gt": 1}}},
                {"range": {"f": {"gt": "a"}}},
            ]}})
        );
    }
}
