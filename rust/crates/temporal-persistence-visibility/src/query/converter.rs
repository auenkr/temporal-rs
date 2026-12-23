use std::sync::Arc;

use chrono::{DateTime, TimeDelta, Utc};
use temporal_common::{
    enums::GoEnum,
    go::strconv,
    metrics::{CounterDef, Handler, Unit, tags},
};
use temporal_proto::temporal::api::enums::v1::{IndexedValueType, WorkflowExecutionStatus};
use temporal_searchattribute::{Mapper, NameTypeMap, decode_value, encode_keyword, sadefs};
use temporal_sqlparser::{Expr, FuncExpr, Literal, Order, Select};

use super::{
    ChasmMapper, SaColumn, UNSPECIFIED_ARCHETYPE_ID, Value,
    error::{Error, MALFORMED_QUERY, Result},
    parse_duration, resolve_alias,
};

/// Builds the expressions of a store. Operators are written as in [`Expr`], and only those that
/// the type of the column supports are passed.
pub trait StoreQueryConverter {
    type Expr;

    /// The text that the store compares with a datetime column.
    fn format_datetime(&self, time: DateTime<Utc>) -> String;

    fn paren(&self, expr: Self::Expr) -> Self::Expr;
    fn not(&self, expr: Self::Expr) -> Self::Expr;
    fn and(&self, left: Self::Expr, right: Self::Expr) -> Self::Expr;
    fn or(&self, left: Self::Expr, right: Self::Expr) -> Self::Expr;

    fn comparison(&self, operator: &str, column: &SaColumn, value: &Value) -> Result<Self::Expr>;
    fn keyword_comparison(
        &self,
        operator: &str,
        column: &SaColumn,
        value: &Value,
    ) -> Result<Self::Expr>;
    fn keyword_list_comparison(
        &self,
        operator: &str,
        column: &SaColumn,
        value: &Value,
    ) -> Result<Self::Expr>;
    fn text_comparison(
        &self,
        operator: &str,
        column: &SaColumn,
        value: &Value,
    ) -> Result<Self::Expr>;
    /// `between` and `not between`.
    fn range(
        &self,
        operator: &str,
        column: &SaColumn,
        from: &Value,
        to: &Value,
    ) -> Result<Self::Expr>;
    /// `is null` and `is not null`.
    fn is(&self, operator: &str, column: &SaColumn) -> Result<Self::Expr>;
}

/// Sees every search attribute in a query and can change its field.
pub trait SearchAttributeInterceptor: Send {
    fn intercept(&mut self, column: &mut SaColumn) -> Result<()>;
}

#[derive(Clone, Copy, Debug, Default)]
pub struct NoopInterceptor;

impl SearchAttributeInterceptor for NoopInterceptor {
    fn intercept(&mut self, _: &mut SaColumn) -> Result<()> {
        Ok(())
    }
}

/// A converted query.
#[derive(Clone, Debug, PartialEq)]
pub struct QueryParams<E> {
    /// `None` matches everything.
    pub filter: Option<E>,
    /// At most one.
    pub group_by: Vec<SaColumn>,
    /// The columns, and whether they are sorted in descending order.
    pub order_by: Vec<(SaColumn, bool)>,
}

const GROUP_BY_FIELDS: [&str; 2] = [
    sadefs::EXECUTION_STATUS,
    sadefs::TEMPORAL_NAMESPACE_DIVISION,
];
const GROUP_BY_PREFIX: &str = "TemporalLowCardinalityKeyword";

const COMPARISON_OPERATORS: [&str; 8] = ["=", "!=", "<", ">", "<=", ">=", "in", "not in"];
const PREFIX_OPERATORS: [&str; 2] = ["starts_with", "not starts_with"];
const KEYWORD_LIST_OPERATORS: [&str; 4] = ["=", "!=", "in", "not in"];
const TEXT_OPERATORS: [&str; 2] = ["=", "!="];

const FIELD_NAME_FILTER_ACCEPTED: CounterDef =
    CounterDef::new("visibility_field_name_filter_accepted", "", Unit::None);

pub fn is_group_by_field_allowed(field: &str) -> bool {
    GROUP_BY_FIELDS.contains(&field) || field.starts_with(GROUP_BY_PREFIX)
}

/// Converts one query for a store. The state is about that query, so every query needs a new one.
pub struct QueryConverter<'a, S> {
    store: &'a S,
    interceptor: Box<dyn SearchAttributeInterceptor + 'a>,
    namespace: String,
    types: NameTypeMap,
    mapper: Option<Arc<dyn Mapper>>,
    chasm_mapper: Option<Arc<dyn ChasmMapper>>,
    archetype_id: u32,
    /// What `NOW()` means.
    query_time: DateTime<Utc>,
    default_division: bool,
    seen_division: bool,
    seen_field_name: bool,
    metrics: Handler,
}

impl<'a, S: StoreQueryConverter> QueryConverter<'a, S> {
    /// Without a mapper, custom search attributes are found by field name only.
    pub fn new(
        store: &'a S,
        namespace: &str,
        types: NameTypeMap,
        mapper: Option<Arc<dyn Mapper>>,
        metrics: &Handler,
    ) -> Self {
        Self {
            store,
            interceptor: Box::new(NoopInterceptor),
            namespace: namespace.to_owned(),
            types,
            mapper,
            chasm_mapper: None,
            archetype_id: UNSPECIFIED_ARCHETYPE_ID,
            query_time: Utc::now(),
            default_division: true,
            seen_division: false,
            seen_field_name: false,
            metrics: metrics.with_tags(&[tags::namespace(namespace)]),
        }
    }

    pub fn with_interceptor(
        mut self,
        interceptor: impl SearchAttributeInterceptor + 'a,
    ) -> Self {
        self.interceptor = Box::new(interceptor);
        self
    }

    pub fn with_query_time(mut self, time: DateTime<Utc>) -> Self {
        self.query_time = time;
        self
    }

    pub fn with_chasm_mapper(mut self, mapper: Option<Arc<dyn ChasmMapper>>) -> Self {
        self.chasm_mapper = mapper;
        self
    }

    pub fn with_archetype_id(mut self, id: u32) -> Self {
        self.archetype_id = id;
        self
    }

    /// Matches all namespace divisions if the query does not mention them.
    pub fn without_default_division(mut self) -> Self {
        self.default_division = false;
        self
    }

    /// Whether the query filters or groups by namespace division.
    pub fn seen_namespace_division(&self) -> bool {
        self.seen_division
    }

    pub fn convert(&mut self, query: &str) -> Result<QueryParams<S::Expr>> {
        let mut params = self.convert_select(parse(query)?)?;

        if self.seen_field_name {
            tracing::warn!(
                wf_namespace = %self.namespace,
                query,
                "Visibility query contains a filter on a field name"
            );
            FIELD_NAME_FILTER_ACCEPTED.with(&self.metrics).record(1);
        }

        if !self.seen_division && self.default_division {
            let mut column = SaColumn::namespace_division();
            self.interceptor.intercept(&mut column)?;
            let division = if self.archetype_id == UNSPECIFIED_ARCHETYPE_ID {
                self.store.is("is null", &column)?
            } else {
                let id = Value::String(self.archetype_id.to_string());
                self.store.comparison("=", &column, &id)?
            };
            params.filter = Some(match params.filter {
                Some(filter) => self.store.and(division, filter),
                None => division,
            });
        }
        Ok(params)
    }

    fn convert_select(&mut self, select: Select) -> Result<QueryParams<S::Expr>> {
        if select.limit.is_some() {
            return Err(Error::not_supported("'LIMIT' clause"));
        }
        let filter = match &select.filter {
            Some(filter) => Some(self.condition(filter)?),
            None => None,
        };

        if select.group_by.len() > 1 {
            return Err(Error::not_supported(
                "'GROUP BY' clause supports only a single field",
            ));
        }
        let mut group_by = Vec::new();
        for expr in &select.group_by {
            let column = self.column(expr)?;
            if !is_group_by_field_allowed(&column.field_name) {
                return Err(Error::not_supported(format_args!(
                    "'GROUP BY' clause is not supported for search attribute {}",
                    column.alias
                )));
            }
            group_by.push(column);
        }

        let mut order_by = Vec::new();
        for Order { expr, descending } in &select.order_by {
            let column = self.column(expr)?;
            if column.value_type == IndexedValueType::Text {
                return Err(Error::not_supported(format_args!(
                    "unable to sort by search attribute type {}",
                    column.value_type.go_name()
                )));
            }
            order_by.push((column, *descending));
        }

        Ok(QueryParams {
            filter,
            group_by,
            order_by,
        })
    }

    /// The parser limits the depth of the tree.
    fn condition(&mut self, expr: &Expr) -> Result<S::Expr> {
        match expr {
            Expr::Paren(expr) => Ok(self.store.paren(self.condition(expr)?)),
            Expr::Not(expr) => Ok(self.store.not(self.condition(expr)?)),
            Expr::And(left, right) => {
                let left = self.condition(left)?;
                Ok(self.store.and(left, self.condition(right)?))
            }
            Expr::Or(left, right) => {
                let left = self.condition(left)?;
                Ok(self.store.or(left, self.condition(right)?))
            }
            Expr::Comparison {
                left,
                operator,
                right,
                ..
            } => self.comparison(left, operator, right),
            Expr::Range {
                left,
                operator,
                from,
                to,
            } => self.range(left, operator, from, to),
            Expr::Is { expr, operator } => {
                let column = self.column(expr)?;
                if !matches!(*operator, "is null" | "is not null") {
                    return Err(Error::invalid(
                        "'IS' operator can only be used as 'IS NULL' or 'IS NOT NULL'",
                    ));
                }
                self.store.is(operator, &column)
            }
            Expr::Func(_) => Err(Error::not_supported("function expression")),
            Expr::Column(_) => Err(Error::invalid("incomplete expression")),
            other => Err(Error::not_supported(format_args!(
                "expression of type {}",
                go_type(other)
            ))),
        }
    }

    fn comparison(&mut self, left: &Expr, operator: &str, right: &Expr) -> Result<S::Expr> {
        let column = self.column(left)?;
        let value = self.value(right, &column)?;
        let supported = match column.value_type {
            IndexedValueType::Keyword => {
                COMPARISON_OPERATORS.contains(&operator) || PREFIX_OPERATORS.contains(&operator)
            }
            IndexedValueType::KeywordList => KEYWORD_LIST_OPERATORS.contains(&operator),
            IndexedValueType::Text => TEXT_OPERATORS.contains(&operator),
            _ => COMPARISON_OPERATORS.contains(&operator),
        };
        if !supported {
            return Err(Error::operator_not_supported(
                &column.alias,
                column.value_type,
                operator,
            ));
        }
        match column.value_type {
            IndexedValueType::Keyword => self.store.keyword_comparison(operator, &column, &value),
            IndexedValueType::KeywordList => {
                self.store
                    .keyword_list_comparison(operator, &column, &value)
            }
            IndexedValueType::Text => self.store.text_comparison(operator, &column, &value),
            _ => self.store.comparison(operator, &column, &value),
        }
    }

    fn range(&mut self, left: &Expr, operator: &str, from: &Expr, to: &Expr) -> Result<S::Expr> {
        let column = self.column(left)?;
        if !matches!(
            column.value_type,
            IndexedValueType::Datetime
                | IndexedValueType::Double
                | IndexedValueType::Int
                | IndexedValueType::Keyword
        ) {
            return Err(Error::invalid(format_args!(
                "cannot do range condition on search attribute '{}' of type {}",
                column.alias,
                column.value_type.go_name()
            )));
        }
        let from = self.value(from, &column)?;
        let to = self.value(to, &column)?;
        self.store.range(operator, &column, &from, &to)
    }

    fn column(&mut self, expr: &Expr) -> Result<SaColumn> {
        let Expr::Column(name) = expr else {
            return Err(Error::invalid(format_args!(
                "must be a column name but was {}",
                go_type(expr)
            )));
        };
        let alias = name.to_string().replace('`', "");
        let (field_name, value_type) = resolve_alias(
            &alias,
            &self.namespace,
            self.mapper.as_deref(),
            &self.types,
            self.chasm_mapper.as_deref(),
            self.archetype_id,
        )?;
        let mut column = SaColumn::new(alias, field_name, value_type);
        self.seen_field_name |= self.is_field_name(&column);
        self.seen_division |= column.field_name == sadefs::TEMPORAL_NAMESPACE_DIVISION;
        self.interceptor.intercept(&mut column)?;
        Ok(column)
    }

    /// Whether the query uses a field such as `Keyword01` directly instead of its alias. An alias
    /// can have the name of its field.
    fn is_field_name(&self, column: &SaColumn) -> bool {
        let alias = &column.alias;
        if let Some(chasm) = &self.chasm_mapper
            && chasm.type_map().contains_key(alias)
            && !sadefs::is_system(alias)
        {
            return true;
        }
        if *alias != column.field_name || !sadefs::is_preallocated_field(alias, column.value_type) {
            return false;
        }
        match &self.mapper {
            Some(mapper) => mapper.field_name(alias, &self.namespace).ok().as_ref() != Some(alias),
            None => true,
        }
    }

    fn value(&self, expr: &Expr, column: &SaColumn) -> Result<Value> {
        let datetime = column.value_type == IndexedValueType::Datetime;
        match expr {
            Expr::Literal(literal) => self.literal(literal, column),
            Expr::Bool(v) => self.check_type(Value::Bool(*v), column),
            Expr::Tuple(items) => items
                .iter()
                .map(|item| self.value(item, column))
                .collect::<Result<_>>()
                .map(Value::Tuple),
            Expr::Unary { operator, expr: of } => self.signed(expr, operator, of, column),
            Expr::GroupConcat { .. } => Err(Error::not_supported("'group_concat'")),
            Expr::Func(_) if !datetime => Err(Error::not_supported(
                "function calls are only supported with Datetime search attributes",
            )),
            Expr::Binary { .. } if !datetime => Err(Error::not_supported(
                "binary operators are only supported with Datetime search attributes",
            )),
            Expr::Func(func) => {
                let time = self.now(func)?;
                Ok(Value::String(self.store.format_datetime(time)))
            }
            Expr::Binary {
                left,
                operator,
                right,
            } => {
                let time = self.shifted_now(expr, left, operator, right)?;
                Ok(Value::String(self.store.format_datetime(time)))
            }
            Expr::Column(_) => Err(Error::not_supported(format_args!(
                "column name on the right side of comparison expression (did you forget to quote \
                 {}?)",
                quoted(expr)
            ))),
            other => Err(Error::invalid(format_args!(
                "unexpected value type {}",
                go_type(other)
            ))),
        }
    }

    fn signed(&self, all: &Expr, operator: &str, expr: &Expr, column: &SaColumn) -> Result<Value> {
        if !matches!(operator, "+" | "-") {
            return Err(Error::not_supported(format_args!(
                "unary operator {}",
                strconv::quote(operator)
            )));
        }
        let literal = match expr {
            Expr::Literal(literal) if !matches!(literal, Literal::Str(_)) => literal,
            _ => {
                return Err(Error::invalid(format_args!(
                    "unary operator not supported in {}",
                    quoted(all)
                )));
            }
        };
        let negative = operator == "-";
        match self.literal(literal, column)? {
            Value::Int(v) if negative => Ok(Value::Int(v.wrapping_neg())),
            Value::Float(v) if negative => Ok(Value::Float(-v)),
            v @ (Value::Int(_) | Value::Float(_)) => Ok(v),
            _ => Err(Error::invalid(format_args!(
                "unary expression {}",
                quoted(all)
            ))),
        }
    }

    /// `NOW()`
    fn now(&self, func: &FuncExpr) -> Result<DateTime<Utc>> {
        if !func.qualifier.is_empty()
            || !func.name.eq_ignore_ascii_case("now")
            || !func.exprs.is_empty()
        {
            return Err(Error::not_supported(format_args!(
                "function {}",
                strconv::quote(&func.to_string())
            )));
        }
        Ok(self.query_time)
    }

    /// `NOW() + '5h'` and `NOW() - 300000000000`.
    fn shifted_now(
        &self,
        all: &Expr,
        left: &Expr,
        operator: &str,
        right: &Expr,
    ) -> Result<DateTime<Utc>> {
        let Expr::Func(func) = left else {
            return Err(Error::not_supported(format_args!(
                "expression {}, only NOW() and NOW() +/- 'duration' are supported",
                quoted(all)
            )));
        };
        let now = self.now(func)?;
        if !matches!(operator, "+" | "-") {
            return Err(Error::not_supported(format_args!(
                "operator {} in {}, only + and - are supported",
                strconv::quote(operator),
                quoted(all)
            )));
        }
        let Expr::Literal(Literal::Str(text) | Literal::Int(text)) = right else {
            return Err(Error::invalid(format_args!(
                "duration offset in {} must be a quoted string or integer nanoseconds, e.g. \
                 NOW() - '5h' or NOW() - 300000000000",
                quoted(all)
            )));
        };
        let invalid = |e: &dyn std::fmt::Display| {
            Error::invalid(format_args!("invalid duration in {}: {e}", quoted(all)))
        };
        let nanos = parse_duration(text).map_err(|e| invalid(&e))?.0;
        let nanos = if operator == "-" {
            nanos.wrapping_neg()
        } else {
            nanos
        };
        now.checked_add_signed(TimeDelta::nanoseconds(nanos))
            .ok_or_else(|| invalid(&"out of range"))
    }

    fn literal(&self, literal: &Literal, column: &SaColumn) -> Result<Value> {
        let value = literal_value(literal).ok_or_else(|| {
            let shown = strconv::quote(&literal.to_string());
            Error::invalid(format_args!("unable to parse value {shown}"))
        })?;
        match column.field_name.as_str() {
            sadefs::EXECUTION_STATUS => execution_status(value).map(Value::String),
            sadefs::EXECUTION_DURATION => execution_duration(&value).map(Value::Int),
            _ => self.check_type(value, column),
        }
    }

    fn check_type(&self, value: Value, column: &SaColumn) -> Result<Value> {
        use IndexedValueType as Type;
        match (column.value_type, value) {
            (Type::Int | Type::Double, v @ (Value::Int(_) | Value::Float(_)))
            | (Type::Bool, v @ Value::Bool(_))
            | (Type::Keyword | Type::KeywordList, v @ Value::String(_)) => Ok(v),
            (Type::Datetime, Value::Int(nanos)) => Ok(Value::String(
                self.store
                    .format_datetime(DateTime::from_timestamp_nanos(nanos)),
            )),
            (Type::Datetime, Value::String(text)) => match datetime(&text) {
                Some(time) => Ok(Value::String(self.store.format_datetime(time))),
                None => Err(Error::invalid(format_args!(
                    "unable to parse datetime '{text}'"
                ))),
            },
            (Type::Text, Value::String(text)) if text.trim().is_empty() => {
                Err(Error::invalid(format_args!(
                    "no tokens found filtering on Text type search attribute {}",
                    column.alias
                )))
            }
            (Type::Text, v @ Value::String(_)) => Ok(v),
            (Type::Unspecified, _) => Err(Error::invalid(format_args!(
                "unknown search attribute type {} for {}",
                column.value_type.go_name(),
                column.alias
            ))),
            (value_type, value) => Err(Error::invalid(format_args!(
                "invalid value type for search attribute {} of type {}: {} (type: {})",
                column.alias,
                value_type.go_name(),
                value.go_syntax(),
                value.go_type()
            ))),
        }
    }
}

fn parse(query: &str) -> Result<Select> {
    let query = query.trim();
    let starts_with = |clause: &str| {
        query
            .get(..clause.len())
            .is_some_and(|start| start.eq_ignore_ascii_case(clause))
    };
    let where_ = if query.is_empty() || starts_with("order by") || starts_with("group by") {
        ""
    } else {
        "where "
    };
    // Error messages contain positions, so this must be the same statement as in Go.
    temporal_sqlparser::parse(&format!("select * from table1 {where_}{query}"))
        .map_err(|e| Error::Converter(format!("{MALFORMED_QUERY}: {e}")))
}

/// `sqlquery.ParseValue`
fn literal_value(literal: &Literal) -> Option<Value> {
    let text = match literal {
        // Go removes the quotes it added, and with them all quotes around the text.
        Literal::Str(text) => return Some(Value::String(text.trim_matches('\'').to_owned())),
        Literal::Int(text)
        | Literal::Float(text)
        | Literal::HexNum(text)
        | Literal::Hex(text)
        | Literal::Bit(text)
        | Literal::Arg(text) => text,
    };
    if text.is_empty() {
        return Some(Value::String(String::new()));
    }
    strconv::parse_int(text, 10)
        .map(Value::Int)
        .or_else(|| strconv::parse_float(text).map(Value::Float))
}

fn execution_status(value: Value) -> Result<String> {
    const NAME: &str = sadefs::EXECUTION_STATUS;
    match value {
        // Go cuts the number to 32 bits.
        Value::Int(v) => WorkflowExecutionStatus::try_from(v as i32)
            .map(GoEnum::go_name)
            .map_err(|_| Error::invalid(format_args!("invalid {NAME} value {v}"))),
        Value::String(v) => match WorkflowExecutionStatus::parse_go_name(&v) {
            Ok(_) => Ok(v),
            Err(_) => Err(Error::invalid(format_args!("invalid {NAME} value '{v}'"))),
        },
        other => Err(Error::invalid(format_args!(
            "unexpected value type {} for search attribute {NAME}",
            other.go_type()
        ))),
    }
}

fn execution_duration(value: &Value) -> Result<i64> {
    const NAME: &str = sadefs::EXECUTION_DURATION;
    match value {
        Value::Int(v) => Ok(*v),
        Value::String(v) => parse_duration(v).map(|d| d.0).map_err(|_| {
            Error::invalid(format_args!(
                "invalid duration value for search attribute {NAME}: {v}"
            ))
        }),
        other => Err(Error::invalid(format_args!(
            "unexpected value type {} for search attribute {NAME}",
            other.go_type()
        ))),
    }
}

/// `time.Parse(time.RFC3339Nano, text)`, for which search attributes have a port.
fn datetime(text: &str) -> Option<DateTime<Utc>> {
    match decode_value(&encode_keyword(text), IndexedValueType::Datetime, false) {
        Ok(Some(temporal_searchattribute::Value::Datetime(time))) => Some(time.to_utc()),
        _ => None,
    }
}

/// `%q` of an expression.
fn quoted(expr: &Expr) -> String {
    strconv::quote(&expr.to_string())
}

/// `%T` of an expression.
fn go_type(expr: &Expr) -> &'static str {
    match expr {
        Expr::And(..) => "*sqlparser.AndExpr",
        Expr::Or(..) => "*sqlparser.OrExpr",
        Expr::Not(_) => "*sqlparser.NotExpr",
        Expr::Paren(_) => "*sqlparser.ParenExpr",
        Expr::Comparison { .. } => "*sqlparser.ComparisonExpr",
        Expr::Range { .. } => "*sqlparser.RangeCond",
        Expr::Is { .. } => "*sqlparser.IsExpr",
        Expr::Exists(_) => "*sqlparser.ExistsExpr",
        Expr::Literal(_) => "*sqlparser.SQLVal",
        Expr::Null => "*sqlparser.NullVal",
        Expr::Bool(_) => "sqlparser.BoolVal",
        Expr::Column(_) => "*sqlparser.ColName",
        Expr::Tuple(_) => "sqlparser.ValTuple",
        Expr::Subquery(_) => "*sqlparser.Subquery",
        Expr::ListArg(_) => "sqlparser.ListArg",
        Expr::Binary { .. } => "*sqlparser.BinaryExpr",
        Expr::Unary { .. } => "*sqlparser.UnaryExpr",
        Expr::Interval { .. } => "*sqlparser.IntervalExpr",
        Expr::Collate { .. } => "*sqlparser.CollateExpr",
        Expr::Func(_) => "*sqlparser.FuncExpr",
        Expr::GroupConcat { .. } => "*sqlparser.GroupConcatExpr",
        Expr::Default(_) => "*sqlparser.Default",
    }
}
