//! Queries in lists of schedules (`service/worker/scheduler/query.go` and
//! `schedule_id_query_rewriter.go`).

use std::{collections::BTreeSet, sync::Arc};

use chrono::{DateTime, Utc};
use temporal_common::{
    error::ServiceError, go::strconv::quote, metrics::Handler,
    primitives::SCHEDULE_WORKFLOW_ID_PREFIX,
};
use temporal_persistence_visibility::query::{
    ChasmMapper, QueryConverter, Result, SaColumn, SearchAttributeInterceptor, StoreQueryConverter,
    Value,
};
use temporal_searchattribute::{Mapper, NameTypeMap, is_user_defined, sadefs};
use temporal_sqlparser::{ColName, Expr, Literal, TableName, parse};

/// Where the names in a query come from.
pub(crate) struct Names<'a> {
    pub namespace: &'a str,
    pub types: &'a NameTypeMap,
    pub mapper: Arc<dyn Mapper>,
    /// The search attributes of the CHASM scheduler.
    pub chasm: Option<Arc<dyn ChasmMapper>>,
}

/// Only for the checks of the conversion.
struct NoStore;

impl StoreQueryConverter for NoStore {
    type Expr = ();

    fn format_datetime(&self, _: DateTime<Utc>) -> String {
        String::new()
    }

    fn paren(&self, (): ()) {}
    fn not(&self, (): ()) {}
    fn and(&self, (): (), (): ()) {}
    fn or(&self, (): (), (): ()) {}

    fn comparison(&self, _: &str, _: &SaColumn, _: &Value) -> Result<()> {
        Ok(())
    }

    fn keyword_comparison(&self, _: &str, _: &SaColumn, _: &Value) -> Result<()> {
        Ok(())
    }

    fn keyword_list_comparison(&self, _: &str, _: &SaColumn, _: &Value) -> Result<()> {
        Ok(())
    }

    fn text_comparison(&self, _: &str, _: &SaColumn, _: &Value) -> Result<()> {
        Ok(())
    }

    fn range(&self, _: &str, _: &SaColumn, _: &Value, _: &Value) -> Result<()> {
        Ok(())
    }

    fn is(&self, _: &str, _: &SaColumn) -> Result<()> {
        Ok(())
    }
}

/// Collects what the user calls the search attributes.
struct Collector<'a>(&'a mut BTreeSet<String>);

impl SearchAttributeInterceptor for Collector<'_> {
    fn intercept(&mut self, column: &mut SaColumn) -> Result<()> {
        self.0.insert(column.alias.clone());
        Ok(())
    }
}

/// `getQueryFields`.
pub(crate) fn fields(
    query: &str,
    names: &Names<'_>,
    metrics: &Handler,
) -> std::result::Result<BTreeSet<String>, ServiceError> {
    let mut fields = BTreeSet::new();
    let seen_division = {
        let mut converter = QueryConverter::new(
            &NoStore,
            names.namespace,
            names.types.clone(),
            Some(names.mapper.clone()),
            metrics,
        )
        .with_chasm_mapper(names.chasm.clone())
        .with_interceptor(Collector(&mut fields));
        converter.convert(query)?;
        converter.seen_namespace_division()
    };
    if !seen_division {
        // The converter added it.
        fields.remove(sadefs::TEMPORAL_NAMESPACE_DIVISION);
    }
    Ok(fields)
}

/// `ValidateVisibilityQuery`.
pub(crate) fn validate(
    query: &str,
    names: &Names<'_>,
    metrics: &Handler,
) -> std::result::Result<(), ServiceError> {
    let fields = fields(query, names, metrics)?;
    let reserved = fields
        .iter()
        .find(|field| sadefs::is_reserved(field) && *field != sadefs::TEMPORAL_SCHEDULE_PAUSED);
    match reserved {
        Some(field) => Err(ServiceError::invalid_argument(format!(
            "invalid query filter for schedules: cannot filter on {}",
            quote(field)
        ))),
        None => Ok(()),
    }
}

/// Replaces conditions on `ScheduleId` by such on the workflow ID (`RewriteScheduleIDQuery`).
///
/// The workflows of schedules have a prefix in their ID, schedules in CHASM do not. With `chasm`,
/// the query is for both. A search attribute with this name that the user defined stays.
pub(crate) fn rewrite(query: &str, chasm: bool, names: &Names<'_>) -> String {
    // The errors of malformed queries come from the usual validation.
    let Ok(mut select) = parse(&format!("select * from table1 where {query}")) else {
        return query.to_owned();
    };
    let Some(filter) = &mut select.filter else {
        return query.to_owned();
    };
    if !rewrite_expr(filter, chasm, names) {
        return query.to_owned();
    }
    let mut result = filter.to_string();
    if !select.group_by.is_empty() {
        let columns: Vec<_> = select.group_by.iter().map(ToString::to_string).collect();
        result.push_str(" group by ");
        result.push_str(&columns.join(", "));
    }
    result
}

/// Returns whether anything changed.
fn rewrite_expr(expr: &mut Expr, chasm: bool, names: &Names<'_>) -> bool {
    let replacement = match expr {
        Expr::And(left, right) | Expr::Or(left, right) => {
            let left = rewrite_expr(left, chasm, names);
            let right = rewrite_expr(right, chasm, names);
            return left || right;
        }
        Expr::Paren(inner) | Expr::Not(inner) => return rewrite_expr(inner, chasm, names),
        Expr::Is { expr, .. } if is_schedule_id(expr, names) => {
            **expr = workflow_id();
            return true;
        }
        Expr::Comparison {
            left,
            operator,
            right,
            ..
        } if is_schedule_id(left, names) => {
            if !chasm {
                **left = workflow_id();
                add_prefix(right);
                return true;
            }
            // Go drops the escape character here.
            let compare = |right: Box<Expr>| {
                Box::new(Expr::Comparison {
                    left: Box::new(workflow_id()),
                    operator: *operator,
                    right,
                    escape: None,
                })
            };
            let mut prefixed = right.clone();
            add_prefix(&mut prefixed);
            let (workflow, chasm) = (compare(prefixed), compare(right.clone()));
            let negative = ["!=", "not in", "not starts_with"].contains(operator);
            let both = if negative {
                Expr::And(workflow, chasm)
            } else {
                Expr::Or(workflow, chasm)
            };
            Expr::Paren(Box::new(both))
        }
        _ => return false,
    };
    *expr = replacement;
    true
}

fn workflow_id() -> Expr {
    Expr::Column(ColName {
        qualifier: TableName {
            qualifier: String::new(),
            name: String::new(),
        },
        name: sadefs::WORKFLOW_ID.to_owned(),
    })
}

fn is_schedule_id(expr: &Expr, names: &Names<'_>) -> bool {
    let Expr::Column(column) = expr else {
        return false;
    };
    let alias = &column.name;
    let name = alias.strip_prefix(sadefs::RESERVED_PREFIX);
    name.unwrap_or(alias) == sadefs::SCHEDULE_ID
        && !is_user_defined(alias, &*names.mapper, names.types, names.namespace)
}

fn add_prefix(expr: &mut Expr) {
    match expr {
        Expr::Literal(Literal::Str(value)) => value.insert_str(0, SCHEDULE_WORKFLOW_ID_PREFIX),
        Expr::Tuple(values) => values.iter_mut().for_each(add_prefix),
        _ => {}
    }
}
