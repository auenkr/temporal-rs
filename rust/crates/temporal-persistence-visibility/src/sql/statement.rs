use temporal_persistence::sql::db::{Dialect, Value, args};
use temporal_searchattribute::sadefs;

use super::{PageToken, SqlExpr, SqlQueryConverter};
use crate::query::QueryParams;

/// The columns of `executions_visibility`. The version is last because MySQL assigns columns in
/// this order, and every assignment compares the version.
pub const FIELDS: [&str; 21] = [
    "namespace_id",
    "run_id",
    "workflow_type_name",
    "workflow_id",
    "start_time",
    "execution_time",
    "status",
    "close_time",
    "history_length",
    "history_size_bytes",
    "execution_duration",
    "state_transition_count",
    "memo",
    "encoding",
    "task_queue",
    "search_attributes",
    "parent_workflow_id",
    "parent_run_id",
    "root_workflow_id",
    "root_run_id",
    "_version",
];

/// Selects [`FIELDS`] of the page after `token`.
pub fn select_statement(
    converter: &SqlQueryConverter,
    params: &QueryParams<SqlExpr>,
    page_size: i32,
    token: Option<&PageToken>,
) -> (String, Vec<Value>) {
    let dialect = converter.dialect();
    let close = converter.close_time();
    let mut conditions = Vec::new();
    let mut args = Vec::new();
    if let Some(filter) = &params.filter {
        conditions.push(format!("({filter})"));
    }
    if let Some(token) = token {
        conditions.push(format!(
            "(({close} = ? AND start_time = ? AND run_id > ?) \
             OR ({close} = ? AND start_time < ?) OR {close} < ?)"
        ));
        args.extend(args![
            token.close_time,
            token.start_time,
            &token.run_id,
            token.close_time,
            token.start_time,
            token.close_time,
        ]);
    }
    args.push(page_size.into());

    let fields = match dialect {
        Dialect::MySql => FIELDS.map(|field| format!("ev.{field}")).join(", "),
        Dialect::Postgres | Dialect::Sqlite => FIELDS.join(", "),
    };
    let where_ = match conditions.is_empty() {
        true => String::new(),
        false => format!(" WHERE {}", conditions.join(" AND ")),
    };
    let sql = format!(
        "SELECT {fields} FROM {}{where_} ORDER BY {close} DESC, start_time DESC, run_id LIMIT ?",
        tables(dialect)
    );
    (sql, args)
}

/// Selects the columns of `GROUP BY` and the count.
pub fn count_statement(converter: &SqlQueryConverter, params: &QueryParams<SqlExpr>) -> String {
    let group_by: Vec<&str> = params.group_by.iter().map(|c| c.sql_name()).collect();
    let group_by = group_by.join(", ");
    let mut sql = String::from("SELECT ");
    if !group_by.is_empty() {
        sql += &format!("{group_by}, ");
    }
    sql += &format!("COUNT(*) FROM {}", tables(converter.dialect()));
    if let Some(filter) = &params.filter {
        sql += &format!(" WHERE {filter}");
    }
    if !group_by.is_empty() {
        sql += &format!(" GROUP BY {group_by}");
    }
    sql
}

fn tables(dialect: Dialect) -> String {
    match dialect {
        Dialect::MySql => {
            let (namespace_id, run_id) = (
                sadefs::sql_column(sadefs::NAMESPACE_ID),
                sadefs::sql_column(sadefs::RUN_ID),
            );
            format!(
                "executions_visibility ev \
                 LEFT JOIN custom_search_attributes USING ({namespace_id}, {run_id}) \
                 LEFT JOIN chasm_search_attributes USING ({namespace_id}, {run_id})"
            )
        }
        Dialect::Postgres | Dialect::Sqlite => "executions_visibility".to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::query::{SaColumn, StoreQueryConverter};
    use temporal_proto::temporal::api::enums::v1::IndexedValueType;

    fn params(converter: &SqlQueryConverter, group_by: bool) -> QueryParams<SqlExpr> {
        let namespace_id = crate::query::Value::String("ns".into());
        QueryParams {
            filter: converter
                .comparison("=", &SaColumn::namespace_id(), &namespace_id)
                .ok(),
            group_by: group_by
                .then(|| {
                    SaColumn::new(
                        sadefs::EXECUTION_STATUS,
                        sadefs::EXECUTION_STATUS,
                        IndexedValueType::Keyword,
                    )
                })
                .into_iter()
                .collect(),
            order_by: Vec::new(),
        }
    }

    #[test]
    fn selects_pages() {
        let converter = SqlQueryConverter::new(Dialect::Postgres);
        let params = params(&converter, false);
        let (sql, args) = select_statement(&converter, &params, 10, None);
        let close = "coalesce(close_time, '9999-12-31 23:59:59')";
        assert_eq!(
            sql,
            format!(
                "SELECT {} FROM executions_visibility WHERE (namespace_id = 'ns') \
                 ORDER BY {close} DESC, start_time DESC, run_id LIMIT ?",
                FIELDS.join(", ")
            )
        );
        assert_eq!(args.len(), 1);

        let (sql, args) =
            select_statement(&converter, &params, 10, Some(&PageToken::default()));
        assert!(sql.contains(&format!(
            " WHERE (namespace_id = 'ns') AND (({close} = ? AND start_time = ? AND run_id > ?) \
             OR ({close} = ? AND start_time < ?) OR {close} < ?) ORDER BY "
        )));
        assert_eq!(args.len(), 7);
    }

    #[test]
    fn counts_groups() {
        let converter = SqlQueryConverter::new(Dialect::Sqlite);
        assert_eq!(
            count_statement(&converter, &params(&converter, false)),
            "SELECT COUNT(*) FROM executions_visibility WHERE namespace_id = 'ns'"
        );
        let converter = SqlQueryConverter::new(Dialect::MySql);
        assert_eq!(
            count_statement(&converter, &params(&converter, true)),
            "SELECT status, COUNT(*) FROM executions_visibility ev \
             LEFT JOIN custom_search_attributes USING (namespace_id, run_id) \
             LEFT JOIN chasm_search_attributes USING (namespace_id, run_id) \
             WHERE namespace_id = 'ns' GROUP BY status"
        );
    }
}
