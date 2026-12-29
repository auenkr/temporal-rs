use temporal_persistence::sql::db::{DbError, Dialect, Value, args};
use temporal_searchattribute::sadefs;

use super::{Driver, PageToken, SqlExpr, SqlQueryConverter};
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

const EXECUTIONS: &str = "executions_visibility";
/// MySQL keeps search attributes in tables of their own as well.
const SEARCH_ATTRIBUTE_TABLES: [&str; 2] = ["custom_search_attributes", "chasm_search_attributes"];

/// Writes a new record unless there is one. The first statement takes [`FIELDS`], the others
/// `namespace_id`, `run_id`, `search_attributes` and `_version`.
pub(super) fn insert_statements(dialect: Dialect) -> Vec<(&'static str, String)> {
    statements(dialect, |table, fields| {
        let on_conflict = match dialect {
            Dialect::MySql => "ON DUPLICATE KEY UPDATE run_id = VALUES(run_id)",
            Dialect::Postgres | Dialect::Sqlite => "ON CONFLICT (namespace_id, run_id) DO NOTHING",
        };
        format!("{} {on_conflict}", insert(dialect, table, fields))
    })
}

/// Writes a new record or replaces an older one. The arguments are as for [`insert_statements`].
pub(super) fn upsert_statements(dialect: Dialect) -> Vec<(&'static str, String)> {
    statements(dialect, |table, fields| {
        let on_conflict = match dialect {
            Dialect::MySql => {
                // Every column checks the version, which therefore has to change last. The keys do
                // not need to be set, but Go does so for the main table.
                let set: Vec<_> = fields
                    .iter()
                    .filter(|f| table == EXECUTIONS || !matches!(**f, "namespace_id" | "run_id"))
                    .map(|f| format!("{f} = IF(_version < VALUES(_version), VALUES({f}), {f})"))
                    .collect();
                format!("ON DUPLICATE KEY UPDATE {}", set.join(", "))
            }
            Dialect::Postgres | Dialect::Sqlite => {
                let set: Vec<_> = fields
                    .iter()
                    .map(|f| format!("{f} = excluded.{f}"))
                    .collect();
                format!(
                    "ON CONFLICT (namespace_id, run_id) DO UPDATE SET {} \
                     WHERE {table}._version < excluded._version",
                    set.join(", ")
                )
            }
        };
        format!("{} {on_conflict}", insert(dialect, table, fields))
    })
}

/// The arguments are the namespace ID and run ID. The order of the tables is that of Go, so that
/// both lock rows in the same order.
pub(super) fn delete_statements(dialect: Dialect) -> Vec<(&'static str, String)> {
    let delete = |table| {
        let key = key_condition(dialect);
        (table, format!("DELETE FROM {table} WHERE {key}"))
    };
    match dialect {
        Dialect::MySql => {
            let [custom, chasm] = SEARCH_ATTRIBUTE_TABLES;
            [custom, EXECUTIONS, chasm].map(delete).into()
        }
        Dialect::Postgres | Dialect::Sqlite => vec![delete(EXECUTIONS)],
    }
}

/// Selects [`FIELDS`] by namespace ID and run ID.
pub(super) fn get_statement(dialect: Dialect) -> String {
    format!(
        "SELECT {} FROM {EXECUTIONS} WHERE {}",
        FIELDS.join(", "),
        key_condition(dialect)
    )
}

fn statements(
    dialect: Dialect,
    statement: impl Fn(&str, &[&str]) -> String,
) -> Vec<(&'static str, String)> {
    let mut statements = vec![(EXECUTIONS, statement(EXECUTIONS, &FIELDS))];
    if dialect == Dialect::MySql {
        let fields = ["namespace_id", "run_id", "search_attributes", "_version"];
        statements.extend(SEARCH_ATTRIBUTE_TABLES.map(|table| (table, statement(table, &fields))));
    }
    statements
}

fn insert(dialect: Dialect, table: &str, fields: &[&str]) -> String {
    let values: Vec<_> = fields
        .iter()
        .map(|field| match dialect {
            Dialect::Postgres if *field == "search_attributes" => "?::jsonb",
            _ => "?",
        })
        .collect();
    format!(
        "INSERT INTO {table} ({}) VALUES ({})",
        fields.join(", "),
        values.join(", ")
    )
}

fn key_condition(dialect: Dialect) -> String {
    let id = id_placeholder(dialect);
    format!("namespace_id = {id} AND run_id = {id}")
}

/// Arguments are of type `text`. PostgreSQL would convert the `CHAR(64)` columns of IDs to compare
/// them, and could not use an index.
fn id_placeholder(dialect: Dialect) -> &'static str {
    match dialect {
        Dialect::Postgres => "?::bpchar",
        Dialect::MySql | Dialect::Sqlite => "?",
    }
}

/// Selects [`FIELDS`] of the page after `token`.
pub fn select_statement(
    converter: &SqlQueryConverter,
    driver: Driver,
    params: &QueryParams<SqlExpr>,
    page_size: i32,
    token: Option<&PageToken>,
) -> Result<(String, Vec<Value>), DbError> {
    let dialect = converter.dialect();
    let close = converter.close_time();
    let mut conditions = Vec::new();
    let mut args = Vec::new();
    if let Some(filter) = &params.filter {
        conditions.push(format!("({filter})"));
    }
    if let Some(token) = token {
        conditions.push(format!(
            "(({close} = ? AND start_time = ? AND run_id > {id}) \
             OR ({close} = ? AND start_time < ?) OR {close} < ?)",
            id = id_placeholder(dialect),
        ));
        let close_time = token.close_time.to_value(driver)?;
        let start_time = token.start_time.to_value(driver)?;
        args.extend(args![
            close_time.clone(),
            start_time.clone(),
            &token.run_id,
            close_time.clone(),
            start_time,
            close_time,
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
    Ok((sql, args))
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
        let (sql, args) = select_statement(&converter, Driver::Pq, &params, 10, None).unwrap();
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

        let token = PageToken::default();
        let (sql, args) =
            select_statement(&converter, Driver::Pq, &params, 10, Some(&token)).unwrap();
        assert!(sql.contains(&format!(
            " WHERE (namespace_id = 'ns') AND (({close} = ? AND start_time = ? AND run_id > ?::bpchar) \
             OR ({close} = ? AND start_time < ?) OR {close} < ?) ORDER BY "
        )));
        assert_eq!(args.len(), 7);
    }

    #[test]
    fn writes_all_tables() {
        let tables = |statements: Vec<(&'static str, String)>| -> Vec<_> {
            statements.into_iter().map(|(table, _)| table).collect()
        };
        for dialect in [Dialect::Postgres, Dialect::Sqlite] {
            for statements in [
                insert_statements(dialect),
                upsert_statements(dialect),
                delete_statements(dialect),
            ] {
                assert_eq!(tables(statements), [EXECUTIONS]);
            }
        }
        let [custom, chasm] = SEARCH_ATTRIBUTE_TABLES;
        let upsert = upsert_statements(Dialect::MySql);
        assert_eq!(
            upsert[1].1,
            "INSERT INTO custom_search_attributes \
             (namespace_id, run_id, search_attributes, _version) VALUES (?, ?, ?, ?) \
             ON DUPLICATE KEY UPDATE search_attributes = \
             IF(_version < VALUES(_version), VALUES(search_attributes), search_attributes), \
             _version = IF(_version < VALUES(_version), VALUES(_version), _version)"
        );
        assert_eq!(tables(upsert), [EXECUTIONS, custom, chasm]);
        assert_eq!(
            tables(delete_statements(Dialect::MySql)),
            [custom, EXECUTIONS, chasm]
        );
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
