use std::{collections::BTreeMap, sync::Arc};

use async_trait::async_trait;
use temporal_common::{
    enums::GoEnum,
    error::ServiceError,
    go::{self, Duration},
    metrics::Handler,
};
use temporal_persistence::{
    DataBlob, PersistenceError, Result,
    sql::db::{Db, DbError, Dialect, Row, Value, args},
    time,
};
use temporal_persistence_visibility_manager::DeleteWorkflowExecutionRequest;
use temporal_proto::temporal::api::{
    common::v1::SearchAttributes,
    enums::v1::{IndexedValueType, WorkflowExecutionStatus},
};
use temporal_searchattribute::{self as sa, NameTypeMap, TypeMap, VisibilityStore, sadefs};

use super::{
    Driver, FIELDS, PageToken, SqlExpr, SqlQueryConverter, count_statement, select_statement,
    statement::{delete_statements, get_statement, insert_statements, upsert_statements},
};
use crate::{
    query::{self, QueryConverter, QueryParams, SaColumn, StoreQueryConverter},
    store::{
        Closed, Count, ExecutionInfo, Page, Query, Record, SearchAttributeSources, Store,
        decode_for_write,
    },
};

/// Separates the keywords of a list in SQLite, which has no index for JSON arrays.
const KEYWORD_LIST_SEPARATOR: char = '♡';

/// Visibility in a SQL database, which can be shared with Go servers.
pub struct SqlStore {
    db: Arc<Db>,
    attributes: SearchAttributeSources,
    metrics: Handler,
}

impl SqlStore {
    /// `db` must be a connection to the visibility database.
    pub fn new(db: Arc<Db>, attributes: SearchAttributeSources, metrics: Handler) -> Self {
        Self {
            db,
            attributes,
            metrics,
        }
    }

    /// The arguments of the insert statements, in the order of [`FIELDS`].
    async fn row(&self, record: &Record, closed: Option<&Closed>) -> Result<Vec<Value>> {
        let attributes = match &record.search_attributes {
            Some(attributes) if !attributes.indexed_fields.is_empty() => {
                let types = self.attributes.types(self.index_name()).await?;
                Some(to_json(
                    self.db.dialect(),
                    decode_for_write(attributes, &types)?,
                )?)
            }
            _ => None,
        };
        Ok(args![
            &record.namespace_id,
            &record.run_id,
            &record.workflow_type_name,
            &record.workflow_id,
            time::to_sql(record.start_time),
            time::to_sql(record.execution_time),
            record.status,
            Value::opt_time(closed.map(|c| time::to_sql(c.close_time))),
            closed.map(|c| c.history_length),
            closed.map(|c| c.history_size_bytes),
            closed.map(|c| c.execution_duration.as_nanos()),
            closed.map(|c| c.state_transition_count),
            &record.memo.data,
            record.memo.encoding_type.as_str(),
            &record.task_queue,
            attributes,
            record.parent_workflow_id.clone(),
            record.parent_run_id.clone(),
            &record.root_workflow_id,
            &record.root_run_id,
            record.task_id,
        ])
    }

    /// Returns the number of affected rows of `executions_visibility`.
    async fn write(
        &self,
        action: &str,
        statements: &[(&str, String)],
        row: &[Value],
    ) -> Result<i64, DbError> {
        if let [(_, statement)] = statements {
            return self.db.exec(statement, row.to_vec()).await;
        }
        let mut tx = self.db.begin(action).await.map_err(|e| match e {
            PersistenceError::DeadlineExceeded(m) => DbError::Timeout(m),
            e => DbError::Other(e.to_string()),
        })?;
        let mut affected = 0;
        for (table, statement) in statements {
            let (what, args) = match *table {
                "executions_visibility" => ("workflow execution", row.to_vec()),
                "custom_search_attributes" => ("custom search attributes", keys(row, action)),
                _ => ("chasm search attributes", keys(row, action)),
            };
            // The rollback of `tx` happens when it is dropped.
            let rows = tx.exec(statement, args).await.map_err(|e| match e {
                DbError::Timeout(m) => DbError::Timeout(m),
                e => DbError::Other(format!("unable to {action} {what}: {e}")),
            })?;
            if *table == "executions_visibility" {
                affected = rows;
            }
        }
        tx.commit().await?;
        Ok(affected)
    }

    async fn replace(&self, record: &Record, closed: Option<&Closed>) -> Result<i64> {
        let row = self.row(record, closed).await?;
        let statements = upsert_statements(self.db.dialect());
        Ok(self.write("upsert", &statements, &row).await?)
    }

    fn params(
        query: &Query,
        store: &SqlQueryConverter,
        converter: &mut QueryConverter<'_, SqlQueryConverter>,
    ) -> Result<QueryParams<SqlExpr>> {
        let mut params = converter.convert(&query.query)?;
        if !query.namespace_id.is_empty() {
            let id = query::Value::String(query.namespace_id.clone());
            let namespace = store.comparison("=", &SaColumn::namespace_id(), &id)?;
            params.filter = Some(match params.filter {
                Some(filter) => store.and(namespace, filter),
                None => namespace,
            });
        }
        if !params.order_by.is_empty() {
            return Err(query::Error::not_supported("'ORDER BY' clause").into());
        }
        Ok(params)
    }
}

/// What the tables of search attributes in MySQL take from a row.
fn keys(row: &[Value], action: &str) -> Vec<Value> {
    ["namespace_id", "run_id", "search_attributes", "_version"]
        .iter()
        .filter_map(|name| {
            // Go's MySQL start inserts omit _version on both auxiliary
            // tables, leaving their default 0 until the first replacement.
            if action == "insert" && *name == "_version" {
                return Some(Value::from(0_i64));
            }
            // A delete has only the first two.
            let i = FIELDS.iter().position(|field| field == name)?;
            row.get(i).cloned()
        })
        .collect()
}

fn read_error(operation: &str, e: DbError) -> PersistenceError {
    match e {
        DbError::Timeout(m) => {
            PersistenceError::DeadlineExceeded(format!("{operation} operation failed: {m}"))
        }
        e => PersistenceError::Unavailable(format!("{operation} operation failed: {e}")),
    }
}

fn to_json(dialect: Dialect, mut values: BTreeMap<String, sa::Value>) -> Result<String> {
    if dialect == Dialect::Sqlite {
        for value in values.values_mut() {
            if let sa::Value::StringList(list) = value {
                *value = sa::Value::String(list.join(&KEYWORD_LIST_SEPARATOR.to_string()));
            }
        }
    }
    go::json::to_vec(&values)
        .ok()
        .and_then(|json| String::from_utf8(json).ok())
        .ok_or_else(|| PersistenceError::Other("cannot write search attributes as JSON".into()))
}

/// Unlike Go, which reads all numbers as floating point, this keeps large integers as they are.
fn from_json(dialect: Dialect, json: &[u8]) -> Result<BTreeMap<String, Option<sa::Value>>> {
    let values: Option<BTreeMap<String, serde_json::Value>> =
        serde_json::from_slice(json).map_err(|e| PersistenceError::Other(e.to_string()))?;
    let unexpected = |what: &str, value: &serde_json::Value| {
        PersistenceError::Other(format!(
            "Unexpected data type in {what}: {}",
            go_type(value)
        ))
    };
    values
        .unwrap_or_default()
        .into_iter()
        .map(|(name, value)| {
            use serde_json::Value as Json;
            let value = match value {
                Json::Null => None,
                Json::Bool(v) => Some(sa::Value::Bool(v)),
                Json::Number(ref v) => Some(match (v.as_i64(), v.as_f64()) {
                    (Some(v), _) => sa::Value::Int(v),
                    (None, Some(v)) => sa::Value::Double(v),
                    (None, None) => return Err(unexpected("search attributes", &value)),
                }),
                Json::String(v)
                    if dialect == Dialect::Sqlite && v.contains(KEYWORD_LIST_SEPARATOR) =>
                {
                    let list = v.split(KEYWORD_LIST_SEPARATOR).map(str::to_owned);
                    Some(sa::Value::StringList(list.collect()))
                }
                Json::String(v) => Some(sa::Value::String(v)),
                Json::Array(items) => Some(sa::Value::StringList(
                    items
                        .into_iter()
                        .map(|item| match item {
                            Json::String(item) => Ok(item),
                            other => Err(PersistenceError::Other(format!(
                                "{} (expected string)",
                                unexpected("keyword list", &other)
                            ))),
                        })
                        .collect::<Result<_>>()?,
                )),
                Json::Object(_) => return Err(unexpected("search attributes", &value)),
            };
            Ok((name, value))
        })
        .collect()
}

/// `%T` of what `encoding/json` decodes a value to.
fn go_type(value: &serde_json::Value) -> &'static str {
    use serde_json::Value as Json;
    match value {
        Json::Null => "<nil>",
        Json::Bool(_) => "bool",
        Json::Number(_) => "float64",
        Json::String(_) => "string",
        Json::Array(_) => "[]interface {}",
        Json::Object(_) => "map[string]interface {}",
    }
}

/// Leaves out attributes that are not registered (any more).
fn encode_attributes(
    values: BTreeMap<String, Option<sa::Value>>,
    types: &NameTypeMap,
) -> Result<Option<SearchAttributes>> {
    let mut registered = BTreeMap::new();
    for (name, mut value) in values {
        let Ok(value_type) = types.get_type(&name) else {
            continue;
        };
        if value_type == IndexedValueType::KeywordList {
            value = Some(match value {
                Some(sa::Value::String(item)) => sa::Value::StringList(vec![item]),
                Some(list @ sa::Value::StringList(_)) => list,
                other => {
                    let kind = match other {
                        None => "<nil>",
                        Some(sa::Value::Bool(_)) => "bool",
                        Some(_) => "float64",
                    };
                    return Err(PersistenceError::Internal(format!(
                        "Unexpected data type for keyword list: {kind} (expected list of strings)"
                    )));
                }
            });
        }
        registered.insert(name, value);
    }
    match sa::encode(&registered, Some(types)) {
        (attributes, None) => Ok(attributes),
        (_, Some(e)) => Err(PersistenceError::Other(e.to_string())),
    }
}

/// A row of [`FIELDS`], with the close time as it is needed for the page token.
fn read_row(row: &Row, dialect: Dialect, types: &NameTypeMap) -> Result<ExecutionInfo, ReadError> {
    let id = |i| -> Result<String, DbError> {
        let id = row.string(i)?;
        Ok(match dialect {
            // `CHAR(64)` is padded with spaces.
            Dialect::Postgres => id.trim().to_owned(),
            _ => id,
        })
    };
    let start_time = time::from_sql(row.time(4)?);
    let execution_time = time::from_sql(row.time(5)?);
    let attributes = match row.opt_json(15)? {
        Some(json) => from_json(dialect, &json)?,
        None => BTreeMap::new(),
    };
    let encoding = row.string(13)?;
    Ok(ExecutionInfo {
        namespace_id: id(0)?,
        run_id: id(1)?,
        type_name: row.string(2)?,
        workflow_id: row.string(3)?,
        start_time,
        execution_time: if execution_time == time::epoch() {
            start_time
        } else {
            execution_time
        },
        status: row.i32(6)?,
        close_time: row.opt_time(7)?.map_or_else(time::zero, time::from_sql),
        history_length: row.opt_i64(8)?.unwrap_or_default(),
        history_size_bytes: row.opt_i64(9)?.unwrap_or_default(),
        execution_duration: Duration::from_nanos(row.opt_i64(10)?.unwrap_or_default()),
        state_transition_count: row.opt_i64(11)?.unwrap_or_default(),
        memo: DataBlob::from_row(row.bytes(12)?, &encoding),
        task_queue: row.string(14)?,
        search_attributes: encode_attributes(attributes, types)?,
        parent_workflow_id: row.opt_string(16)?.unwrap_or_default(),
        parent_run_id: row.opt_string(17)?.unwrap_or_default(),
        root_workflow_id: row.string(18)?,
        root_run_id: row.string(19)?,
    })
}

/// Errors of the database get a prefix, others do not.
enum ReadError {
    Db(DbError),
    Other(PersistenceError),
}

impl From<DbError> for ReadError {
    fn from(e: DbError) -> Self {
        Self::Db(e)
    }
}

impl From<PersistenceError> for ReadError {
    fn from(e: PersistenceError) -> Self {
        Self::Other(e)
    }
}

impl ReadError {
    fn during(self, operation: &str) -> PersistenceError {
        match self {
            Self::Db(e) => read_error(operation, e),
            Self::Other(e) => e,
        }
    }
}

/// The value of a `GROUP BY` column.
fn group_value(row: &Row, i: usize, field: &str) -> Result<Option<sa::Value>, DbError> {
    if field == sadefs::EXECUTION_STATUS {
        let number = row.i32(i)?;
        let name = WorkflowExecutionStatus::try_from(number)
            .map_or_else(|_| number.to_string(), |status| status.go_name());
        return Ok(Some(sa::Value::String(name)));
    }
    Ok(match row.opt_string(i)? {
        Some(value) => Some(sa::Value::String(value)),
        // Like Elasticsearch, which counts documents without the field under "".
        None if field == sadefs::TEMPORAL_NAMESPACE_DIVISION => {
            Some(sa::Value::String(String::new()))
        }
        None => None,
    })
}

impl VisibilityStore for SqlStore {
    fn index_name(&self) -> &str {
        self.db.database_name()
    }

    fn validate_custom_search_attributes(
        &self,
        _: &BTreeMap<String, Option<sa::Value>>,
    ) -> Result<(), ServiceError> {
        Ok(())
    }
}

#[async_trait]
impl Store for SqlStore {
    fn name(&self) -> &str {
        self.db.store_name()
    }

    async fn record_started(&self, record: &Record) -> Result<()> {
        let row = self.row(record, None).await?;
        let statements = insert_statements(self.db.dialect());
        self.write("insert", &statements, &row).await?;
        Ok(())
    }

    async fn record_closed(&self, record: &Record, closed: &Closed) -> Result<()> {
        // MySQL counts an updated row twice.
        match self.replace(record, Some(closed)).await? {
            ..=2 => Ok(()),
            n => Err(PersistenceError::Other(format!(
                "RecordWorkflowExecutionClosed unexpected numRows ({n}) updated"
            ))),
        }
    }

    async fn upsert(&self, record: &Record) -> Result<()> {
        match self.replace(record, None).await? {
            ..=2 => Ok(()),
            n => Err(PersistenceError::Other(format!(
                "UpsertWorkflowExecution unexpected numRows ({n}) updates"
            ))),
        }
    }

    async fn delete(&self, request: &DeleteWorkflowExecutionRequest) -> Result<()> {
        let statements = delete_statements(self.db.dialect());
        let row = args![&request.namespace_id, &request.run_id];
        self.write("delete", &statements, &row)
            .await
            .map(|_| ())
            .map_err(|e| read_error("DeleteWorkflowExecution", e))
    }

    async fn list(&self, query: &Query, page_size: i32, page_token: &[u8]) -> Result<Page> {
        let dialect = self.db.dialect();
        let store = SqlQueryConverter::new(dialect);
        let (converter, types) = self
            .attributes
            .converter(&store, self.index_name(), query, &self.metrics)
            .await?;
        let token = PageToken::parse(page_token)?;
        let query_time = token
            .as_ref()
            .and_then(|token| token.query_time)
            .unwrap_or_else(time::now);
        let mut converter = converter.with_query_time(query_time);
        let params = Self::params(query, &store, &mut converter)?;
        let driver = Driver::of(&self.db);
        let (sql, args) = select_statement(&store, driver, &params, page_size, token.as_ref())
            .map_err(|e| read_error(query.operation, e))?;

        let rows = self
            .db
            .query_uncached(&sql, args)
            .await
            .map_err(|e| read_error(query.operation, e))?;
        let executions = rows
            .iter()
            .map(|row| read_row(row, dialect, &types))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| e.during(query.operation))?;

        let full = usize::try_from(page_size).is_ok_and(|size| size == rows.len());
        let next_page_token = match (executions.last(), rows.last()) {
            (Some(last), Some(row)) if full => PageToken {
                close_time: match row.opt_time(7) {
                    Ok(None) => PageToken::max_close_time().into(),
                    _ => last.close_time.into(),
                },
                start_time: last.start_time.into(),
                run_id: last.run_id.clone(),
                query_time: Some(query_time),
            }
            .to_bytes()?,
            _ => Vec::new(),
        };
        Ok(Page {
            executions,
            next_page_token,
        })
    }

    async fn count(&self, query: &Query) -> Result<Count> {
        let store = SqlQueryConverter::new(self.db.dialect());
        let (mut converter, types) = self
            .attributes
            .converter(&store, self.index_name(), query, &self.metrics)
            .await?;
        let params = Self::params(query, &store, &mut converter)?;
        let rows = self
            .db
            .query_uncached(&count_statement(&store, &params), Vec::new())
            .await
            .map_err(|e| read_error(query.operation, e))?;

        let fields = &params.group_by;
        let mut result = Count::default();
        for row in &rows {
            let count = row
                .i64(fields.len())
                .map_err(|e| read_error(query.operation, e))?;
            result.count += count;
            if fields.is_empty() {
                break;
            }
            let mut values = Vec::with_capacity(fields.len());
            for (i, column) in fields.iter().enumerate() {
                let field = &column.field_name;
                let value =
                    group_value(row, i, field).map_err(|e| read_error(query.operation, e))?;
                let encoded = types
                    .get_type(field)
                    .and_then(|value_type| sa::encode_value(value.as_ref(), value_type))
                    .map_err(|e| PersistenceError::Other(e.to_string()))?;
                values.push(encoded);
            }
            result.groups.push((values, count));
        }
        Ok(result)
    }

    async fn get(&self, namespace_id: &str, run_id: &str, _: &str) -> Result<ExecutionInfo> {
        const OPERATION: &str = "GetWorkflowExecution";
        let dialect = self.db.dialect();
        let row = self
            .db
            .query_one(&get_statement(dialect), args![namespace_id, run_id])
            .await
            .map_err(|e| read_error(OPERATION, e))?;
        let types = self.attributes.types(self.index_name()).await?;
        read_row(&row, dialect, &types).map_err(|e| e.during(OPERATION))
    }

    async fn add_search_attributes(&self, _: &TypeMap) -> Result<()> {
        Err(PersistenceError::Unimplemented(
            "AddSearchAttributes operation not supported in SQL visibility".into(),
        ))
    }

    async fn close(&self) {
        self.db.close().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::Division;

    #[test]
    fn keyword_lists_are_joined_for_sqlite() {
        let values = BTreeMap::from([
            ("Int01".to_owned(), sa::Value::Int(1 << 60)),
            (
                "KeywordList01".to_owned(),
                sa::Value::StringList(vec!["a".into(), "b".into()]),
            ),
        ]);
        let json = to_json(Dialect::Sqlite, values.clone()).unwrap();
        assert_eq!(
            json,
            r#"{"Int01":1152921504606846976,"KeywordList01":"a♡b"}"#
        );
        let expected: BTreeMap<_, _> = values
            .clone()
            .into_iter()
            .map(|(name, value)| (name, Some(value)))
            .collect();
        assert_eq!(
            from_json(Dialect::Sqlite, json.as_bytes()),
            Ok(expected.clone())
        );

        let json = to_json(Dialect::MySql, values).unwrap();
        assert!(json.ends_with(r#""KeywordList01":["a","b"]}"#));
        assert_eq!(from_json(Dialect::MySql, json.as_bytes()), Ok(expected));
    }

    /// `TestBuildQueryParams` and `TestBuildQueryParams_AllNamespaces`
    #[tokio::test]
    async fn adds_the_namespace_and_division() {
        let filter = async |dialect, namespace: &str, query: &str| -> Result<String> {
            let sources = SearchAttributeSources {
                types: Arc::new(sa::testing::TestProvider::Sql),
                mappers: Arc::new(sa::testing::TestMapperProvider::new(
                    sa::testing::TestMapper::default(),
                )),
            };
            let query = Query {
                operation: "Test",
                namespace_id: match namespace {
                    "" => String::new(),
                    _ => "id".into(),
                },
                namespace: namespace.into(),
                division: Division::Workflows,
                query: query.into(),
            };
            let store = SqlQueryConverter::new(dialect);
            let metrics = Handler::noop();
            let (mut converter, _) = sources.converter(&store, "", &query, &metrics).await?;
            let params = SqlStore::params(&query, &store, &mut converter)?;
            Ok(params.filter.map(|f| f.to_string()).unwrap_or_default())
        };
        const DIVISION: &str = "TemporalNamespaceDivision";
        for dialect in [Dialect::MySql, Dialect::Postgres, Dialect::Sqlite] {
            for (namespace, query, expected) in [
                (
                    "test-namespace",
                    "",
                    format!("namespace_id = 'id' and {DIVISION} is null"),
                ),
                (
                    "test-namespace",
                    "AliasForKeyword01 = 'foo'",
                    format!("namespace_id = 'id' and ({DIVISION} is null and Keyword01 = 'foo')"),
                ),
                (
                    "test-namespace",
                    "AliasForKeyword01 = 'foo' and AliasForInt01 = 123",
                    format!(
                        "namespace_id = 'id' and ({DIVISION} is null and (Keyword01 = 'foo' and \
                         Int01 = 123))"
                    ),
                ),
                (
                    "test-namespace",
                    "AliasForKeyword01 = 'foo' and TemporalNamespaceDivision = 'bar'",
                    format!("namespace_id = 'id' and (Keyword01 = 'foo' and {DIVISION} = 'bar')"),
                ),
                ("", "", format!("{DIVISION} is null")),
                (
                    "",
                    "Keyword01 = 'foo'",
                    format!("{DIVISION} is null and Keyword01 = 'foo'"),
                ),
                (
                    "",
                    "Keyword01 = 'foo' and TemporalNamespaceDivision = 'bar'",
                    format!("Keyword01 = 'foo' and {DIVISION} = 'bar'"),
                ),
            ] {
                let actual = filter(dialect, namespace, query).await;
                assert_eq!(actual, Ok(expected), "{query}");
            }
            for (namespace, query, expected) in [
                (
                    "test-namespace",
                    "AliasForFoo = 'foo'",
                    "invalid search attribute: AliasForFoo",
                ),
                (
                    "test-namespace",
                    "AliasForKeyword01 = 'foo' ORDER BY WorkflowType",
                    "operation is not supported: 'ORDER BY' clause",
                ),
                // Without a namespace there is no mapper.
                (
                    "",
                    "AliasForKeyword01 = 'foo'",
                    "invalid search attribute: AliasForKeyword01",
                ),
            ] {
                let error = filter(dialect, namespace, query).await.unwrap_err();
                assert!(error.to_string().contains(expected), "{error}");
            }
        }
    }

    #[test]
    fn reads_what_the_types_allow() {
        let types = sa::testing::name_type_map();
        let encode = |json: &str| {
            let values = from_json(Dialect::Postgres, json.as_bytes())?;
            encode_attributes(values, &types).map(Option::unwrap_or_default)
        };
        let attributes = encode(r#"{"KeywordList01":"a","Unknown01":1,"Keyword01":null}"#).unwrap();
        assert_eq!(attributes.indexed_fields.len(), 2);
        assert_eq!(attributes.indexed_fields["KeywordList01"].data, r#"["a"]"#);
        assert!(attributes.indexed_fields["Keyword01"].data.is_empty());

        assert_eq!(
            encode(r#"{"KeywordList01":1}"#).unwrap_err().to_string(),
            "Unexpected data type for keyword list: float64 (expected list of strings)"
        );
        assert_eq!(
            encode(r#"{"KeywordList01":["a",1]}"#)
                .unwrap_err()
                .to_string(),
            "Unexpected data type in keyword list: float64 (expected string)"
        );
    }
}
