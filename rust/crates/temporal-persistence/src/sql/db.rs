//! A thin layer over sqlx, so each store is written once for all three SQL dialects.
//!
//! Queries use `?` placeholders; they are renumbered for PostgreSQL. Go keeps one set of queries
//! per plugin (`go/common/persistence/sql/sqlplugin`); here a query branches on [`Dialect`] only
//! where those differ.

use std::any::Any;
use std::borrow::Cow;
use std::fmt;
use std::future::ready;
use std::sync::{Arc, OnceLock, RwLock};
use std::time::{Duration, Instant};

use sqlx::mysql::{MySqlConnectOptions, MySqlPool, MySqlPoolOptions, MySqlRow};
use sqlx::pool::PoolOptions;
use sqlx::postgres::{PgConnectOptions, PgPool, PgPoolOptions, PgRow};
use sqlx::sqlite::{SqliteConnectOptions, SqlitePool, SqlitePoolOptions, SqliteRow};
use sqlx::{Column, Database, MySql, Postgres, Row as _, Sqlite, Transaction, TypeInfo};

use super::pool_metrics::{PoolMetrics, Reporter};
use crate::blob::DataBlob;
use crate::error::{PersistenceError, Result};
use crate::time::{self, Time};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Dialect {
    Postgres,
    MySql,
    Sqlite,
}

impl Dialect {
    /// Row locks. SQLite has none: its write transactions already exclude each other.
    pub fn for_update(self) -> &'static str {
        match self {
            Self::Postgres | Self::MySql => " FOR UPDATE",
            Self::Sqlite => "",
        }
    }

    pub fn for_share(self) -> &'static str {
        match self {
            Self::Postgres => " FOR SHARE",
            Self::MySql => " LOCK IN SHARE MODE",
            Self::Sqlite => "",
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum DbError {
    NoRows,
    Dup(String),
    Timeout(String),
    Other(String),
}

impl fmt::Display for DbError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            // The text of Go's `sql.ErrNoRows`.
            Self::NoRows => f.write_str("sql: no rows in result set"),
            Self::Dup(m) | Self::Timeout(m) | Self::Other(m) => f.write_str(m),
        }
    }
}

impl std::error::Error for DbError {}

/// For errors Go returns without converting them. Inside a transaction, [`Tx::finish`] then turns
/// `Other` into `Unavailable`.
impl From<DbError> for PersistenceError {
    fn from(e: DbError) -> Self {
        match e {
            DbError::Timeout(m) => Self::DeadlineExceeded(m),
            e => Self::Other(e.to_string()),
        }
    }
}

/// Go's `convertSQLError`.
pub fn convert_sql_error(op: &str, msg: &str, e: DbError) -> PersistenceError {
    match e {
        DbError::Timeout(m) => PersistenceError::DeadlineExceeded(m),
        e if msg.is_empty() => PersistenceError::Unavailable(format!("{op}: {e}")),
        e => PersistenceError::Unavailable(format!("{op}: {msg}: {e}")),
    }
}

/// Go's `convertCommonErrors`.
pub fn convert_common_error(op: &str, e: DbError) -> PersistenceError {
    match e {
        DbError::NoRows => PersistenceError::NotFound(format!("{op} failed. Error: {e} ")),
        e => PersistenceError::Unavailable(format!("{op} operation failed. Error: {e}")),
    }
}

#[derive(Clone, Debug)]
pub enum Value {
    I64(i64),
    NullI64,
    Bool(bool),
    Str(String),
    NullStr,
    Bytes(Vec<u8>),
    NullBytes,
    Time(Time),
    NullTime,
}

impl Value {
    pub fn opt_time(t: Option<Time>) -> Self {
        t.map_or(Self::NullTime, Self::Time)
    }
}

impl From<i64> for Value {
    fn from(v: i64) -> Self {
        Self::I64(v)
    }
}
impl From<i32> for Value {
    fn from(v: i32) -> Self {
        Self::I64(v.into())
    }
}
impl From<u32> for Value {
    fn from(v: u32) -> Self {
        Self::I64(v.into())
    }
}
impl From<u16> for Value {
    fn from(v: u16) -> Self {
        Self::I64(v.into())
    }
}
impl From<bool> for Value {
    fn from(v: bool) -> Self {
        Self::Bool(v)
    }
}
impl From<&str> for Value {
    fn from(v: &str) -> Self {
        Self::Str(v.into())
    }
}
impl From<&String> for Value {
    fn from(v: &String) -> Self {
        Self::Str(v.clone())
    }
}
impl From<String> for Value {
    fn from(v: String) -> Self {
        Self::Str(v)
    }
}
impl From<Option<i64>> for Value {
    fn from(v: Option<i64>) -> Self {
        v.map_or(Self::NullI64, Self::I64)
    }
}
impl From<Option<String>> for Value {
    fn from(v: Option<String>) -> Self {
        v.map_or(Self::NullStr, Self::Str)
    }
}
impl From<&[u8]> for Value {
    fn from(v: &[u8]) -> Self {
        Self::Bytes(v.into())
    }
}
impl From<&Vec<u8>> for Value {
    fn from(v: &Vec<u8>) -> Self {
        Self::Bytes(v.clone())
    }
}
impl From<Vec<u8>> for Value {
    fn from(v: Vec<u8>) -> Self {
        Self::Bytes(v)
    }
}
impl From<Time> for Value {
    fn from(v: Time) -> Self {
        Self::Time(v)
    }
}

/// Builds the `Vec<Value>` of a statement's arguments.
#[macro_export]
#[doc(hidden)]
macro_rules! __sql_args {
    ($($v:expr),* $(,)?) => { vec![$($crate::sql::db::Value::from($v)),*] };
}
pub use crate::__sql_args as args;

pub enum Row {
    Postgres(PgRow),
    MySql(MySqlRow),
    Sqlite(SqliteRow),
}

/// Reads a column without checking its declared type, because the same value is an INT in one
/// schema and a BIGINT in another. The decoders accept any integer width.
macro_rules! get {
    ($row:expr, $i:expr, $t:ty) => {
        match $row {
            Row::Postgres(r) => r.try_get_unchecked::<$t, usize>($i),
            Row::MySql(r) => r.try_get_unchecked::<$t, usize>($i),
            Row::Sqlite(r) => r.try_get_unchecked::<$t, usize>($i),
        }
        .map_err(|e| DbError::Other(format!("column {}: {e}", $i)))
    };
}

impl Row {
    pub fn opt_i64(&self, i: usize) -> Result<Option<i64>, DbError> {
        if let Self::MySql(r) = self
            && r.column(i).type_info().name().ends_with("UNSIGNED")
        {
            let v = r
                .try_get_unchecked::<Option<u64>, usize>(i)
                .map_err(|e| DbError::Other(format!("column {i}: {e}")))?;
            return v
                .map(|v| i64::try_from(v).map_err(|e| DbError::Other(format!("column {i}: {e}"))))
                .transpose();
        }
        get!(self, i, Option<i64>)
    }

    pub fn i64(&self, i: usize) -> Result<i64, DbError> {
        self.opt_i64(i)?
            .ok_or_else(|| DbError::Other(format!("column {i} is NULL")))
    }

    pub fn i32(&self, i: usize) -> Result<i32, DbError> {
        i32::try_from(self.i64(i)?).map_err(|e| DbError::Other(format!("column {i}: {e}")))
    }

    pub fn u32(&self, i: usize) -> Result<u32, DbError> {
        u32::try_from(self.i64(i)?).map_err(|e| DbError::Other(format!("column {i}: {e}")))
    }

    pub fn bool(&self, i: usize) -> Result<bool, DbError> {
        match self {
            Self::Postgres(_) => get!(self, i, bool),
            _ => Ok(self.i64(i)? != 0),
        }
    }

    pub fn string(&self, i: usize) -> Result<String, DbError> {
        get!(self, i, String)
    }

    pub fn opt_string(&self, i: usize) -> Result<Option<String>, DbError> {
        get!(self, i, Option<String>)
    }

    /// The text of a JSON column.
    pub fn opt_json(&self, i: usize) -> Result<Option<Vec<u8>>, DbError> {
        let mut json = self.opt_bytes(i)?;
        if let (Self::Postgres(_), Some(json)) = (self, &mut json)
            && json.first() == Some(&1)
        {
            // The binary format of `jsonb` starts with its version.
            json.remove(0);
        }
        Ok(json)
    }

    /// NULL and the empty string look alike to Go's `[]byte` columns too.
    pub fn bytes(&self, i: usize) -> Result<Vec<u8>, DbError> {
        Ok(self.opt_bytes(i)?.unwrap_or_default())
    }

    pub fn opt_bytes(&self, i: usize) -> Result<Option<Vec<u8>>, DbError> {
        get!(self, i, Option<Vec<u8>>)
    }

    pub fn time(&self, i: usize) -> Result<Time, DbError> {
        self.opt_time(i)?
            .ok_or_else(|| DbError::Other(format!("column {i} is NULL")))
    }

    pub fn opt_time(&self, i: usize) -> Result<Option<Time>, DbError> {
        if let Self::Sqlite(_) = self {
            return get!(self, i, Option<String>)?
                .map(|text| {
                    time::parse_sqlite_text(&text)
                        .ok_or_else(|| DbError::Other(format!("column {i}: invalid time {text:?}")))
                })
                .transpose();
        }
        Ok(get!(self, i, Option<chrono::NaiveDateTime>)?.map(|t| t.and_utc()))
    }

    /// A blob in column `i` with its encoding in the next one.
    pub fn blob(&self, i: usize) -> Result<DataBlob, DbError> {
        let encoding = get!(self, i + 1, Option<String>)?.unwrap_or_default();
        Ok(DataBlob::from_row(self.bytes(i)?, &encoding))
    }
}

/// Turns `?` into `$1`, `$2`, ..., except in string literals. Go also replaces those in literals, so
/// its visibility queries for a value with `?` fail on PostgreSQL.
fn renumber(sql: &str) -> String {
    let mut out = String::with_capacity(sql.len() + 16);
    let mut n = 0;
    let mut quoted = false;
    for c in sql.chars() {
        // A quote in a literal is doubled, which ends the literal and starts it again.
        quoted ^= c == '\'';
        if c == '?' && !quoted {
            n += 1;
            out.push('$');
            out.push_str(&n.to_string());
        } else {
            out.push(c);
        }
    }
    out
}

fn dialect_sql(dialect: Dialect, sql: &str) -> Cow<'_, str> {
    match dialect {
        Dialect::Postgres => Cow::Owned(renumber(sql)),
        _ => Cow::Borrowed(sql),
    }
}

macro_rules! bind {
    ($sql:expr, $args:expr, $time:expr) => {{
        let mut q = sqlx::query($sql);
        for a in $args {
            q = match a {
                Value::I64(v) => q.bind(v),
                Value::NullI64 => q.bind(None::<i64>),
                Value::Bool(v) => q.bind(v),
                Value::Str(v) => q.bind(v),
                Value::NullStr => q.bind(None::<String>),
                Value::Bytes(v) => q.bind(v),
                Value::NullBytes => q.bind(None::<Vec<u8>>),
                Value::Time(v) => q.bind($time(v)),
                Value::NullTime => q.bind(None::<chrono::NaiveDateTime>),
            };
        }
        q
    }};
}

fn naive(t: Time) -> chrono::NaiveDateTime {
    time::truncate_micros(t).naive_utc()
}

#[derive(Clone, Debug)]
enum Pool {
    Postgres(PgPool),
    MySql(MySqlPool),
    Sqlite(SqlitePool),
}

#[derive(Clone, Debug)]
pub enum Connector {
    /// The number is how many idle connections stay open.
    Postgres(PgPoolOptions, Box<PgConnectOptions>, usize),
    MySql(MySqlPoolOptions, Box<MySqlConnectOptions>, usize),
    Sqlite(SqlitePoolOptions, Box<SqliteConnectOptions>),
}

/// A pool, and what limits its idle connections as long as it is there.
#[derive(Debug)]
struct Connected {
    pool: Pool,
    _limit: Option<Arc<dyn Any + Send + Sync>>,
}

impl Connector {
    fn connect(&self) -> Connected {
        match self {
            Self::Postgres(p, o, max_idle) => {
                let (pool, limit) = connect_limited(p.clone(), o.as_ref().clone(), *max_idle);
                Connected {
                    pool: Pool::Postgres(pool),
                    _limit: Some(limit),
                }
            }
            Self::MySql(p, o, max_idle) => {
                let (pool, limit) = connect_limited(p.clone(), o.as_ref().clone(), *max_idle);
                Connected {
                    pool: Pool::MySql(pool),
                    _limit: Some(limit),
                }
            }
            Self::Sqlite(p, o) => Connected {
                pool: Pool::Sqlite(p.clone().connect_lazy_with(o.as_ref().clone())),
                _limit: None,
            },
        }
    }
}

/// Go's `SetMaxIdleConns`, which sqlx does not have: closes a connection that is returned while
/// `max_idle` others are idle. Otherwise the pool would keep the connections of each burst, and
/// other processes could not connect to the database anymore.
fn connect_limited<DB: Database>(
    options: PoolOptions<DB>,
    connect: <DB::Connection as sqlx::Connection>::Options,
    max_idle: usize,
) -> (sqlx::Pool<DB>, Arc<OnceLock<sqlx::Pool<DB>>>) {
    let limit = Arc::new(OnceLock::<sqlx::Pool<DB>>::new());
    // The pool owns the callback, so a strong reference would keep it open forever.
    let weak = Arc::downgrade(&limit);
    let options = options.after_release(move |_, _| {
        let limit = weak.upgrade();
        let pool = limit.as_ref().and_then(|limit| limit.get());
        let idle = pool.map_or(0, sqlx::Pool::num_idle);
        Box::pin(ready(Ok(idle < max_idle)))
    });
    let pool = options.connect_lazy_with(connect);
    limit.get_or_init(|| pool.clone());
    (pool, limit)
}

const MIN_REFRESH_INTERVAL: Duration = Duration::from_secs(1);

/// A database handle. Like Go's `sqlplugin.DatabaseHandle`, it drops all its connections when the
/// server says it became a read-only replica, so that the next ones reach the new primary.
#[derive(Debug)]
pub struct Db {
    dialect: Dialect,
    /// The configured plugin. It selects the driver, `store_name` is what the stores report.
    plugin_name: String,
    database_name: String,
    connector: Connector,
    pool: RwLock<(Connected, Option<Instant>)>,
    /// How SQLite starts a transaction.
    sqlite_begin: &'static str,
    metrics: Option<PoolMetrics>,
    reporter: OnceLock<Reporter>,
}

impl Db {
    /// Connections are opened on first use. Must be called within a tokio runtime.
    pub fn new(
        plugin_name: &str,
        database_name: &str,
        connector: Connector,
        sqlite_begin: &'static str,
    ) -> Self {
        Self {
            dialect: match connector {
                Connector::Postgres(..) => Dialect::Postgres,
                Connector::MySql(..) => Dialect::MySql,
                Connector::Sqlite(..) => Dialect::Sqlite,
            },
            plugin_name: plugin_name.into(),
            database_name: database_name.into(),
            pool: RwLock::new((connector.connect(), None)),
            connector,
            sqlite_begin,
            metrics: None,
            reporter: OnceLock::new(),
        }
    }

    /// Reports the pool and its refreshes from now on, until it is closed.
    pub(super) fn reporting(mut self, metrics: PoolMetrics) -> Arc<Self> {
        self.metrics = Some(metrics);
        let db = Arc::new(self);
        db.reporter
            .get_or_init(|| Reporter::start(Arc::downgrade(&db)));
        db
    }

    pub(super) fn report_pool(&self) {
        let Some(metrics) = &self.metrics else {
            return;
        };
        let (open, idle) = match self.pool() {
            Pool::Postgres(p) => (p.size(), p.num_idle()),
            Pool::MySql(p) => (p.size(), p.num_idle()),
            Pool::Sqlite(p) => (p.size(), p.num_idle()),
        };
        metrics.report(open, idle);
    }

    pub fn dialect(&self) -> Dialect {
        self.dialect
    }

    pub fn plugin_name(&self) -> &str {
        &self.plugin_name
    }

    /// What Go's stores return from `GetName`. Both PostgreSQL plugins share one handle there, which
    /// has the name of the first.
    pub fn store_name(&self) -> &str {
        match self.dialect {
            Dialect::Postgres => "postgres12",
            Dialect::MySql | Dialect::Sqlite => &self.plugin_name,
        }
    }

    pub fn database_name(&self) -> &str {
        &self.database_name
    }

    fn pool(&self) -> Pool {
        self.pool
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .0
            .pool
            .clone()
    }

    /// A refused dial precedes BEGIN. Let Temporal retry and fence the shard
    /// instead of holding the detached history write across SQL recovery.
    pub(super) async fn begin_new_branch(&self, op: &str) -> Result<Tx<'_>> {
        let failure = |e| convert_sql_error(op, "failed to start transaction", self.convert(e));
        let inner = match self.pool() {
            Pool::Postgres(p) => {
                let conn = p.acquire_fail_on_refused().await.map_err(failure)?;
                Transaction::<Postgres>::begin(conn, None)
                    .await
                    .map(TxInner::Postgres)
            }
            Pool::MySql(p) => {
                let conn = p.acquire_fail_on_refused().await.map_err(failure)?;
                Transaction::<MySql>::begin(conn, None)
                    .await
                    .map(TxInner::MySql)
            }
            Pool::Sqlite(_) => return self.begin(op).await,
        }
        .map_err(failure)?;
        Ok(Tx { db: self, inner })
    }

    pub async fn begin(&self, op: &str) -> Result<Tx<'_>> {
        let inner = match self.pool() {
            Pool::Postgres(p) => p.begin().await.map(TxInner::Postgres),
            Pool::MySql(p) => p.begin().await.map(TxInner::MySql),
            Pool::Sqlite(p) => p.begin_with(self.sqlite_begin).await.map(TxInner::Sqlite),
        }
        .map_err(|e| convert_sql_error(op, "failed to start transaction", self.convert(e)))?;
        Ok(Tx { db: self, inner })
    }

    pub async fn close(&self) {
        if let Some(reporter) = self.reporter.get() {
            reporter.stop();
        }
        match self.pool() {
            Pool::Postgres(p) => p.close().await,
            Pool::MySql(p) => p.close().await,
            Pool::Sqlite(p) => p.close().await,
        }
    }

    /// Runs statements that take no arguments, separated by semicolons. For installing schemas.
    pub async fn exec_script(&self, sql: &str) -> Result<(), DbError> {
        match self.pool() {
            Pool::Postgres(p) => sqlx::raw_sql(sql).execute(&p).await.map(|_| ()),
            Pool::MySql(p) => sqlx::raw_sql(sql).execute(&p).await.map(|_| ()),
            Pool::Sqlite(p) => sqlx::raw_sql(sql).execute(&p).await.map(|_| ()),
        }
        .map_err(|e| self.convert(e))
    }

    fn convert(&self, e: sqlx::Error) -> DbError {
        if self.needs_refresh(&e) {
            self.refresh();
        }
        match &e {
            sqlx::Error::RowNotFound => DbError::NoRows,
            sqlx::Error::PoolTimedOut => DbError::Timeout(e.to_string()),
            sqlx::Error::Database(d) if self.is_dup(d.as_ref()) => DbError::Dup(e.to_string()),
            _ => DbError::Other(e.to_string()),
        }
    }

    fn is_dup(&self, e: &dyn sqlx::error::DatabaseError) -> bool {
        match self.dialect {
            Dialect::Postgres => e.code().as_deref() == Some("23505"),
            Dialect::MySql => mysql_error_number(e) == Some(1062),
            // SQLITE_CONSTRAINT_PRIMARYKEY and SQLITE_CONSTRAINT_UNIQUE.
            Dialect::Sqlite => matches!(e.code().as_deref(), Some("1555" | "2067")),
        }
    }

    fn needs_refresh(&self, e: &sqlx::Error) -> bool {
        let sqlx::Error::Database(e) = e else {
            return false;
        };
        match self.dialect {
            Dialect::Postgres => match e.code().as_deref() {
                // Read-only transaction, cannot connect now.
                Some("25006" | "57P03") => true,
                Some("0A000") => e
                    .message()
                    .contains("cannot set transaction read-write mode during recovery"),
                _ => false,
            },
            // Read only mode, read-only transaction, too many connections.
            Dialect::MySql => matches!(mysql_error_number(e.as_ref()), Some(1836 | 1792 | 1040)),
            Dialect::Sqlite => false,
        }
    }

    pub(super) fn refresh(&self) {
        let mut guard = self.pool.write().unwrap_or_else(|e| e.into_inner());
        if let Some(metrics) = &self.metrics {
            metrics.refresh_attempt();
        }
        if guard.1.is_some_and(|t| t.elapsed() < MIN_REFRESH_INTERVAL) {
            if let Some(metrics) = &self.metrics {
                metrics.refresh_failure("throttle");
            }
            return;
        }
        tracing::warn!(database = %self.database_name, "reconnecting to the database");
        let old = std::mem::replace(
            &mut *guard,
            (self.connector.connect(), Some(Instant::now())),
        );
        drop(guard);
        tokio::spawn(async move {
            match old.0.pool {
                Pool::Postgres(p) => p.close().await,
                Pool::MySql(p) => p.close().await,
                Pool::Sqlite(p) => p.close().await,
            }
        });
    }
}

fn mysql_error_number(e: &dyn sqlx::error::DatabaseError) -> Option<u16> {
    e.try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>()
        .map(|e| e.number())
}

/// Single statements, outside a transaction.
impl Db {
    pub async fn exec(&self, sql: &str, args: Vec<Value>) -> Result<i64, DbError> {
        let sql = dialect_sql(self.dialect, sql);
        match self.pool() {
            Pool::Postgres(p) => bind!(&sql, args, naive)
                .execute(&p)
                .await
                .map(|r| r.rows_affected()),
            Pool::MySql(p) => bind!(&sql, args, naive)
                .execute(&p)
                .await
                .map(|r| r.rows_affected()),
            Pool::Sqlite(p) => bind!(&sql, args, time::to_sqlite_text)
                .execute(&p)
                .await
                .map(|r| r.rows_affected()),
        }
        .map(|n| n as i64)
        .map_err(|e| self.convert(e))
    }

    pub async fn query(&self, sql: &str, args: Vec<Value>) -> Result<Vec<Row>, DbError> {
        self.fetch(sql, args, true).await
    }

    /// For statements that contain values, which would only fill the statement cache.
    pub async fn query_uncached(&self, sql: &str, args: Vec<Value>) -> Result<Vec<Row>, DbError> {
        self.fetch(sql, args, false).await
    }

    async fn fetch(&self, sql: &str, args: Vec<Value>, cache: bool) -> Result<Vec<Row>, DbError> {
        let sql = dialect_sql(self.dialect, sql);
        match self.pool() {
            Pool::Postgres(p) => bind!(&sql, args, naive)
                .persistent(cache)
                .fetch_all(&p)
                .await
                .map(|r| r.into_iter().map(Row::Postgres).collect()),
            Pool::MySql(p) => bind!(&sql, args, naive)
                .persistent(cache)
                .fetch_all(&p)
                .await
                .map(|r| r.into_iter().map(Row::MySql).collect()),
            Pool::Sqlite(p) => bind!(&sql, args, time::to_sqlite_text)
                .persistent(cache)
                .fetch_all(&p)
                .await
                .map(|r| r.into_iter().map(Row::Sqlite).collect()),
        }
        .map_err(|e| self.convert(e))
    }

    pub async fn query_one(&self, sql: &str, args: Vec<Value>) -> Result<Row, DbError> {
        self.query(sql, args)
            .await?
            .into_iter()
            .next()
            .ok_or(DbError::NoRows)
    }
}

enum TxInner {
    Postgres(Transaction<'static, Postgres>),
    MySql(Transaction<'static, MySql>),
    Sqlite(Transaction<'static, Sqlite>),
}

/// An open transaction. Dropping it rolls it back.
pub struct Tx<'a> {
    db: &'a Db,
    inner: TxInner,
}

impl Tx<'_> {
    /// The end of Go's `txExecute`: commits after success, otherwise rolls back and turns untyped
    /// errors into `Unavailable`.
    pub async fn finish<T>(self, op: &str, result: Result<T>) -> Result<T> {
        use PersistenceError as E;
        match result {
            Ok(v) => {
                #[cfg(test)]
                if op == "UpdateWorkflowExecution" {
                    super::reset_signal_tests::before_continue_commit().await;
                    if super::reset_signal_tests::ABORT_UPDATE_COMMIT
                        .try_with(|_| ())
                        .is_ok()
                    {
                        self.rollback().await.unwrap();
                        return Err(convert_sql_error(
                            op,
                            "failed to commit transaction",
                            DbError::Other("injected mutable state commit failure".into()),
                        ));
                    }
                }
                let commit = self.commit().await;
                #[cfg(test)]
                let commit = if op == "UpdateWorkflowExecution"
                    && super::reset_signal_tests::LOSE_CONTINUE_ACK
                        .try_with(|_| ())
                        .is_ok()
                {
                    commit.and_then(|_| Err(DbError::Other("lost Continue-As-New reply".into())))
                } else if op == "DeleteWorkflowExecution"
                    && super::reset_signal_tests::LOSE_DELETE_ACK
                        .try_with(|_| ())
                        .is_ok()
                {
                    commit.and_then(|_| Err(DbError::Other("lost execution delete reply".into())))
                } else {
                    commit
                };
                commit.map_err(|e| convert_sql_error(op, "failed to commit transaction", e))?;
                Ok(v)
            }
            Err(e) => {
                if let Err(e) = self.rollback().await {
                    tracing::error!(op, error = %e, "transaction rollback error");
                }
                Err(match e {
                    E::ConditionFailed(_)
                    | E::CurrentWorkflowConditionFailed(_)
                    | E::WorkflowConditionFailed { .. }
                    | E::NamespaceAlreadyExists(_)
                    | E::ShardOwnershipLost { .. }
                    | E::Unavailable(_)
                    | E::NotFound(_)
                    | E::DeadlineExceeded(_) => e,
                    e => E::Unavailable(format!("{op}: {e}")),
                })
            }
        }
    }

    pub async fn commit(self) -> Result<(), DbError> {
        match self.inner {
            TxInner::Postgres(t) => t.commit().await,
            TxInner::MySql(t) => t.commit().await,
            TxInner::Sqlite(t) => t.commit().await,
        }
        .map_err(|e| self.db.convert(e))
    }

    pub async fn rollback(self) -> Result<(), DbError> {
        match self.inner {
            TxInner::Postgres(t) => t.rollback().await,
            TxInner::MySql(t) => t.rollback().await,
            TxInner::Sqlite(t) => t.rollback().await,
        }
        .map_err(|e| self.db.convert(e))
    }
}

impl Tx<'_> {
    pub fn dialect(&self) -> Dialect {
        self.db.dialect
    }

    /// Returns the number of rows affected. MySQL counts matched rows, as Go's client does.
    pub async fn exec(&mut self, sql: &str, args: Vec<Value>) -> Result<i64, DbError> {
        let sql = dialect_sql(self.db.dialect, sql);
        match &mut self.inner {
            TxInner::Postgres(t) => bind!(&sql, args, naive)
                .execute(&mut **t)
                .await
                .map(|r| r.rows_affected()),
            TxInner::MySql(t) => bind!(&sql, args, naive)
                .execute(&mut **t)
                .await
                .map(|r| r.rows_affected()),
            TxInner::Sqlite(t) => bind!(&sql, args, time::to_sqlite_text)
                .execute(&mut **t)
                .await
                .map(|r| r.rows_affected()),
        }
        .map(|n| n as i64)
        .map_err(|e| self.db.convert(e))
    }

    pub async fn query(&mut self, sql: &str, args: Vec<Value>) -> Result<Vec<Row>, DbError> {
        let sql = dialect_sql(self.db.dialect, sql);
        match &mut self.inner {
            TxInner::Postgres(t) => bind!(&sql, args, naive)
                .fetch_all(&mut **t)
                .await
                .map(|r| r.into_iter().map(Row::Postgres).collect()),
            TxInner::MySql(t) => bind!(&sql, args, naive)
                .fetch_all(&mut **t)
                .await
                .map(|r| r.into_iter().map(Row::MySql).collect()),
            TxInner::Sqlite(t) => bind!(&sql, args, time::to_sqlite_text)
                .fetch_all(&mut **t)
                .await
                .map(|r| r.into_iter().map(Row::Sqlite).collect()),
        }
        .map_err(|e| self.db.convert(e))
    }

    /// The first row, like Go's `GetContext`.
    pub async fn query_one(&mut self, sql: &str, args: Vec<Value>) -> Result<Row, DbError> {
        self.query(sql, args)
            .await?
            .into_iter()
            .next()
            .ok_or(DbError::NoRows)
    }
}

/// `(?, ?), (?, ?)` for `rows` rows of `columns` columns.
pub fn values(rows: usize, columns: usize) -> String {
    vec![format!("({})", placeholders(columns)); rows].join(", ")
}

pub fn placeholders(n: usize) -> String {
    vec!["?"; n].join(", ")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn closes_idle_connections() {
        let options = SqlitePoolOptions::new().max_connections(5);
        let connect = SqliteConnectOptions::new().in_memory(true);
        let (pool, limit) = connect_limited::<Sqlite>(options, connect, 2);
        for _ in 0..3 {
            let mut connections = Vec::new();
            for _ in 0..5 {
                connections.push(pool.acquire().await.unwrap());
            }
            assert_eq!(pool.size(), 5);
            for connection in &mut connections {
                // One after the other, so that each sees the idle ones before it.
                connection.return_to_pool().await;
            }
            assert_eq!((pool.size(), pool.num_idle()), (2, 2));
        }
        // Nothing keeps the pool open.
        let weak = Arc::downgrade(&limit);
        drop((pool, limit));
        assert!(weak.upgrade().is_none());
    }

    #[tokio::test]
    async fn both_postgres_plugins_have_one_store_name() {
        for plugin in ["postgres12", "postgres12_pgx"] {
            let options = PgConnectOptions::new_without_pgpass();
            let connector = Connector::Postgres(PgPoolOptions::new(), options.into(), 1);
            let db = Db::new(plugin, "temporal", connector, "");
            assert_eq!((db.plugin_name(), db.store_name()), (plugin, "postgres12"));
        }
    }

    #[test]
    fn renumbers_placeholders() {
        assert_eq!(
            renumber("a = ? AND b IN (?, ?)"),
            "a = $1 AND b IN ($2, $3)"
        );
        assert_eq!(
            renumber("a = 'it''s ok?' AND b = ?"),
            "a = 'it''s ok?' AND b = $1"
        );
        assert_eq!(values(2, 3), "(?, ?, ?), (?, ?, ?)");
    }

    #[test]
    fn error_text_matches_go() {
        assert_eq!(
            convert_common_error("GetClusterMetadata", DbError::NoRows),
            PersistenceError::NotFound(
                "GetClusterMetadata failed. Error: sql: no rows in result set ".into()
            )
        );
        assert_eq!(
            convert_sql_error("Op", "", DbError::Other("x".into())),
            PersistenceError::Unavailable("Op: x".into())
        );
    }
}
