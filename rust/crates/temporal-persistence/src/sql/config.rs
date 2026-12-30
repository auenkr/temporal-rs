//! Turns the `sql` section of the server configuration into connection options.
//!
//! Go passes most connect attributes on to its drivers, whose options differ from sqlx's. An
//! attribute that sqlx cannot honour is an error here, never ignored, unless it only tunes the Go
//! driver.

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::fmt::Display;
use std::str::FromStr;
use std::sync::{Arc, LazyLock, Weak};
use std::time::Duration;

use sqlx::Executor as _;
use sqlx::mysql::{MySqlConnectOptions, MySqlPoolOptions, MySqlSslMode};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions, PgSslMode};
use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};
use temporal_common::metrics::{Counter, Handler};
use temporal_config::{Sql, Tls};

use super::db::{Connector, Db, Dialect, convert_sql_error};
use super::pool_metrics::PoolMetrics;
use crate::error::{PersistenceError, Result};

/// Which of the two schemas a database holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DbKind {
    Main,
    Visibility,
}

/// Go does not limit connections when `maxConns` is 0, but sqlx needs a number.
const UNLIMITED_CONNECTIONS: u32 = 1000;
/// Of Go's `database/sql`.
const DEFAULT_IDLE_CONNECTIONS: usize = 2;
/// The databases Go tries when no name is configured.
const DEFAULT_POSTGRES_DATABASES: [&str; 2] = ["postgres", "defaultdb"];

const SQLITE_MAIN_SCHEMA: &str =
    include_str!("../../../../../go/schema/sqlite/v3/temporal/schema.sql");
const SQLITE_VISIBILITY_SCHEMA: &str =
    include_str!("../../../../../go/schema/sqlite/v3/visibility/schema.sql");

fn other(message: impl Display) -> PersistenceError {
    PersistenceError::Other(message.to_string())
}

fn unsupported(what: impl Display) -> PersistenceError {
    PersistenceError::Unimplemented(format!("{what} is not supported by the Rust SQL stores"))
}

/// Opens a connection pool and checks that the database answers.
pub async fn connect(kind: DbKind, cfg: &Sql) -> Result<Arc<Db>> {
    open(kind, cfg, None).await
}

/// Like [`connect`], and reports the pool to `metrics`. As in Go, SQLite has nothing to report.
pub async fn connect_with_metrics(kind: DbKind, cfg: &Sql, metrics: &Handler) -> Result<Arc<Db>> {
    open(kind, cfg, Some(metrics)).await
}

async fn open(kind: DbKind, cfg: &Sql, metrics: Option<&Handler>) -> Result<Arc<Db>> {
    if cfg.password_command.is_some() {
        // Go runs the command again for each new connection, which sqlx has no hook for.
        return Err(unsupported("passwordCommand"));
    }
    match cfg.plugin_name.as_str() {
        "postgres12" | "postgres12_pgx" | "mysql8" => {}
        "sqlite" => return connect_sqlite(cfg).await,
        name => {
            return Err(other(format!(
                "not supported plugin {name}, only supported: [mysql8 postgres12 postgres12_pgx sqlite]"
            )));
        }
    }
    let Some(metrics) = metrics else {
        return connect_server(kind, cfg, None).await.map(Arc::new);
    };
    let metrics = PoolMetrics::new(metrics, kind, cfg.max_conns);
    metrics.refresh_attempt();
    match connect_server(kind, cfg, Some(metrics.connections_created())).await {
        Ok(db) => Ok(db.reporting(metrics)),
        Err(e) => {
            metrics.refresh_failure("error");
            Err(e)
        }
    }
}

/// For PostgreSQL and MySQL.
async fn connect_server(kind: DbKind, cfg: &Sql, created: Option<Counter>) -> Result<Db> {
    if cfg.plugin_name == "mysql8" {
        let (options, session) = mysql(kind, cfg)?;
        let pool = MySqlPoolOptions::new()
            .max_connections(max_connections(cfg, UNLIMITED_CONNECTIONS)?)
            .max_lifetime(max_lifetime(cfg))
            .after_connect(move |conn, _| {
                let session = session.clone();
                let created = created.clone();
                Box::pin(async move {
                    conn.execute(session.as_str()).await?;
                    if let Some(counter) = created {
                        counter.record(1);
                    }
                    Ok(())
                })
            });
        return checked(cfg, Connector::MySql(pool, options.into(), max_idle(cfg))).await;
    }
    let mut pool = pg_pool(cfg)?;
    if let Some(counter) = created {
        pool = pool.after_connect(move |_, _| {
            counter.record(1);
            Box::pin(async { Ok(()) })
        });
    }
    if !cfg.database_name.is_empty() {
        let options = postgres(cfg, &cfg.database_name)?;
        let connector = Connector::Postgres(pool, options.into(), max_idle(cfg));
        return checked(cfg, connector).await;
    }
    let mut errors = Vec::new();
    for name in DEFAULT_POSTGRES_DATABASES {
        let options = postgres(cfg, name)?;
        let connector = Connector::Postgres(pool.clone(), options.into(), max_idle(cfg));
        match checked(cfg, connector).await {
            Ok(db) => return Ok(db),
            Err(e) => errors.push(e.to_string()),
        }
    }
    Err(PersistenceError::Unavailable(format!(
        "unable to connect to DB, tried default DB names: {}, errors: [{}]",
        DEFAULT_POSTGRES_DATABASES.join(","),
        errors.join(" ")
    )))
}

async fn checked(cfg: &Sql, connector: Connector) -> Result<Db> {
    let db = Db::new(&cfg.plugin_name, &cfg.database_name, connector, "");
    ping(&db).await?;
    Ok(db)
}

async fn ping(db: &Db) -> Result<()> {
    db.query("SELECT 1", Vec::new())
        .await
        .map_err(|e| convert_sql_error("connect", "unable to connect to DB", e))?;
    Ok(())
}

fn max_connections(cfg: &Sql, default: u32) -> Result<u32> {
    if cfg.max_conns <= 0 {
        return Ok(default);
    }
    u32::try_from(cfg.max_conns)
        .map_err(|_| other(format!("maxConns {} is too large", cfg.max_conns)))
}

/// How many idle connections stay open. The others are closed once they are not used anymore.
fn max_idle(cfg: &Sql) -> usize {
    match usize::try_from(cfg.max_idle_conns) {
        Ok(0) | Err(_) => DEFAULT_IDLE_CONNECTIONS,
        Ok(max) => max,
    }
}

fn max_lifetime(cfg: &Sql) -> Option<Duration> {
    let lifetime = cfg.max_conn_lifetime.to_std();
    (!lifetime.is_zero()).then_some(lifetime)
}

fn pg_pool(cfg: &Sql) -> Result<PgPoolOptions> {
    Ok(PgPoolOptions::new()
        .max_connections(max_connections(cfg, UNLIMITED_CONNECTIONS)?)
        .max_lifetime(max_lifetime(cfg)))
}

/// Trims names and values; two names that only differ in spaces are an error.
fn attributes(cfg: &Sql) -> Result<BTreeMap<String, String>> {
    let mut attributes = BTreeMap::<String, String>::new();
    for (key, value) in &cfg.connect_attributes {
        let (key, value) = (key.trim(), value.trim());
        if let Some(first) = attributes.get(key).filter(|v| !v.is_empty()) {
            return Err(other(format!(
                "duplicate connection attr: {key}:{first}, {key}:{value}"
            )));
        }
        attributes.insert(key.into(), value.into());
    }
    Ok(attributes)
}

fn parse<T: FromStr<Err: Display>>(key: &str, value: &str) -> Result<T> {
    value
        .parse()
        .map_err(|e| other(format!("invalid connection attr {key}:{value}: {e}")))
}

/// Splits `host:port`; an IPv6 host is in brackets.
fn host_port(addr: &str, default_port: u16) -> Result<(String, u16)> {
    if addr.contains(',') {
        return Err(unsupported(format!("the host list {addr:?}")));
    }
    let (host, port) = match addr.rsplit_once(':') {
        Some((host, port)) if !port.ends_with(']') => (host, parse("port", port)?),
        _ => (addr, default_port),
    };
    let host = host
        .strip_prefix('[')
        .and_then(|h| h.strip_suffix(']'))
        .unwrap_or(host);
    Ok((host.into(), port))
}

fn enabled_tls(cfg: &Sql) -> Option<&Tls> {
    cfg.tls.as_ref().filter(|tls| tls.enabled)
}

/// Fills in the `ssl*` attributes from the TLS section, with Go's precedence and errors.
fn postgres_tls(cfg: &Sql, attributes: &mut BTreeMap<String, String>) -> Result<()> {
    let is_set = |attributes: &BTreeMap<String, String>, key: &str| {
        attributes.get(key).is_some_and(|v| !v.is_empty())
    };
    let Some(tls) = enabled_tls(cfg) else {
        if !is_set(attributes, "sslmode") {
            attributes.insert("sslmode".into(), "disable".into());
        }
        return Ok(());
    };
    if !is_set(attributes, "sslmode") {
        let mode = if tls.enable_host_verification {
            "verify-full"
        } else {
            "require"
        };
        attributes.insert("sslmode".into(), mode.into());
    }
    if !is_set(attributes, "sslrootcert") && !tls.ca_file.is_empty() {
        attributes.insert("sslrootcert".into(), tls.ca_file.clone());
    }
    let error = |m: &str| Err(other(format!("failed to build postgresql DSN: {m}")));
    match (is_set(attributes, "sslcert"), is_set(attributes, "sslkey")) {
        (true, true) => {}
        (true, false) => {
            return error("sslcert connectAttribute is set but sslkey is not set");
        }
        (false, true) => {
            return error("sslkey connectAttribute is set but sslcert is not set");
        }
        (false, false) => match (tls.cert_file.is_empty(), tls.key_file.is_empty()) {
            (true, true) => {}
            (true, false) => return error("TLS keyFile is set but TLS certFile is not set"),
            (false, true) => return error("TLS certFile is set but TLS keyFile is not set"),
            (false, false) => {
                attributes.insert("sslkey".into(), tls.key_file.clone());
                attributes.insert("sslcert".into(), tls.cert_file.clone());
            }
        },
    }
    Ok(())
}

fn postgres(cfg: &Sql, database: &str) -> Result<PgConnectOptions> {
    const DEFAULT_PORT: u16 = 5432;
    let mut attributes = attributes(cfg)?;
    postgres_tls(cfg, &mut attributes)?;

    let mut options = PgConnectOptions::new_without_pgpass()
        .username(&cfg.user)
        .password(&cfg.password)
        .database(database);

    let host = attributes.remove("host");
    let addr = cfg.connect_addr.as_str();
    let (mut target, port) = if cfg.connect_protocol != "unix" {
        host_port(addr, DEFAULT_PORT)?
    } else if addr.starts_with('/') {
        (addr.into(), DEFAULT_PORT)
    } else if host.is_some() {
        let addr = if addr == "@" { "" } else { addr };
        host_port(addr, DEFAULT_PORT)?
    } else {
        return Err(other(
            "for a Unix connection, set connectAddr to the absolute PostgreSQL socket directory, for example /run/postgresql",
        ));
    };
    if let Some(host) = host {
        target = host;
    }
    options = if target.starts_with('/') {
        options.socket(&target)
    } else {
        options.host(&target)
    };
    options = options.port(match attributes.remove("port") {
        Some(port) => parse("port", &port)?,
        None => port,
    });

    let has_ca = attributes.get("sslrootcert").is_some_and(|v| !v.is_empty());
    for (key, value) in &attributes {
        options = match key.as_str() {
            "sslmode" => options.ssl_mode(match parse(key, value)? {
                // As in libpq, a given CA is checked even if verification was not asked for.
                PgSslMode::Require if has_ca => PgSslMode::VerifyCa,
                mode => mode,
            }),
            "sslrootcert" | "sslcert" | "sslkey" if value.is_empty() => options,
            "sslrootcert" => options.ssl_root_cert(value),
            "sslcert" => options.ssl_client_cert(value),
            "sslkey" => options.ssl_client_key(value),
            "application_name" => options.application_name(value),
            "statement_cache_capacity" => options.statement_cache_capacity(parse(key, value)?),
            // Client settings of lib/pq and pgx without an equivalent.
            "binary_parameters"
            | "connect_timeout"
            | "default_query_exec_mode"
            | "description_cache_capacity"
            | "krbspn"
            | "krbsrvname"
            | "passfile"
            | "require_auth"
            | "service"
            | "servicefile"
            | "sslinline"
            | "sslnegotiation"
            | "sslpassword"
            | "sslsni"
            | "target_session_attrs" => {
                return Err(unsupported(format!("the connect attribute {key}")));
            }
            // The rest are server settings.
            _ => options.options([(key, escape_option(value))]),
        };
    }
    Ok(options)
}

/// The server splits startup options at spaces.
fn escape_option(value: &str) -> String {
    value.replace('\\', "\\\\").replace(' ', "\\ ")
}

/// Returns the options and the statement that prepares each new session.
fn mysql(kind: DbKind, cfg: &Sql) -> Result<(MySqlConnectOptions, String)> {
    let mut options = MySqlConnectOptions::new()
        .username(&cfg.user)
        .password(&cfg.password)
        .database(&cfg.database_name)
        // Go leaves the server's time zone and SQL mode alone.
        .timezone(None)
        .pipes_as_concat(false)
        .no_engine_substitution(false);
    options = match cfg.connect_protocol.as_str() {
        "" | "tcp" | "tcp4" | "tcp6" => {
            let (host, port) = host_port(&cfg.connect_addr, 3306)?;
            options.host(&host).port(port)
        }
        "unix" => options.socket(&cfg.connect_addr),
        protocol => return Err(unsupported(format!("the connect protocol {protocol:?}"))),
    };

    let mut tls_mode = "";
    let mut session = BTreeMap::new();
    for (key, value) in &cfg.connect_attributes {
        let name = key.trim().to_lowercase();
        if name == "transaction_isolation" || name == "tx_isolation" {
            let value = value.trim().to_lowercase();
            if !value.is_empty() {
                let quoted = if value.starts_with('\'') {
                    value
                } else {
                    format!("'{value}'")
                };
                session.insert(name, quoted);
            }
            continue;
        }
        options = match key.as_str() {
            "interpolateParams" if kind == DbKind::Visibility => {
                return Err(other(
                    "interpolateParams is not supported for mysql visibility stores",
                ));
            }
            // Go sets these itself, or they only tune its driver.
            "allowNativePasswords"
            | "checkConnLiveness"
            | "clientFoundRows"
            | "interpolateParams"
            | "multiStatements"
            | "parseTime"
            | "rejectReadOnly" => options,
            "charset" => options.charset(value),
            "collation" => options.collation(value),
            "allowCleartextPasswords" => options.enable_cleartext_plugin(parse(key, value)?),
            "tls" => {
                tls_mode = value;
                options
            }
            "allowAllFiles"
            | "allowFallbackToPlaintext"
            | "allowOldPasswords"
            | "columnsWithAlias"
            | "compress"
            | "connectionAttributes"
            | "loc"
            | "maxAllowedPacket"
            | "readTimeout"
            | "serverPubKey"
            | "timeTruncate"
            | "timeout"
            | "writeTimeout" => {
                return Err(unsupported(format!("the connect attribute {key}")));
            }
            _ => {
                session.insert(key.clone(), value.clone());
                options
            }
        };
    }
    if !session.contains_key("transaction_isolation") && !session.contains_key("tx_isolation") {
        session.insert("transaction_isolation".into(), "'READ-COMMITTED'".into());
    }
    let session: Vec<_> = session.iter().map(|(k, v)| format!("{k} = {v}")).collect();
    let options = mysql_tls(cfg, tls_mode, options)?;
    Ok((options, format!("SET {}", session.join(", "))))
}

fn mysql_tls(cfg: &Sql, mode: &str, options: MySqlConnectOptions) -> Result<MySqlConnectOptions> {
    let tls = enabled_tls(cfg);
    match (mode, tls) {
        ("" | "false", None) | ("false", Some(_)) => Ok(options.ssl_mode(MySqlSslMode::Disabled)),
        ("true", _) => Ok(options.ssl_mode(MySqlSslMode::VerifyIdentity)),
        ("skip-verify", _) => Ok(options.ssl_mode(MySqlSslMode::Required)),
        ("preferred", _) => Ok(options.ssl_mode(MySqlSslMode::Preferred)),
        ("" | "tls-custom", Some(tls)) => {
            let mut options = options;
            if tls.enable_host_verification {
                if !tls.server_name.is_empty() && tls.server_name != options.get_host() {
                    return Err(unsupported("a tls.serverName other than the host"));
                }
                options = options.ssl_mode(MySqlSslMode::VerifyIdentity);
            } else {
                options = options.ssl_mode(MySqlSslMode::Required);
            }
            if !tls.ca_file.is_empty() {
                options = options.ssl_ca(&tls.ca_file);
            }
            if !tls.cert_file.is_empty() && !tls.key_file.is_empty() {
                options = options
                    .ssl_client_cert(&tls.cert_file)
                    .ssl_client_key(&tls.key_file);
            }
            Ok(options)
        }
        (mode, _) => Err(other(format!(
            "invalid value / unknown config name: {mode}"
        ))),
    }
}

/// Open SQLite databases. The stores of one process share a pool, as they would otherwise lock
/// each other out, or see different databases in memory.
static SQLITE: LazyLock<tokio::sync::Mutex<HashMap<String, Weak<Db>>>> =
    LazyLock::new(Default::default);

async fn connect_sqlite(cfg: &Sql) -> Result<Arc<Db>> {
    let key = format!("{:?} {:?}", cfg.database_name, attributes(cfg)?);
    let mut open = SQLITE.lock().await;
    if let Some(db) = open.get(&key).and_then(Weak::upgrade) {
        return Ok(db);
    }
    let (options, begin) = sqlite(cfg)?;
    let attribute = |key: &str| cfg.connect_attributes.get(key).map(String::as_str);
    let in_memory = attribute("mode") == Some("memory");

    let max_connections = max_connections(cfg, 1)?;
    let wal = attribute("journal_mode").is_some_and(|m| m.eq_ignore_ascii_case("wal"));
    if max_connections > 1 && !wal {
        tracing::warn!(
            max_connections,
            "SQLite maxConns > 1 without WAL mode (journal_mode=wal) may cause 'database is locked' errors. Consider enabling WAL mode via connectAttributes."
        );
    }
    let mut pool = SqlitePoolOptions::new()
        .max_connections(max_connections)
        .max_lifetime(max_lifetime(cfg));
    if in_memory {
        // The database is gone when its last connection closes.
        pool = pool.idle_timeout(None);
    }
    let connector = Connector::Sqlite(pool, options.into());
    let db = Db::new(&cfg.plugin_name, &cfg.database_name, connector, begin);
    ping(&db).await?;
    if in_memory || attribute("setup") == Some("true") {
        for schema in [SQLITE_MAIN_SCHEMA, SQLITE_VISIBILITY_SCHEMA] {
            match db.exec_script(schema).await {
                Ok(()) => {}
                // Go stops at the first table that exists.
                Err(e) if !in_memory && e.to_string().contains("already exists") => break,
                Err(e) => return Err(other(format!("error executing schema: {e}"))),
            }
        }
    }
    let db = Arc::new(db);
    open.retain(|_, db| db.strong_count() > 0);
    open.insert(key, Arc::downgrade(&db));
    Ok(db)
}

/// Returns the options and how to begin a transaction.
fn sqlite(cfg: &Sql) -> Result<(SqliteConnectOptions, &'static str)> {
    let mut options = SqliteConnectOptions::new()
        .filename(&cfg.database_name)
        .create_if_missing(true);
    // Reserves the writer before reading, so that a transaction never writes from a stale snapshot.
    let mut begin = "BEGIN IMMEDIATE";
    for (key, value) in attributes(cfg)? {
        options = match (key.as_str(), value.as_str()) {
            ("_txlock", "immediate") | ("setup", _) => options,
            ("_txlock", "deferred") => {
                begin = "BEGIN DEFERRED";
                options
            }
            ("_txlock", "exclusive") => {
                begin = "BEGIN EXCLUSIVE";
                options
            }
            ("cache", "shared") => options.shared_cache(true),
            ("cache", "private") => options.shared_cache(false),
            ("mode", "memory") => options.in_memory(true),
            ("mode", "ro") => options.read_only(true),
            ("mode", "rw") => options.create_if_missing(false),
            ("mode", "rwc") => options,
            ("immutable", value) => options.immutable(matches!(value, "1" | "true" | "yes" | "on")),
            ("vfs", vfs) => options.vfs(vfs.to_owned()),
            ("_txlock" | "cache" | "mode" | "modeof" | "nolock" | "psow", value) => {
                return Err(unsupported(format!("the connect attribute {key}={value}")));
            }
            _ => options.pragma(key, value),
        };
    }
    Ok((options, begin))
}

impl Db {
    /// Fails if the installed schema is older than the one these stores were written for.
    pub async fn verify_version(&self, kind: DbKind) -> Result<()> {
        // The same for PostgreSQL and MySQL.
        let expected = match kind {
            DbKind::Main => "1.19",
            DbKind::Visibility => "1.16",
        };
        if self.dialect() == Dialect::Sqlite {
            return Ok(());
        }
        let name = self.database_name();
        let actual = self
            .query_one(
                "SELECT curr_version from schema_version where version_partition=0 and db_name=?",
                super::db::args![name],
            )
            .await
            .and_then(|row| row.string(0))
            .map_err(|e| {
                other(format!(
                    "unable to read DB schema version keyspace/database: {name} error: {e}"
                ))
            })?;
        if version(&actual) < version(expected) {
            return Err(other(format!(
                "version mismatch for keyspace/database: {name:?}. Expected version: {expected} cannot be greater than Actual version: {actual}"
            )));
        }
        Ok(())
    }
}

/// `1.19` or `v1.19.0`. Go also treats an invalid version as 0.
fn version(text: &str) -> [u64; 3] {
    let text = text.trim();
    let mut parts = text.strip_prefix('v').unwrap_or(text).split('.');
    let parsed = [(); 3].map(|()| parts.next().map_or(Some(0), |p| p.parse().ok()));
    match parsed {
        [Some(a), Some(b), Some(c)] => [a, b, c],
        _ => [0; 3],
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config(addr: &str, protocol: &str, attributes: &[(&str, &str)]) -> Sql {
        Sql {
            user: "u".into(),
            password: "p".into(),
            database_name: "d".into(),
            connect_addr: addr.into(),
            connect_protocol: protocol.into(),
            connect_attributes: attributes
                .iter()
                .map(|(k, v)| ((*k).into(), (*v).into()))
                .collect(),
            ..Sql::default()
        }
    }

    #[test]
    fn postgres_addresses() {
        let open = |addr, protocol, attributes: &[(&str, &str)]| {
            postgres(&config(addr, protocol, attributes), "d")
        };
        let options = open("[::1]:55", "tcp", &[]).unwrap();
        assert_eq!((options.get_host(), options.get_port()), ("::1", 55));
        assert!(matches!(options.get_ssl_mode(), PgSslMode::Disable));
        let options = open("db", "tcp", &[]).unwrap();
        assert_eq!((options.get_host(), options.get_port()), ("db", 5432));

        let socket = |addr, attributes: &[(&str, &str)]| {
            let options = open(addr, "unix", attributes).unwrap();
            (
                options.get_socket().unwrap().to_str().unwrap().to_owned(),
                options.get_port(),
            )
        };
        assert_eq!(socket("/run/pg", &[]), ("/run/pg".into(), 5432));
        assert_eq!(socket("/run/pg", &[("host", "/x")]), ("/x".into(), 5432));
        assert_eq!(socket("@", &[("host", "/x")]), ("/x".into(), 5432));
        assert_eq!(socket("h:7", &[("host", "/x")]), ("/x".into(), 7));
        assert!(open("@", "unix", &[]).is_err());
        assert!(open("a:1,b:2", "tcp", &[]).is_err());
    }

    #[test]
    fn postgres_attributes() {
        let open = |attributes: &[(&str, &str)]| postgres(&config("db:1", "tcp", attributes), "d");
        let options = open(&[(" search_path ", "a b"), ("application_name", "t")]).unwrap();
        assert_eq!(options.get_options(), Some("-c search_path=a\\ b"));
        assert_eq!(options.get_application_name(), Some("t"));
        assert!(open(&[("a", "1"), (" a", "2")]).is_err());
        assert!(open(&[("require_auth", "none")]).is_err());
    }

    #[test]
    fn postgres_tls_modes() {
        let open = |attributes: &[(&str, &str)], tls: Tls| {
            let tls = Some(Tls {
                enabled: true,
                ..tls
            });
            let cfg = Sql {
                tls,
                ..config("db:1", "tcp", attributes)
            };
            postgres(&cfg, "d").map(|o| o.get_ssl_mode())
        };
        let verify = Tls {
            enable_host_verification: true,
            ..Tls::default()
        };
        assert!(matches!(open(&[], verify), Ok(PgSslMode::VerifyFull)));
        assert!(matches!(open(&[], Tls::default()), Ok(PgSslMode::Require)));
        let ca = Tls {
            ca_file: "ca".into(),
            ..Tls::default()
        };
        assert!(matches!(open(&[], ca), Ok(PgSslMode::VerifyCa)));
        let key = Tls {
            key_file: "k".into(),
            ..Tls::default()
        };
        assert_eq!(
            open(&[], key).unwrap_err().to_string(),
            "failed to build postgresql DSN: TLS keyFile is set but TLS certFile is not set"
        );
        assert_eq!(
            open(&[("sslcert", "c")], Tls::default())
                .unwrap_err()
                .to_string(),
            "failed to build postgresql DSN: sslcert connectAttribute is set but sslkey is not set"
        );
    }

    #[test]
    fn mysql_sessions() {
        let session = |attributes: &[(&str, &str)]| {
            let (_, session) = mysql(DbKind::Main, &config("db", "tcp", attributes)).unwrap();
            session
        };
        let default = "SET transaction_isolation = 'READ-COMMITTED'";
        assert_eq!(session(&[]), default);
        assert_eq!(session(&[("tx_isolation", " ")]), default);
        assert_eq!(
            session(&[(" TX_Isolation", "Repeatable-Read"), ("parseTime", "x")]),
            "SET tx_isolation = 'repeatable-read'"
        );
        let cfg = config("db", "tcp", &[("interpolateParams", "true")]);
        assert!(mysql(DbKind::Visibility, &cfg).is_err());
    }

    #[test]
    fn expected_versions_match_go() {
        for source in [
            include_str!("../../../../../go/schema/postgresql/v12/version.go"),
            include_str!("../../../../../go/schema/mysql/v8/version.go"),
        ] {
            assert!(source.contains("const Version = \"1.19\""));
            assert!(source.contains("const VisibilityVersion = \"1.16\""));
        }
        assert!(version("1.9") < version("v1.19.0"));
        assert_eq!(version("x"), [0; 3]);
    }

    #[tokio::test]
    async fn sqlite_in_memory_installs_the_schema_once() {
        let cfg = Sql {
            plugin_name: "sqlite".into(),
            ..config("", "", &[("mode", "memory")])
        };
        let first = connect(DbKind::Main, &cfg).await.unwrap();
        let second = connect(DbKind::Visibility, &cfg).await.unwrap();
        assert!(Arc::ptr_eq(&first, &second));
        let rows = first.query("SELECT * FROM shards", Vec::new()).await;
        assert_eq!(rows.unwrap().len(), 0);
    }
}
