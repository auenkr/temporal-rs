//! What Go's `sqlplugin` reports about a connection pool (`db_handle.go`, `db_metrics.go`).

use std::sync::Weak;
use std::time::Duration;

use temporal_common::metrics::{Counter, CounterDef, Handler, Unit, defs, tags};
use tokio::task::AbortHandle;
use tokio::time::{Instant, MissedTickBehavior, interval_at};

use super::config::DbKind;
use super::db::Db;

const REPORT_INTERVAL: Duration = Duration::from_secs(60);
const CONNECTIONS_CREATED: CounterDef = CounterDef::new(
    "persistence_sqlx_connections_created",
    "Physical SQL connections successfully initialized, including initial pool growth.",
    Unit::None,
);

#[derive(Debug)]
pub(super) struct PoolMetrics {
    handler: Handler,
    pool: Handler,
    /// As configured: 0 is unlimited, whatever sqlx gets instead.
    max_open: u32,
}

impl PoolMetrics {
    pub(super) fn new(handler: &Handler, kind: DbKind, max_conns: i64) -> Self {
        let kind = match kind {
            DbKind::Main => "main",
            DbKind::Visibility => "visibility",
        };
        Self {
            handler: handler.clone(),
            pool: handler.with_tags(&[tags::Tag::new(tags::PERSISTENCE_DB_KIND, kind)]),
            max_open: u32::try_from(max_conns).unwrap_or(0),
        }
    }

    pub(super) fn connections_created(&self) -> Counter {
        CONNECTIONS_CREATED.with(&self.pool)
    }

    /// The first connection counts too.
    pub(super) fn refresh_attempt(&self) {
        defs::PERSISTENCE_SESSION_REFRESH_ATTEMPTS
            .with(&self.handler)
            .record(1);
    }

    pub(super) fn refresh_failure(&self, reason: &str) {
        defs::PERSISTENCE_SESSION_REFRESH_FAILURES
            .with(&self.handler)
            .record_with(1, &[tags::failure(reason)]);
    }

    pub(super) fn report(&self, open: u32, idle: usize) {
        // The two numbers are not read at the same time.
        let idle = u32::try_from(idle).unwrap_or(u32::MAX).min(open);
        for (gauge, value) in [
            (defs::PERSISTENCE_SQL_MAX_OPEN_CONN, self.max_open),
            (defs::PERSISTENCE_SQL_OPEN_CONN, open),
            (defs::PERSISTENCE_SQL_IDLE_CONN, idle),
            (defs::PERSISTENCE_SQL_IN_USE, open - idle),
        ] {
            gauge.with(&self.pool).record(value.into());
        }
    }
}

/// Reports the pool until it is dropped.
#[derive(Debug)]
pub(super) struct Reporter(AbortHandle);

impl Reporter {
    pub(super) fn start(db: Weak<Db>) -> Self {
        Self::start_every(REPORT_INTERVAL, db)
    }

    fn start_every(interval: Duration, db: Weak<Db>) -> Self {
        let task = tokio::spawn(async move {
            let mut ticks = interval_at(Instant::now() + interval, interval);
            ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
            loop {
                ticks.tick().await;
                let Some(db) = db.upgrade() else { return };
                db.report_pool();
            }
        });
        Self(task.abort_handle())
    }

    pub(super) fn stop(&self) {
        self.0.abort();
    }
}

impl Drop for Reporter {
    fn drop(&mut self) {
        self.stop();
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
    use temporal_common::metrics::{Capture, RecordedValue, Recording};
    use temporal_config::Sql;

    use super::super::config::connect_with_metrics;
    use super::super::db::Connector;
    use super::*;

    fn db(capture: &Arc<Capture>, max_conns: i64) -> Arc<Db> {
        let options = PgConnectOptions::new_without_pgpass();
        let connector = Connector::Postgres(PgPoolOptions::new(), options.into(), 1);
        let metrics = PoolMetrics::new(&capture.handler(), DbKind::Visibility, max_conns);
        Db::new("postgres12", "temporal", connector, "").reporting(metrics)
    }

    fn seen(capture: &Capture) -> Vec<(&'static str, String, RecordedValue)> {
        let tags = |r: &Recording| {
            let tags: Vec<_> = r.tags.iter().map(|(k, v)| format!("{k}={v}")).collect();
            tags.join(",")
        };
        let recordings = capture.recordings();
        recordings
            .iter()
            .map(|r| (r.name, tags(r), r.value.clone()))
            .collect()
    }

    #[tokio::test]
    async fn gauges_have_the_configured_limit() {
        for (configured, reported) in [(7, 7.0), (0, 0.0), (-1, 0.0)] {
            let capture = Arc::new(Capture::default());
            let db = db(&capture, configured);
            db.report_pool();
            let gauge = |name, value| {
                let kind = "db_kind=visibility".to_owned();
                (name, kind, RecordedValue::Gauge(value))
            };
            assert_eq!(
                seen(&capture),
                [
                    gauge("persistence_sql_max_open_conn", reported),
                    gauge("persistence_sql_open_conn", 0.0),
                    gauge("persistence_sql_idle_conn", 0.0),
                    gauge("persistence_sql_in_use", 0.0),
                ]
            );
        }
    }

    #[tokio::test]
    async fn counts_refreshes_that_come_too_soon() {
        let capture = Arc::new(Capture::default());
        let db = db(&capture, 1);
        db.refresh();
        db.refresh();
        let count = |name, tags: &str| (name, tags.to_owned(), RecordedValue::Counter(1));
        assert_eq!(
            seen(&capture),
            [
                count("persistence_session_refresh_attempts", ""),
                count("persistence_session_refresh_attempts", ""),
                count("persistence_session_refresh_failures", "failure=throttle"),
            ]
        );
    }

    #[tokio::test]
    async fn counts_a_database_that_cannot_be_reached() {
        let capture = Arc::new(Capture::default());
        let cfg = Sql {
            plugin_name: "postgres12".into(),
            database_name: "temporal".into(),
            connect_protocol: "unix".into(),
            connect_addr: "/nonexistent".into(),
            ..Sql::default()
        };
        let result = connect_with_metrics(DbKind::Main, &cfg, &capture.handler()).await;
        assert!(result.is_err());
        let count = |name, tags: &str| (name, tags.to_owned(), RecordedValue::Counter(1));
        assert_eq!(
            seen(&capture),
            [
                count("persistence_session_refresh_attempts", ""),
                count("persistence_session_refresh_failures", "failure=error"),
            ]
        );
    }

    #[tokio::test]
    async fn sqlite_reports_nothing() {
        let capture = Arc::new(Capture::default());
        let cfg = Sql {
            plugin_name: "sqlite".into(),
            database_name: "sqlite_reports_nothing".into(),
            connect_attributes: [("mode".to_owned(), "memory".to_owned())].into(),
            ..Sql::default()
        };
        let db = connect_with_metrics(DbKind::Main, &cfg, &capture.handler())
            .await
            .unwrap();
        db.report_pool();
        db.refresh();
        assert!(seen(&capture).is_empty());
    }

    #[tokio::test]
    async fn reports_until_stopped() {
        let capture = Arc::new(Capture::default());
        let db = db(&capture, 1);
        let reporter = Reporter::start_every(Duration::from_millis(1), Arc::downgrade(&db));
        while capture.recordings().len() < 8 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        reporter.stop();
        tokio::time::sleep(Duration::from_millis(5)).await;
        let count = capture.recordings().len();
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(capture.recordings().len(), count);
        // The reporters do not keep the database open.
        let weak = Arc::downgrade(&db);
        drop(db);
        assert!(weak.upgrade().is_none());
    }
}
