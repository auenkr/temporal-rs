# SQL connection pool metrics

Go's `DatabaseHandle` (`go/common/persistence/sql/sqlplugin/db_handle.go`, `db_metrics.go`) reports the pools of the
PostgreSQL and MySQL plugins. Rust now does the same in `rust/crates/temporal-persistence/src/sql/pool_metrics.rs`.

| Metric | Labels | Value |
| --- | --- | --- |
| `persistence_sql_max_open_conn` | `db_kind` | `maxConns`, 0 if unlimited (sqlx gets 1000 then) |
| `persistence_sql_open_conn` | `db_kind` | idle and in use |
| `persistence_sql_idle_conn` | `db_kind` | |
| `persistence_sql_in_use` | `db_kind` | |
| `persistence_session_refresh_attempts` | | first connect, and every refresh, also a throttled one |
| `persistence_session_refresh_failures` | `failure` | `throttle` (less than 1 s after the last) or `error` |

- `db_kind` is `main` or `visibility`. All have `service_name`; the pools of the startup, which only live
  shortly, count their attempts as `server`.
- Gauges are set one minute after the pool opened and then every minute, until it closes.
- SQLite has none, in Go and Rust.
- `connect` and `SqlFactory::new` report nothing. `connect_with_metrics` and `SqlFactory::with_metrics` do, and only
  the server and the visibility manager use them. The schema check at startup is silent in Go too.

## Where the counts can differ from Go

Pools behave as before, and only what really happens is counted.

- Go also refreshes when a connection is lost. sqlx replaces the connection itself, so Rust has no refresh to
  count.
- After a throttled refresh Go has no pool until the next one succeeds, and each use counts another attempt. Rust
  keeps its pool, and counts one attempt per error that asks for a refresh.
- A refresh within a second of the first connect is throttled in Go but not in Rust.
- Rust opens connections on first use, so a refresh cannot fail with `error`. Only the first connect can.
- sqlx closes connections that are idle for 10 minutes, Go does not.

So alert on growth of the refresh counters, not on equal numbers.

## Comparison

`TestPoolMetrics` in `evals/cmd/evals`, run by `.github/workflows/store-names.yml` for each SQL plugin, starts Go and
then Rust Frontend, History and Matching. The Worker stays Go.

- Names, labels, limits and attempts after the start must be equal. The limits are not all defaults: Frontend has
  7 connections and 3 idle ones, visibility of Matching is unlimited.
- Open must be idle plus in use, within the limits, and within one of the TCP connections that the process really
  has to the database (`/proc`).
- Then the database refuses writes for a while. Both must count refreshes, with known failure labels only, and work
  again afterwards. The counts are logged, not compared.
- lib/pq starts transactions with `READ WRITE`, so Go with `postgres12` still writes when only
  `default_transaction_read_only` is on; its single statements fail. pgx and Rust fail in both. This does not
  matter for a real replica, which refuses `READ WRITE`.

## Evidence

- Actions 52636325041 at aaf88a5d1: all four plugins passed. After the start every service had 2 attempts and
  `server` 2, in Go and Rust. While the database was read-only, the Frontend's attempts went from 2 to:

  | Plugin | Go | throttled | Rust | throttled |
  | --- | --- | --- | --- | --- |
  | `postgres12` | 4 | 1 | 6 | 3 |
  | `postgres12_pgx` | 4 | 1 | 6 | 3 |
  | `mysql8` | 6 | 3 | 6 | 3 |

- Actions 52631590258 at 72c03784c: `postgres12_pgx`, `mysql8` and `sqlite` passed. `postgres12` failed only in the
  read-only part, because the test expected Go's transaction to fail (see lib/pq above).
- At aaf88a5d1 CI 52636325065 passed. Worker components 52636325086 passed at the second attempt: at the first, only
  `TestRustContention/CreateWorkflow` on MySQL failed, as Rust won none of 50 races (it needs one, eight earlier runs
  had 1 to 5). The test uses pools without metrics, so this looks like chance, but the cause was not looked into.
- At c06b4bdbc, which has the same Rust code: Task queue scanner 52630530764, Shard compatibility 52630530986,
  Frontend namespace and workflow interoperability 52630530961, History CHASM handoff 52630531055, CHASM interop
  52630531010, Matching describe parity 52630530960 and History readiness lifecycle 52630530990 passed.
- Actions 52655536197 at 2a14d70eb, with main 1ef33faae merged: all four plugins passed. The other suites did not run
  again on the merged code.
- Not tested: a lost connection, and a server with Elasticsearch or Cassandra.

## Found on the way, not changed

- Rust processes often have one more connection than their gauges say. It belongs to the pool of the schema check,
  whose last statement was `SELECT curr_version`. sqlx 0.8.6 `Pool::close` can miss a connection that comes back
  while it waits for the last permit, and `Server::_database` keeps that pool until the process ends. It is only
  needed for SQLite. Go closes its connection.
- The Worker of the Rust server needs the feature `worker-batch`, so its pools were not compared. Its scanner
  opens a pool of its own for evals, which reports nothing.
- `cargo clippy --features worker-batch` fails on main in
  `temporal-server/src/services/worker/schedule_invariants.rs:393` (`needless_update`). Therefore 52630530973
  stopped before its namespace replication tests.
