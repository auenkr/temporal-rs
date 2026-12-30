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

- Go also refreshes when the database cannot be reached. sqlx replaces broken connections within the pool and tries
  again by itself, so Rust has no refresh to count. See "Lost connections".
- After a throttled refresh Go has no pool until the next one succeeds, and each use counts another attempt. Rust
  keeps its pool, and counts one attempt per error that asks for a refresh.
- A refresh within a second of the first connect is throttled in Go but not in Rust.
- Rust opens connections on first use, so a refresh cannot fail with `error`. Only the first connect can.
- sqlx closes connections that are idle for 10 minutes, Go does not.

So alert on growth of the refresh counters, not on equal numbers. With Rust they do not show that the database is
down, only that it refuses writes or has too many connections.

## Worker

- Go's Worker always opens two pools, `main` and `visibility` (for its scanners), and counts 2 attempts.
- Rust's Worker opens `main`. It opens `visibility` only for the opt-in scanners of build IDs and schedules, and
  then reports it like Go. Without them it has no `db_kind="visibility"` and 1 attempt, which is what happened.
- Those scanners run only with `postgres12`, databases called `temporal_scanner_eval` and
  `temporal_scanner_visibility_eval`, and no `tls` section. The embedded configuration always has that section, even
  if TLS is disabled, so the comparison removes it for the Worker (Go and Rust).

## Lost connections

The comparison ends all sessions first, then stops the database for 17 seconds and starts it again.

- All services survive, and the Frontend writes again within 2 seconds, in Go and Rust.
- Ended sessions: the pools of both replace them. Rust counts nothing. Go counts nothing
  for most services, at most 3 attempts for one (Frontend, `mysql8`).
- Restart: every Go service counts dozens of attempts, with `error` and `throttle`. Rust counts none.
- Afterwards both count idle connections that are dead already, until they want to use them. So `open` and `idle`
  can be higher than the real number, e.g. Go 11 for 1 and Rust 13 for 3 (Frontend, `mysql8`).

Attempts of each service before and after the restart, with the failures of Go afterwards:

| Plugin | Service | Go | `error` | `throttle` | Rust |
| --- | --- | --- | --- | --- | --- |
| `postgres12` | Frontend | 5 to 45 | 16 | 24 | 8 to 8 |
| `postgres12` | History | 5 to 42 | 16 | 21 | 2 to 2 |
| `postgres12` | Matching | 43 to 170 | 16 | 144 | 2 to 2 |
| `postgres12` | Worker | 2 to 41 | 16 | 22 | 2 to 2 |
| `postgres12_pgx` | Frontend | 9 to 51 | 16 | 30 | 6 to 6 |
| `postgres12_pgx` | History | 5 to 40 | 15 | 20 | 2 to 2 |
| `postgres12_pgx` | Matching | 5 to 116 | 16 | 95 | 2 to 2 |
| `postgres12_pgx` | Worker | 2 to 38 | 17 | 18 | 1 to 1 |
| `mysql8` | Frontend | 9 to 58 | 18 | 35 | 11 to 11 |
| `mysql8` | History | 2 to 41 | 17 | 21 | 2 to 2 |
| `mysql8` | Matching | 2 to 150 | 17 | 130 | 3 to 3 |
| `mysql8` | Worker | 2 to 41 | 17 | 21 | 3 to 3 |

Attempts and throttling before the restart come from the read-only step. To make Rust count the same, its pools would
have to be replaced like Go's, which changes their behaviour.

## Isolated restart comparison

On Actions only, dispatch **Store names** with `reconnect_only=true` to run `TestPoolMetrics` on
`postgres12`, `postgres12_pgx` and `mysql8`. The default remains the full four-plugin comparison.
The isolated mode skips store names, read-only writes and session termination so earlier faults cannot
inflate the baseline. It stops only the job's SQL container and defers its restart even on scrape failure.

In the artifact's `compare.log`, `TestPoolMetrics/reconnect` reports each service's attempts, error and
throttle counters without startup (`server`) series. `outage_delta` spans the pre-stop scrape to the
scrape after 17 seconds stopped; `recovery_delta` spans that scrape to one heartbeat window after a
successful namespace registration. The services are scraped sequentially, not atomically.
Require nonzero initial attempts, monotonic counters and Go refresh errors during downtime. Keep the
existing survival, write recovery, Go attempt growth, Rust zero refresh errors and pool checks. A flat
Rust counter is not proof of a healthy connection: sqlx can reconnect without refreshing the pool.
Exact counts and throttle growth are diagnostic, not parity requirements.

Rust additionally exports `persistence_sqlx_connections_created` with `service_name` and `db_kind`.
This increments on successful sqlx connection initialization (after the MySQL session setup), not
on checkout, ping, failure or pool refresh. It includes initial opens and ordinary growth, so use
the stopped-to-recovered delta in the isolated test, not the absolute value, to observe replacement.
Every main pool must grow its counter after restart. Visibility may remain unused; report its delta
without requiring traffic. This Rust-only series is outside the Go pool parity comparison.

Focused Actions runs (all three plugins passed in each):

- 52734242639 at 9525e008f: during the outage Go Frontend counted 34–38 attempts and 16–17
  errors; Rust Frontend counted neither. Both resumed writes.
- 52734547119 at 2d15e88aa: all twelve Rust service/plugin pairs opened new main connections
  without adding handle refresh attempts. Before-to-after main connection increases, ordered
  Frontend, History, Matching, Worker: postgres12 (4, 16, 3, 2), postgres12_pgx (4, 17, 3, 2),
  mysql8 (3, 10, 3, 2). Frontend already had 223–633 opens before the stop under load.
  The new counter shows recovery, not outage onset or failed connection attempts. Namespace
  registration does not establish visibility recovery; that needs a dedicated read after restart.

## Comparison

`TestPoolMetrics` in `evals/cmd/evals`, run by `.github/workflows/store-names.yml` for each SQL plugin, starts Go and
then Rust for all four services. The Rust server needs the feature `worker-batch` for that.

- Names, labels, limits and attempts after the start must be equal. The limits are not all defaults: Frontend has
  7 connections and 3 idle ones, the Worker 9 and 4, visibility of Matching is unlimited.
- Open must be idle plus in use, within the limits, and within one of the TCP connections that the process really
  has to the database (`/proc`).
- Then the database refuses writes for a while. Both must count refreshes, with known failure labels only, and work
  again afterwards. The counts are logged, not compared.
- Then connections are lost, see above. The pools must report again, with the same limits and labels.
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
- Those runs had a Go Worker and did not lose connections. The next ones do, with the same server code.
- Actions 52660080207 at 1c62430aa: on `mysql8` the pools of all services passed. Only the check after the restart
  failed, as it did not expect dead connections in the pools. On `postgres12` the Rust
  Worker refused the `tls` section.
- Actions 52662824873 at adc4729f9: all four plugins passed. The tables have its values. Both pools of the
  Worker were compared on `postgres12`, only `main` on `postgres12_pgx` and `mysql8`, and none exists on `sqlite`.
- Not tested: a network that drops packets without closing connections, a real failover, and a server with
  Elasticsearch or Cassandra.

## Found on the way, not changed

- Rust processes often have one more connection than their gauges say. It belongs to the pool of the schema check,
  whose last statement was `SELECT curr_version`. sqlx 0.8.6 `Pool::close` can miss a connection that comes back
  while it waits for the last permit, and `Server::_database` keeps that pool until the process ends. It is only
  needed for SQLite. Go closes its connection.
- The history scanner of the Rust Worker opens a pool of its own for evals, which reports nothing.
- `cargo clippy --features worker-batch` fails on main in
  `temporal-server/src/services/worker/schedule_invariants.rs:393` (`needless_update`). Therefore 52630530973
  stopped before its namespace replication tests.
