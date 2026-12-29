# SQL store names

Go registers the plugins `postgres12` (`lib/pq`) and `postgres12_pgx` (`pgx`), but both return the same
handle, whose `PluginName()` is always `postgres12` (`sqlplugin/postgresql/db.go`). `SqlStore.GetName()`
returns that, so with either plugin Go reports `postgres12`. MySQL and SQLite have one plugin each.

In Rust, `Db::plugin_name()` is the configured plugin and selects the driver behavior (`Driver::of` in
`sql/cursor_time.rs`). `Db::store_name()` is what the stores return from `name()`. Do not use one for the
other: a store name cannot tell `pgx` from `lib/pq`.

## Where the name can be seen

| Place | Go | Rust |
| --- | --- | --- |
| `GetClusterInfo`: `persistence_store`, `visibility_store` | `workflow_handler.go` | `workflow_handler/visibility.rs` |
| admin `DescribeCluster`: the same fields | `admin_handler.go` | `admin_handler.rs` |
| metrics label `visibility_plugin_name` | `visibility/factory.go` | `manager.rs` |
| log field when a visibility manager is created | `visibility/factory.go` | `factory.rs` |
| `DB` in the version check request to Temporal | `version_checker.go` | Rust sends no such request |

`persistence_store` is the name of the execution store. The Rust Frontend took it from the configuration
before, so changing the stores alone would not have fixed it.
Other uses in Go only compare the name with Elasticsearch's, or treat both PostgreSQL names alike.

## Pool metrics: a gap

With PostgreSQL and MySQL, Go's `DatabaseHandle` counts connects and reconnects, and reports the pool every
minute with the label `db_kind` (`main` or `visibility`). Rust defines these metrics in
`temporal-common/src/metrics/defs.rs` and records none of them, so dashboards built on them are empty:

- `persistence_sql_max_open_conn`, `persistence_sql_open_conn`, `persistence_sql_idle_conn` and
  `persistence_sql_in_use`, for both kinds
- `persistence_session_refresh_attempts`, and `persistence_session_refresh_failures` after a failure

Go's SQLite plugin has no such handle and reports none, like Rust. To close the gap, `Db` in
`sql/db.rs` needs a metrics handler and the kind of database. Not done.

## Comparison

`TestStoreNames` in `evals/cmd/evals`, run by `.github/workflows/store-names.yml` in one job per SQL plugin,
starts Go services with a Go and then a Rust Frontend on the same databases. SQLite uses two files that the
four processes share.

- The two responses must be equal except for version and membership info.
- Listing executions must produce the same visibility metrics with the same store and database labels.
- The pool metrics must have the same names and kinds. While Rust has none, that part is skipped, not passed.
  Once Rust reports any, they must all match.

## Evidence

- Actions 52603496736 at 7418cd17e, without the fix: `postgres12` passed. With `postgres12_pgx`, Rust
  reported `postgres12_pgx` in both responses and the label, Go `postgres12`.
- Actions 52604832689 at 312062d4d, with the fix: everything matched with both PostgreSQL plugins.
- At the same commit: 52604832901 (checks and all eval combinations), 52604832700 (Persistence suites on
  the three databases, with the cursor comparison per driver, Worker, Matching and Validation) and
  52604832767 (scanner) passed.
- Actions 52620273829 at 7b1eb4361: `postgres12`, `postgres12_pgx`, `mysql8` and `sqlite` matched in both
  responses and the visibility metrics. SQLite had no pool metrics in Go or Rust. For the other three plugins Go
  had nine (four gauges for two kinds, and the attempts), Rust none.

## Limits

- Only the Frontend was replaced, and only its metrics were read. The other services use the same manager.
- Names and labels of metrics are compared, not their values. Error metrics did not occur.
- Elasticsearch, Cassandra and dual visibility were not run.
- The worker's scanner guards accept `postgres12` but not `postgres12_pgx` from the configuration. They
  protect disposable databases and were left alone.
