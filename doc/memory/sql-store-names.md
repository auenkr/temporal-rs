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

## Comparison

`TestStoreNames` in `evals/cmd/evals`, run by `.github/workflows/store-names.yml`, starts Go services with a
Go and then a Rust Frontend on the same databases, for each PostgreSQL plugin. The two responses must be
equal except for version and membership info, and the metrics label must have the same values.

## Evidence

- Actions 52603496736 at 7418cd17e, without the fix: `postgres12` passed. With `postgres12_pgx`, Rust
  reported `postgres12_pgx` in both responses and the label, Go `postgres12`.
- Actions 52604832689 at 312062d4d, with the fix: everything matched with both plugins.
- At the same commit: 52604832901 (checks and all eval combinations), 52604832700 (Persistence suites on
  the three databases, with the cursor comparison per driver, Worker, Matching and Validation) and
  52604832767 (scanner) passed.

## Limits

- Only the Frontend was replaced, and only its metrics were read. The other services use the same manager.
- MySQL, SQLite, Elasticsearch and dual visibility were not run here. The change does not affect their names.
- The worker's scanner guards accept `postgres12` but not `postgres12_pgx` from the configuration. They
  protect disposable databases and were left alone.
