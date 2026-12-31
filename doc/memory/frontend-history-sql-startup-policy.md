# PostgreSQL refusal during History startup

## Decision

Keep the existing server behavior for service interchange. Both binaries withhold readiness until schema verification succeeds, fail startup on a sustained refusal and preserve the same signal across supervised replacement. The process lifecycle differs during a short outage. A supervisor that requires an immediate exit to initiate failover cannot assume identical timing. No such exit deadline is configured in this fixture. Reducing the shared SQL pool timeout would also affect normal operations and could discard the observed in-process recovery.

## Why the timing differs

The harness starts the server binary directly with postgres12, explicit database names and loopback TCP. The pinned Go Docker entrypoint also ends in exec temporal-server start. The SQL template sets pool size, idle count and connection lifetime. Connection lifetime does not determine how long startup waits for an available connection. The connectTimeout field in the Rust persistence configuration belongs to Cassandra. No SQL acquisition timeout or startup retry loop is configured here. Rust's PostgreSQL option parser treats the Go driver attribute connect_timeout as unsupported tuning. The fixture does not set it.

- Pinned Go 6f1263af4e13f70502187053004d4680d582e043 calls VerifyCompatibleVersion from temporal/fx.go before starting services. The [SQL version check](../../go/common/persistence/sql/version_checker.go) opens an admin handle. The [handle](../../go/common/persistence/sql/sqlplugin/db_handle.go) immediately attempts a connection and suppresses another refresh within one second. A refused local connection leaves no usable handle for the schema read. Startup returns an error without waiting for that interval.
- Rust [Server::new](../../rust/crates/temporal-server/src/startup/mod.rs) awaits [verify_versions](../../rust/crates/temporal-server/src/startup/persistence.rs) before service startup. The [SQL connector](../../rust/crates/temporal-persistence/src/sql/config.rs) uses PgPoolOptions::new and performs SELECT 1 against a lazy pool before checking schema versions. SQLx 0.8.6 [defaults acquisition to 30 seconds](https://github.com/launchbadge/sqlx/blob/v0.8.6/sqlx-core/src/pool/options.rs) and [retries ConnectionRefused](https://github.com/launchbadge/sqlx/blob/v0.8.6/sqlx-core/src/pool/inner.rs#L323-L392) with exponential backoff starting at 10 ms. The cap is one fifth of the remaining budget at connection-loop entry. This deadline applies to an acquisition, not the entire startup sequence. No History-specific delay is involved.

## Evidence and orchestration

The [17-second outage](frontend-rolling-early-history.md) required a relaunch for all four Go replacements. All four Rust replacements recovered on the original PID. [Focused Actions 53013135157](https://github.com/auenkr/temporal-rs/actions/runs/53013135157) on 64a17d664 from 5394e73d8 extended the outage to 35 seconds. Select startup_timeout alone in Frontend rolling network. The [artifact](https://github.com/auenkr/temporal-rs/actions/runs/53013135157/artifacts/18350179554) includes startup logs and relay evidence.

| Replacement | Exit after launch | Exit status | SQL validation to cluster ready after relaunch |
| --- | --- | --- | --- |
| Go | 32–34 ms | 1 in 4/4 | 18.374–53.711 s |
| Rust | 30.007–30.008 s | 1 in 4/4 | 18.371–23.765 s |

All 348 named health probes per trial were unreachable during the outage. Both implementations failed the schema check. Rust reported pool timeout. After PostgreSQL WAL recovery and SQL validation each trial used one new History process. Both Frontends agreed on membership and reread checks found the original event 3 before retry. All eight workflows completed with exactly one signal and no request ID or event cursor change on retry. The full fault-to-reread interval was 54.288–89.618 seconds. The relaunch measurement includes peer readiness and membership convergence.

Gate startup on SQL availability when feasible. Supervise nonzero exits with backoff, use service readiness for routing, and allow for pool acquisition and subsequent membership convergence when setting startup probe budgets. Do not treat process existence as readiness or use the 30-second acquisition deadline as an end-to-end recovery bound. These observations cover connection refusal in an isolated runner, preserved storage and explicit same-ID retry after recovery. They do not characterize unreachable networks that silently drop packets or other SQL drivers.
