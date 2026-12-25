# Combined Worker integration

Base 05937457 includes M5 namespace replication and History suppression. Merge 55af61ee for DLQ, activity cancellation and pagination, then 954813fe for parent-close, global registration and scanner recovery. Preserve those branches independently.

The CLI uses the same worker-batch feature gate as service startup. Namespace replication remains an independent opt-in with TEMPORAL_WORKER_NAMESPACE_REPLICATION=true. Every host in that Worker ring must support replication. The namespace manager runs either the dedicated batch namespace or the isolated global eval namespace. Both together are rejected. Scanner registration still needs explicit opt-in, SQL and enabled dynamic config. Its comparison gets a disposable database. There is no general production Worker registration.

Worker compatibility builds all six fixture binaries together. It checks parent-close, both cancellation SDKs, paginated writes, DLQ RPCs and handoffs, global owners, cron replay, scheduling, deployment and batch recovery. The scanner matrix owns separate databases for each SQL backend. Namespace handoffs use namespace-replication.yml with no inputs. The separate official_sdk eval compares the official Rust client against Go and Rust Frontend. Full CI also verifies that unsupported Rust Worker selection fails.

## Exact head verification

All ten Actions workflows passed on d9a4c3c20edcc97f946c4d9982f2d96694512135. The verified branch is worker/m3-combined-global.

- CI 51750630520 passed the full production comparison matrix. The negative check still rejects general Rust Worker selection.
- Worker components 51750630544, [SDK job](https://github.com/auenkr/temporal-rs/actions/runs/51750630544/job/159983537806), passed both DLQ takeover and jobs comparisons on each History, DLQ History RPCs, parent-close, activity cancellation, official Rust and Go worker replay and fresh queries on each History, global ownership, both cron runs, schedule takeover, deployment drainage and batch recovery. Pagination matched at 8 to 13 events over three pages while running and 14 to 16 over five pages while closing.
- Task queue scanner 51750630486 passed 17/17 including server lifecycle, graceful handoffs and killed-worker recovery on PostgreSQL and MySQL.
- Namespace replication 51750630726 passed Go to Rust to Go ownership and DLQ comparisons. Official SDK eval 51750660831 passed ten iterations each against Go and Rust Frontend.
- Client interop 51750630663, History CHASM 51750630635, Frontend interoperability 51750630622, shard compatibility 51750630443 and formatting 51750630642 passed.
