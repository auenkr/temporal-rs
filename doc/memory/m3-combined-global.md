# Combined Worker integration

Base 05937457 includes M5 namespace replication and History suppression. Merge 55af61ee for DLQ, activity cancellation and pagination, then 954813fe for parent-close, global registration and scanner recovery. Preserve those branches independently.

The CLI uses the same worker-batch feature gate as service startup. Namespace replication remains an independent opt-in with TEMPORAL_WORKER_NAMESPACE_REPLICATION=true. Every host in that Worker ring must support replication. The namespace manager runs either the dedicated batch namespace or the isolated global eval namespace. Both together are rejected. Scanner registration still needs explicit opt-in, SQL and enabled dynamic config. Its comparison gets a disposable database. There is no general production Worker registration.

Worker compatibility builds all six fixture binaries together. It checks parent-close, both cancellation SDKs, paginated writes, DLQ RPCs and handoffs, global owners, cron replay, scheduling, deployment and batch recovery. The scanner matrix owns separate databases for each SQL backend. Namespace handoffs use namespace-replication.yml with no inputs. The separate official_sdk eval compares the official Rust client against Go and Rust Frontend. Full CI also verifies that unsupported Rust Worker selection fails.
