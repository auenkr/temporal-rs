# Live fair Matching queues on Cassandra

Actions 51943585612 at `e9ee50cb30cb73203aba82cffd1aeb165fc3f124`
passed on base `ad7d867a` with pinned Go `6f1263af4e13f70502187053004d4680d582e043`.
The `fair-cassandra` artifact includes `fair.log` and the process logs.
Use `matching-cassandra-fair.yml` to rerun. Source `matching/cassandra.sh`
with `go setup-only` from evals to reuse the disposable Cassandra default
store and PostgreSQL visibility setup without running the classic scenarios.
The overlay runs from `cmd/evals`, so the dynamic config path must be absolute.

Go Frontend, History and Worker keep their PIDs. Start eight distinct
workflows per queue, with four at priority 1 and four at 5. Each priority
has two fairness keys weighted 1 and 2; disable starting pass dither.
Read `tasks_v2` by namespace UUID, queue and workflow type. Type 1 is the
lease; for each task verify a positive pass, matching protobuf pass and ID,
namespace, workflow, run and full priority. Save the clustering keys and
payloads. Allow checkpointing before gracefully replacing only Matching.

Go to Go, Go to Rust, Rust to Rust and Rust to Go each advanced range 1
to 2 with the same eight task rows. Admin partition reports before and
after replacement showed 8 total, split 4/4. Poll and complete all eight
unique executions, check their five-event histories and require both zero
reported backlog and no persisted task rows under the successor lease.
All 32 workflows completed. No service change was needed.

This proves a single Cassandra 4.1 node, one workflow partition and
checkpointed replacements. It does not establish dispatch order, long-run
weighted shares, exact rate or age values, abrupt owner loss or multi-DC
failover.
