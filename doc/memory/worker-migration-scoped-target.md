# Scoped migration target lookup

On b9de5c6df the target provider was reachable through migration_fixture only.
The earlier [cache comparison](worker-migration-target-cluster.md) supplied
the activity implementation. The remaining gap was service composition.

Set TEMPORAL_WORKER_MIGRATION_TARGET=1 alongside TEMPORAL_WORKER_MIGRATION_METADATA=1
in an isolated evals-migration- namespace. Missing scoped metadata or duplicate
target configuration fails setup. The default compatibility queue and sharded
activity queue share the service cluster cache. The classic queue stays unchanged.
No migration workflows, remote clients, writes or shared polling are enabled.

The manual worker-global-live comparison uses Go 6f1263af4e13f70502187053004d4680d582e043
and a non-mock Rust build. Both disposable databases get disabled, addressless
targets with 32, zero and negative shard counts. A missing target covers the
other non-retryable error. Eight new traces per owner require linked history
events, exact inputs, identity, attempt and result or failure on both routes.

[Run 53033470801](https://github.com/auenkr/temporal-rs/actions/runs/53033470801)
passed isolation and compilation. Go returned success for a zero-shard row
seeded before startup. Go temporal/cluster_metadata_loader.go backfills zero
from the local shard count during startup. To exercise the actual activity
error on both owners, insert after startup and allow three one-second refresh
intervals. Startup backfill parity remains outside this provider change.

[Run 53035023792](https://github.com/auenkr/temporal-rs/actions/runs/53035023792)
passed at 8c411d8b4. [Artifact 18359337571](https://github.com/auenkr/temporal-rs/actions/runs/53035023792/artifacts/18359337571)
contains matching 23-row traces and an empty formatting patch. Both routes
returned 32 for west, TargetClusterNotRegistered for missing, and
InvalidTargetShardCount for zero and -3. Both owners left activity, replication
and replication DLQ tables empty. The temporary push trigger was removed.

## Startup and Worker restart

Follow-up from 6ac1129ce. Go temporal/cluster_metadata_loader.go substitutes
the configured local history count only for a persisted zero at startup.
Go common/cluster/metadata.go does not apply that substitution on refresh.
Rust's static configuration omits counts. The scoped target binding now
requests an in-memory view of the first complete storage read before the
cache starts. Replacements and removals discard the corresponding startup
entry under the cache lock. Failed refreshes retain the last valid view.
The raw metadata, database, mock fixture semantics and production polling
defaults remain unchanged.

The comparison inserts targets with both workers running, checks live values,
then restarts only each Worker against its existing database. The same zero
must now return four on both routes. Positive, negative and absent cases
retain their original results. Separate fake stores fail the second page
of startup for the pinned Go loader and Rust cache. Rust also tests failed
refresh followed by replacement. No live database outage is induced.

[Actions 53037123709](https://github.com/auenkr/temporal-rs/actions/runs/53037123709)
passed at 8d288fd95 against the same Go pin. [Artifact 18359587538](https://github.com/auenkr/temporal-rs/actions/runs/53037123709/artifacts/18359587538)
retains the histories, two identical 31-row traces, logs and formatting patch.
Go PID 10071 and Rust PID 10357 after restart both returned four for the
previously invalid zero and 32 for west on default and sharded queues.
Missing and negative targets kept their exact non-retryable failures.
Both second-page failure tests passed, as did Rust's failed-refresh and
replacement test. The runner passed 13 cluster tests and 13 Worker tests
with one ignored Worker test. The branch retains the runner's formatting.

## PostgreSQL persistence and interrupted startup

From a06071d12, capture the exact bytes, encoding, version and decoded count
of the three disposable target registrations at seed, after live dispatch,
after clean restart, after startup interruption and after retry. Compare within
each database because the generated cluster IDs differ across owners.
The remote zero must remain a persisted zero even when the activity returns
four. West must retain 32 and the negative target must retain -3.

After stopping the Worker, hold an exclusive lock on the disposable cluster
metadata table. Require a new connection blocked by this transaction on a
single-cluster GET, excluding the running peers' periodic list queries.
Check that the Worker listener is closed, verify and reap the exact child
with SIGKILL, then roll back the lock and start a fresh Worker. Keep the
original Go peers and driver alive. This tests interruption before the initial
GET completes, separately from the second-page failure injection above.

[Run 53038278339](https://github.com/auenkr/temporal-rs/actions/runs/53038278339)
passed at fbee3ce86 with Go 6f1263af4e13f70502187053004d4680d582e043.
[Artifact 18359608710](https://github.com/auenkr/temporal-rs/actions/runs/53038278339/artifacts/18359608710)
contains all ten snapshots, histories, logs and identical 39-row traces.
Go PID 11281 and Rust PID 11648 were interrupted while PostgreSQL backends
1674 and 1824 respectively waited on the metadata read. Replacement PIDs
11293 and 11658 served both routes. All five snapshots per owner matched
byte for byte. The stored zero returned four after retry, 32 stayed 32,
and missing and negative target failures matched. No further scoped provider
change was indicated. The runner formatting patch was applied.
