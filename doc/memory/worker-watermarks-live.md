# Migration watermark reads against disposable History

Follow-up to [registered handler comparison](worker-watermarks.md) on
`c34bd998b`. Go pin `6f1263af4e13f70502187053004d4680d582e043`.

[Initial attempt](https://github.com/auenkr/temporal-rs/actions/runs/52519552983)
stopped before provider dispatch. Go History logs showed Unavailable on the
default configuration. In Go, service/history/handler.go calls
api.ValidateReplicationConfig before enumerating shards. Rust went directly
to replication_status. The missing check was identified by source inspection.
Commit `3f0bf906d` adds the same early rejection to Rust History independently
of the fixture. No Worker startup path changes.

The successful-read fixture uses a runner-only copy of the embedded template
with global namespace support enabled for the single local active cluster.
No remote is configured. Each History implementation has fresh PostgreSQL
schemas and pinned Go Matching and Frontend. The driver checks the three
executables, calls loopback History directly and requires exactly shards 1–4.
Both providers dispatch in process through their registries, using real gRPC
for the unfiltered read. The default queue has both names and each dedicated
queue has its own name. Go queue labels come from the pinned registration
source. No SDK poller is started.

For each History, compare direct status before and after each provider,
match every result to that status, compare the two serialized traces and
compare across History implementations. SQL snapshots run under a SELECT-only
role in read-only sessions. They check executions, current_executions,
replication_tasks and replication_tasks_dlq. This checks sampled table counts,
not every write. Normal server initialization and shard ownership use writable
storage. No workflow creation, handover, remote replication or stock Worker
activation is exercised. Nonempty, duplicate and error cases remain covered
by the separate recording fixture.

## Verified results

[Actions 52521830289](https://github.com/auenkr/temporal-rs/actions/runs/52521830289)
passed on `3f0bf906da60545756d40c1a6dedd98fcc3694a0` after runner formatting.
Artifact 18145072386 includes the format patch, traces, logs and direct reads.
All 16 dispatches (two providers × two History implementations × four
routes) matched. Both servers reported 1048575 for every shard before and
after both readers. This is an idle shard watermark even with no replication
tasks. All four table counts were zero in each of six snapshots.
Separate fresh databases with the stock disabled setting returned Unavailable
with the exact Go message and no shards on both servers. Those controls
exercise the History API directly. They do not exercise Worker error conversion.

Integration can take the History guard alone. The live probes in `17c3d37b3`
and `106b314b9` require the earlier isolated provider and test-dispatch
support. The documentation follow-up applies the runner's final gofmt patch.
