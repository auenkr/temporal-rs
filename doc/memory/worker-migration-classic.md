# Classic force replication

Base `79dadc49d`, Go `6f1263af4e13f70502187053004d4680d582e043`.
Use `migration::classic::register` only on a private workflow registry.
The Go reference is ForceReplicationWorkflow in
`go/service/worker/migration/force_replication_workflow.go`. This targets
the classic V1 name. V2 has a different verification pipeline.

The mock Go SDK worker uses a loopback service. Only GetMetadata executes
as a local mock. Count, listing, generation, verification, lifecycle
reporting and the user-data child use synthetic outcomes. Rust processes
each captured full task in a fresh run. Both SDKs replay the closed Go
histories with the original execution identity. No production queue
polling, activity binding, cluster operations or default starts are added.

## Ordering and state

- The producer buffers at most the configured pages in one run, capped
  at 1000. Listing can run ahead while generation and verification are
  limited separately. V1 schedules both activities for the same page
  before waiting. The per-activity rates divide by concurrency.
- The query restart token remains the initial token for the whole run.
  The continuation input gets the updated token, verified count, QPS
  samples, timestamps and user-data status. A nil token means exhausted.
- Lifecycle and user-data commands have independent version gates.
  Only the first run emits the start event. A continuation skips the
  finish event. The terminal run waits for the outstanding user-data
  signal, and reports verified counts only with verification enabled.
- Workflow-only dispatch disables eager execution. Count and list use
  the system SDK's protobuf JSON encoding. The comparison checks input
  metadata and decoded JSON, then compares the remaining command fields.
  Local activity marker timestamps are machine-dependent. Failure checks
  cover the message, typed failure information and cause message.

These fixtures do not measure real replication throughput, verify remote
data, test cancellation or exercise live cluster takeover.

## Evidence

[Actions 52259521815](https://github.com/auenkr/temporal-rs/actions/runs/52259521815)
at `eb52ffdff4f9699ffc6d6fe5052e7dfde5250c9a`, job 161609666747,
artifact 18036016044, passed seven paired replays, 51 ordered command
comparisons over 27 cold Rust tasks and focused Clippy with warnings
denied. The follow-up retains the runner's formatter outputs and pins
the command count to the 51 entries observed in rust.log.

| Cases | Tasks | Commands | Evidence |
|---|---:|---:|---|
| namespace and target | 2 | 2 | Non-retryable validation before any activity |
| fresh | 8 | 13 | Lifecycle start, count, local lookup, one user-data child, verified generation and late completion |
| continue | 3 | 7 | Count 8, continuation number 2, next token 07 02, no finish event |
| pages | 5 | 13 | Two lists and two generate/verify pairs, status token 09 01 while listing ahead |
| failed | 4 | 7 | Generation failure with verification disabled |
| late | 5 | 9 | Resumed parent waits for seed failure without another child |

The sharded and classic parents now share the same QPS window and
user-data state types in progress.rs. This run exercised the classic
workflow only. It did not repeat the separate sharded parent suite or
test marker-free legacy histories. Six of nine migration names now have
isolated workflow fixtures. Zero are enabled on shared queues here.
