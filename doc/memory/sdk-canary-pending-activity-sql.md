# Pending activity SQL across SIGKILL

[Actions run 52467355944, job 162310487029](https://github.com/auenkr/temporal-rs/actions/runs/52467355944/job/162310487029)
passed at `dda3b5539c43740f110f677ae9b855e4da49b479`.
[Artifact 18123365136](https://github.com/auenkr/temporal-rs/actions/runs/52467355944/artifacts/18123365136)
is `temporal-sdk-activity-crash`. Use `activity_crash=true` and
`crash_open_sql=true` together for this manual comparison.

Frontend, History, Matching and system Worker each underwent Go to Rust
and Rust to Go replacement. The application worker held Retry attempt
two. The launcher read PostgreSQL before killing the selected owner
and again after the replacement was ready, before releasing the SDK.
Each of eight runs retained its activity and workflow identity across
the pair of reads. All 16 pending SQL and 16 open SQL markers passed.

The read-only execution transaction joins the pending row by namespace,
workflow and run, then verifies shard and schedule against the execution
and decoded history. Exactly one activity must exist. Its ID, type,
queue, attempt, transient start, start timestamp, request and worker
identity must remain stable. Pinned Go and Rust use -124 for a deferred
retryable start. The open history contains the schedule without a start
or completion. Final history must materialize both with the correct links.
The report checks both SDK Describe observations, the callback, death
record, release and final ledger against the snapshots. Inspect
`live/canary-0{1,2}-{before,after}-sql.json` per role and `open-sql.txt`.

Each snapshot rejected five pending mutations (ID, schedule, attempt,
start marker and missing start time) and five existing open-state
mutations. That gives 80 pending and 80 open controls. The SDK retained
170 rejection controls and 45 distinct closed runs. After shutdown all
five arms including the Go control verified nine executions, six current
pointers, nine histories, nine visibility rows and 15 SQL controls each.

These are two observations around each handoff. They cannot exclude
intermediate writes. Visibility has its own read-only transaction.
The test keeps the application worker alive and does not inject lost
completion replies or simultaneous service failures.

On `16a1eba83` use `f18932593` (adapted signal-wait hooks) then
`ad30eb5f4`. Omit the temporary trigger and removal `33d2b9ba9`.
The restored manual-only tree matches `ad30eb5f4`. On `1e8cbed63`
the hooks already exist. Apply only the pending delta, retaining the
conditional death check for graceful runs and enabling crash_open_sql
with activity_crash. Keep graceful open_sql incompatible with either
crash mode. The Actions evidence applies to the isolated revision.
