# Frontend rollout and rollback with active signals

The [SDK soak](temporal-sdk-soak.md) keeps service identities constant.
The [query comparison](frontend-query-peer-cancellation.md) tests late
replies against fixed service combinations. This scenario moves public
requests and SDK polling to a second Frontend while executions are open,
replaces the original Go process and moves traffic back. It does not
replace History, Matching or the system Worker or change clusters.

Run Frontend rolling load only on disposable Actions PostgreSQL. The
control uses a second pinned Go Frontend and the comparison uses Rust.
The two arms have separate database pairs and fresh namespaces. Both
listeners must be healthy and agree on membership. The original listener
is 127.0.0.1:7233. The second uses 9233 with membership port 9933 and
HTTP port 9243. The harness checks executable identities using /proc.
A Go SDK application worker polls through each active listener. Pollers
overlap during handoff. New requests use an atomic endpoint selection.
This tests directed traffic switching, without a production proxy or DNS.

Starts are scheduled from a monotonic origin every 500 ms independently
of completion, with a 250 ms launch lag limit. Reaching 360 starts fails
the run. The generator continues through service stops, readiness checks
and rollback, so the total count can vary between arms. Each execution
waits for a release signal and sleeps for four seconds. Send that signal
four seconds after start acknowledgment and resend the same request ID
1.5 seconds later. Each RPC has a five-second budget. Each cutover must
have at least four runs started before it and signaled after it, and at
least one acknowledged signal whose replay uses the next endpoint.

After draining, require the workflow ID as the result, contiguous events,
one start, one release, one timer start and fire, one completion and a
7.5–30 s server lifetime. Paginate visibility and reconcile every workflow
and run ID to a single completed row. Reports contain call durations in
microseconds, launch lag and send/ack times in milliseconds. Phase 0 is
original Go, 1 is the candidate, and 2 is replacement Go. Lifetime is
grouped by start phase. The logs report nearest-rank p50, p95 and max.
These include SDK retry time. They do not count individual transport
attempts or establish a production throughput or latency guarantee.

## Results

[Actions 52951801399](https://github.com/auenkr/temporal-rs/actions/runs/52951801399)
passed both arms and formatting at 9cdcae3ad based on main 68ab2e943.
[Artifact 18325530098](https://github.com/auenkr/temporal-rs/actions/runs/52951801399/artifacts/18325530098)
contains per-arm ledger.json, test.log and service logs. Both membership
barriers passed in each arm. Go control PIDs were 27137 → 27289 → 27584.
The Rust substitution used 28041 → 28165 → 28481.

| Arm | Cutovers from origin | Completed | Maximum launch lag | Duplicate runs or signals |
| --- | --- | ---: | ---: | ---: |
| Go → Go → Go | 12.003 s, 27.745 s | 90/90 | 1 ms | 0 |
| Go → Rust → Go | 12.006 s, 33.484 s | 102/102 | 3 ms | 0 |

Each of the four cutovers had eight starts acknowledged before the
switch and first signaled afterward, plus three first signals acknowledged
before the switch and replayed afterward. All 384 signal submissions
produced exactly 192 recorded signals. There were 192 distinct runs
and 192 matching completed visibility rows.

| Arm and phase | Starts | Start p95 ms | Signal p95 ms | Replay p95 ms | Lifetime p95 s |
| --- | ---: | ---: | ---: | ---: | ---: |
| Control original | 25 | 19.85 | 9.40 | 1.96 | 8.050 |
| Control second Go | 31 | 11.95 | 11.44 | 2.43 | 8.120 |
| Control rollback | 34 | 10.56 | 8.10 | 2.01 | 8.045 |
| Substitution original | 25 | 12.54 | 7.98 | 2.50 | 8.054 |
| Substitution Rust | 42 | 13.91 | 18.33 | 6.98 | 8.131 |
| Substitution rollback | 35 | 10.86 | 10.29 | 1.74 | 8.045 |

Signal and replay p95 were higher on the Rust listener in this sample.
The two phases received 43 and 32 signals respectively. The Rust arm
also spent about 5.7 s longer on the second listener. The load follows
actual readiness, so compare rates and distributions rather than totals.
One run with a development build cannot attribute the latency difference
to implementation alone. This check leaves failures during an individual
RPC, production routing infrastructure and higher concurrency untested.
