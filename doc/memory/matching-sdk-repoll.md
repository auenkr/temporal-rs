# SDK re-polls during Matching peer eviction

Run `evals.yml` with `scenario=matching_eviction`, `matching_trace=true`,
`matching_sdk_repoll=true`, `iterations=1`, `frontend=go`, `history=go`,
`matching=rust`, `worker=go`, `log_level=info`. The SDK control is opt-in.
The four labels below list survivor first, departing peer second. Go is pinned
at `6f1263af4e13f70502187053004d4680d582e043`.

Four Go SDK workers have stable identities, their own queues, one activity
poller each, two workflow pollers and eager activity dispatch disabled. Both
resolvers must put every activity partition on the departing host. An echo
workflow runs before and after SIGTERM on each worker. The original direct
workflow/activity/Nexus probes remain separate. Worker interceptors record
SDK starts, ends, status and token presence (`repoll-0N.tsv`); the Actions
overlay records Frontend calls with poller ID, grpc.Peer and grpc.OnFinish
(`attempts.tsv`). No task tokens are written. `shutdown.tsv` records signal,
first observed NOT_SERVING, last successful health start, first Unavailable
completion and process exit. The two health samples bound the transition,
not a precise server-side admission timestamp. `repoll.tsv` separates SDK
starts before, inside and after that boundary through process exit.

On `bde3d065a` (runtime `e5c581214`), Actions 51963667486 showed one new
activity poll per Go/Go worker before exit. Rust/Rust worker 01 started 11,
including 10 empty successful trips back to the retiring host with distinct
poller IDs. The SDK immediately requested more work; these were not retries
inside a single Frontend call. The Rust survivor returned tokens but the
scenario hit the original 40s delivery timeout, so no mixed results from
that run. Subsequent runs allow 100s per delivery within the existing 3min
scenario deadline and identify start versus result errors.

Go stops retained managers sequentially (`matchingEngineImpl.Stop`). Rust
detaches the map before asynchronous queue teardown. Previously this let a
late poll observe a closed map and return immediately on every request.
Only that shutdown-specific empty reply now waits on the engine's existing
stop tracker. It does not reopen queues, delay ordinary unloads, or sleep.
Cancellation can finish empty and an expired deadline returns its error.

Actions 51965217526 on `73e8ff19b` passed all 16 activity handoffs. Starts
from signal through exit, workers 01–04:

| Survivor / departing | Starts | First survivor activity token after signal |
| --- | --- | --- |
| Go / Go | 2,1,1,1 | 5.26–5.37s |
| Rust / Rust | 1,1,1,1 | 1.95–2.08s |
| Go / Rust | 1,1,1,2 | 53.82–55.20s |
| Rust / Go | 1,1,2,1 | 2.22–2.33s |

Go/Rust worker 04's two starts were 82.288ms apart, first on the retiring
host and then on the survivor. Go retiring sticky polls reached 15 starts
for one worker. Workflow and sticky ownership are not forced; do not infer
the single-activity-poller bound for them or for Nexus. Recovery includes
membership convergence, sequential workflow launches and partition routing,
not just poll latency. These samples do not establish a latency SLA or
single-host restart behavior. Matching 51965289088 passed tests, reference
and SQLite, PostgreSQL and MySQL backlog checks.

Final `2433bea54d0f667cdbaa6c81893af51c2685bd50` adds deadline handling and
checks at most one distinct successful stale activity poller ID per worker
before the last healthy transport sample on retiring Rust hosts. Matching
51966715155 passed. Evals 51966718494 attempt 1 failed before SDK startup
in the existing Go baseline split delivery check (37/48); unchanged attempt
2 passed all 16 handoffs. Go/Go and Rust/Rust each had 1,1,1,1 starts.
Go/Rust had 1,2,1,1 (worker 02's two survivor attempts, Canceled then OK,
203.509ms apart). Rust/Go had 1,2,17,1: 16 successful stale calls for
worker 03 on **Go**, then one to the survivor. Go itself can therefore
burst under stale routing. The Rust guard prevents a demonstrated fast
loop, not a claim that Go always limits re-polls. Last health start to
first Unavailable was 57.750–60.511ms after SIGTERM for Rust/Rust and
57.386–59.918ms for Go/Rust. Neither Rust departure showed a stale activity
call in this final sample; the earlier mixed run exercised that branch.
Last survivor tokens reached 59.95s Go/Go and 57.13s Rust/Rust.
