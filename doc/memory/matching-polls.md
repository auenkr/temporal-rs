# Matching poll lifecycle and partition RPCs

Base `150e81c0`, Go pin `6f1263af4e13f70502187053004d4680d582e043`. Dispatch Evals with `scenario=matching_polls`. The matrix verifies service binaries and runs the all-Go control and only the Rust Matching candidate with Go Frontend, History and Worker. These are direct internal Matching RPCs, not a public Frontend poll test.

## Demonstrated differences

Actions 51931616440 on `ae9cef39` passed Go and failed Rust on both workflow and activity queues. Without a deadline Rust waited until the client watchdog canceled it. Go's `ValidateLongPollContextTimeoutIsSet` immediately returns `InvalidArgument: Context timeout is not set.`. With two active workers sharing a poller ID, Rust canceled both; Go's `outstandingPollers.Set` and `Pop` target the latest registration. Shutdown of the first worker consequently counted zero on Rust instead of one on Go.

`63388e07` checks for a deadline before admitting either type of poll and replaces the poller-ID registration without canceling the prior worker's independent registration. Worker shutdown still cancels all of its polls. The older drop guard cannot remove a replacement. Actions 51933959612 passed five iterations per side, including the one-second return budget, a deadline inside that budget, absent deadlines, duplicate cancellation, late shutdown polls, disconnects and cleanup. `DescribeTaskQueue` confirms registration before cancellation. Ordinary cancellation leaves recent history; worker shutdown removes it.

## Additional isolated contracts and paired trace

`68ed9e3a` adds the behavioral checks. Branch `t3/m4-matching-poll-trace` combines them with M5's `b9448575` Actions-only Go client overlay. Use `matching_trace=true`, `scenario=matching_polls` there. Actions 51936466222 on `72349e0d` passed three iterations per side. Artifact `matching-trace` (17907692801) includes both `calls.tsv` files, `comparison.tsv` and the summary. All 11 observed RPCs had matching window/caller/status sets; 33 other methods were not exercised in this window. The direct eval client gate separately checked these per-side totals:

| RPC | OK | InvalidArgument | Behavior checked independently of trace |
| --- | ---: | ---: | --- |
| CancelOutstandingWorkerPollsPartition | 18 | 0 | Both queue types: empty partition list, targeted cancellation and retry returned counts 0/2/0. Both identities disappeared; an unrelated poll survived. |
| DrainSessionWorkerQueue | 6 | 3 | Normal partition rejected. Repeated drain of an empty sticky activity partition succeeded. OnlyIfLoaded describe saw the loaded queue then FailedPrecondition after automatic unload. |
| GrantEagerDispatch | 3 | 9 | Empty normal activity queue granted 2 and 1 in request order. Sticky partition and zero/negative item counts returned exact errors. |

Each direct workflow/activity poll method had 24 OK, 3 Canceled and 3 InvalidArgument per side. Background peer traffic is not counted in these direct totals. This does not establish multi-host fan-out, populated session backlog unbinding, exclusive session recovery, fairness or rate-limited eager grants, or arbitrary concurrent cancellation order.

## Two-host SIGTERM and same-ID retries

Actions 51943433025 on `9413cd690` (corrected base `16d877fc3`, PostgreSQL, `matching_eviction`, `matching_trace=true`, info logs) passed once for each primary/peer pair: Go/Go, Rust/Rust, Go/Rust and Rust/Go. Matching describe also passed in 51943432989. The older `matching_hosts` selector retains SIGKILL.

Both Matching resolvers had to agree on the departing peer for each `namespaceID:queue:type` root key. Direct workflow, activity and Nexus polls were visible in poller history and still outstanding before SIGTERM. All 12 returned empty OK. After Frontend and Go History converged to one member and the survivor reported ownership, all 12 retries using the same queue, poller ID and worker registered there and returned empty OK on explicit cancellation. Separately, the split workflow backlog retained its exact persisted rows across takeover; 48 workflows per pair (192 total) completed with one workflow-task completion each.

Artifact `matching-trace` 17910594589 gates two direct OK polls per type and three OK cancellations per pair. Across Go/Go and Rust/Rust, 10 of 11 observed methods had identical overall status sets. This tests explicit retries after convergence, not automatic retries, calls arriving during shutdown, delayed alignment or peer rejoin. In particular, M5's broader 51941325965 observed 67 Unavailable responses in the first Rust shutdown window; this focused result does not classify those calls.
