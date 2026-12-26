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

Actions 51933962655 also passed the earlier poll lifecycle change's Matching checks, Go reference and MySQL, PostgreSQL and SQLite backlog jobs. That run predates the shutdown change.

## Long polls during process shutdown

Run `matching_poll_restart` with `matching_trace=true`, three iterations, Go Frontend/History/Worker and Rust Matching against the all-Go control. The direct client checks registration and holds one workflow, activity and Nexus poll open across each signal. Actions 51939774757 (`a6374969`) reproduced the failure: Go returned empty OK on SIGTERM, Rust reset all three calls with Unavailable in 40 ms. Rust used the zero-default drain delay as transport grace and stopped the engine only after closing gRPC.

`d65fb4ea` evicts membership, publishes NOT_SERVING, waits for the longer of eviction and configured drain, then stops the ownership watcher and engine before the normal two-second gRPC grace. Actions 51940002755 passed three iterations per side (artifact `matching-trace` 17910275436). Each queue type returned six empty OKs across ordinary and health-watch SIGTERM and three Unavailable on SIGKILL per side. The held health watch saw NOT_SERVING and was forced closed; process exit took 2.027–2.044 s on Rust and 2.043–2.050 s on Go in that mode. Each restart replaced the PID.

This is a single-host check with default settings, not evidence for aligned multi-host eviction or arbitrary drain delays. The direct client checks returned responses without Temporal retry interceptors. Only four of six observed RPCs had identical overall trace sets including background calls; do not infer full wire parity from this selector.
