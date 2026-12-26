# Matching poll admission during broad SIGTERM

The finish-only trace from 51941325965 could not tell which of the 67 Rust Unavailable calls were already outstanding. Do not assign those historical calls to a phase retrospectively. The following are new observations on frozen Matching `e5abe9821ec909398826fd17923bf1d006281eba`, pinned Go `6f1263af4e13f70502187053004d4680d582e043` and PostgreSQL. Dispatch `evals.yml` with `matching_trace=true`, `scenario=all`, `iterations=10`, `log_level=info`, Go Frontend/History/Worker and Rust Matching. Each run executes all 22 scenarios on each side; each Matching restart runs once. No drain configuration or production tracing changes.

## Three paired runs without injected polls

`7bd61c314` records the start of generated Go client invocations and `grpc.OnFinish` before Temporal error conversion. Counts below combine `restart_matching` and `restart_matching_with_backlog`. A call overlaps a stop if it starts before process exit and finishes at or after the pre-SIGTERM marker. A start labeled open occurred after the marker but before the start of the last successful unary health check. The interval from that last start to the first observed health Unavailable is a separate boundary bucket.

| Actions | Trace artifact | Go pre-signal OK | Rust pre-signal OK | Additional overlapping polls |
| --- | --- | ---: | ---: | --- |
| 51950543801 | 17914230220 | 403 | 432 | None |
| 51952366321 | 17914780652 | 411 | 412 | Go 114 open OK |
| 51954141822 | 17915306911 | 438 | 412 | Rust 30 open Unavailable |

All 1,252 Go and 1,256 Rust pre-signal polls succeeded. The 30 Rust failures were new Frontend calls that finished after the health connection became unavailable: seven activity, eleven Nexus and eleven workflow in the first stop, then one activity in the second. Their generic error category did not establish a server cause. Across these six stops per implementation, first observed health Unavailable was 415–979 ms after the signal marker on Go and 133–419 ms on Rust. Both generally took another two seconds to exit.

## Same-connection control and correction

Enable `matching_shutdown_control=true` in addition to the above inputs. The harness warms one empty queue per type with DescribeTaskQueue and issues workflow, activity and Nexus polls about 20 ms after each signal on the same connection used for health, without Frontend retries. The control is separate because it changes traffic. Pre-fix 51956400807 (`00a6f0de6`, artifact 17916610601) reproduced six empty OK on Go versus six explicit `Unavailable: task queue closed` on Rust. The diagnostic workflow passed because the probes were observational then.

Go retains existing partition managers while stopping them. Rust closes the partition map before gRPC stops admitting requests. `77bbfd4e4` returns no task only if a poll load encounters that exact local closure error while the partition engine is shut down. Other errors, ordinary unloads and task writes still fail normally. It does not reopen partitions. The regression now requires empty OK and checks that each direct call started in the open interval.

Actions 51959008010 (artifact 17916664121) passed all 22 scenarios per side and all six direct controls per implementation. Rust returned in 1.6–4.3 ms versus Go 350–1,007 ms: Rust need not wait for the particular Go manager's turn to stop. This is status and empty-payload parity, not latency equality. Matching 51959011111 passed Clippy, tests, the Go reference and PostgreSQL/MySQL/SQLite backlog jobs.

The no-injection repeat 51960882602 on the same revision (artifact 17917732759) passed all 22 scenarios per side. Go had 407 pre-signal OK and no additional overlapping starts. Rust had 404 pre-signal OK and 54 new Frontend polls during the first stop (13 activity, 24 Nexus, 17 workflow); all 54 finished OK before the last successful health check started. Neither side had any overlapping failures. In the controlled run, 438 pre-signal Rust Frontend polls succeeded with no additional Frontend starts. These are invocation counts, not unique workers: no poll identity was logged in this broad overlay. They cannot establish whether the faster empty replies amplify per-worker repolling.

## Timing limits

`shutdown.tsv` contains window, signal, first observed non-serving health response (zero if missed), last successful health request start, first health Unavailable and process wait completion in Unix nanoseconds. `polls.tsv` contains start window, role, method, invocation start, transport finish, code and coarse reason. `admission.tsv` groups by stop, caller, method, start and finish phase, status and reason. These are same-runner wall-clock observations, not server receipt timestamps. Health sampling adds load and may affect connection lifetime. Scheduler delay, connection-specific GOAWAY, internal retries and process reaping blur precise boundaries. The direct control isolates a real failure mode; it does not establish the reason for every background failure.
