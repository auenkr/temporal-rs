# Retries falling due while a service is offline during a planned handoff

This extends [retries falling due after a handoff](planned-handoff-due.md). Real retry deadlines now pass while the first service is offline, between the two replacements, and while the second service is offline, with pollers waiting. It also covers exhausted retries and workflow-level cancellation. The operator rules are unchanged: one owner at a time, a unique worker instance key, and an explicit replay of the saved ShutdownWorker.

## Main results

- No retry was delivered early. One that fell due during an outage was delivered after the service returned, up to 11.8 s later.
- On the final code, pinned Go and both mixed directions recorded the same effects in all 20 jobs. Two earlier jobs failed; see [Failures on the way](#failures-on-the-way).
- One Rust gap was confirmed and fixed: the Rust Frontend dropped open polls while Matching was replaced.
- Every failed attempt's token was refused in every phase. Original tokens of started activities kept working through both outages and after the replay.
- The explicit replay is still needed. It recovered 678 runs that were still bound to the retired worker.

## Delivery timing

Each range covers the slowest delivery of each group, in milliseconds after the due time. The outage ends 2 s after its last deadline. These are observations, not thresholds.

| Retry falls due | Go only | Mixed | After the restart, Go only | After the restart, mixed |
| --- | --- | --- | --- | --- |
| While Matching is offline | 11585-14245 | 5124-14502 | 8567-11568 | 2237-11825 |
| While History is offline | 6476-7812 | 2984-8642 | 3759-4839 | 262-6261 |
| Between the replacements | 4-121 | 3-770 | | |
| After both | 2-9 | 2-33 | | |

History retries a push that failed during the Matching outage with a growing delay, which explains most of the wait after Matching returns.

## Recorded effects

Counted separately from delivery, for each group of 24 runs:

| Group | Retry and first deliveries | Started events | Completed | Exhausted | Canceled workflows |
| --- | --- | --- | --- | --- | --- |
| Stranded: interrupted drain, needs the replay | 180 | 84 | 48 | 36 | 12 |
| Live: the worker keeps its session | 45 | 18 | 9 | 9 | 6 |

Exhausted activities end with MaximumAttemptsReached after 2 or 3 attempts. The ones with 3 get one backoff created after the first replacement that falls due after the second. A canceled workflow records nothing for an activity that was still open, and keeps listing it.

Cancellation is requested between the replacements through both Frontends. The live worker closes its runs before the second outage. A stranded run reacts only after the replay, when a fresh session worker takes its workflow task.

## Rust Frontend fix

Go gives Frontend handlers History and Matching clients that repeat failed requests. Polls go on for up to a minute, other calls get two attempts. The Rust Frontend used plain clients, so each poll loop saw 33-45 Unavailable answers ("Not enough hosts to serve the request") during one Matching outage. Go saw none. With the same retry wrapper the Rust Frontend also sees none, and the eval script now requires that.

The unit test is `polls_outlast_a_replacement` in temporal-client. Main gained an equivalent fix in 1e81e48e2; see Integration.

## Ordinary behaviour worth knowing

- **Go Frontend reconnects late.** If it dialed History during the outage, it can keep answering "connection refused" for seconds after History is back, up to 10.6 s seen. SDKs retry this. The fixture does too, and counts it. The Rust Frontend did not do this in any job.
- **Membership takes a moment.** Just after a restart a Frontend may not know the new History member. This was seen once.
- **Live runs can bind repeatedly.** Matching forgets its pollers when it restarts. Until the sticky activity poll is back, a due session retry releases the run, and a workflow task binds it again. In the final run the most per run was 26 with Go only, 55 with Matching moving to Rust and 108 with Matching moving to Go. The cause of the larger mixed numbers was not investigated. Effects stayed correct, but each round adds workflow task events.

## Failures on the way

1. **One retry was never delivered** (run 53249722351, d37dedb8b, MySQL, Matching Rust to Go first, History and the polling Frontend Go). Go History's 3 s push timed out. Go Matching was told "Activity task already started" 0.1 s later. For a task handed straight to a poller, Go Matching waits only 1 s for History to record the start. If History finishes later, the attempt is started but no worker has it until its timeout. This is the likely cause, inferred from logs and source. It did not recur, and the fixture now prints the stored state if it does. No Rust service handles that step in this job.
2. **A workflow task timed out** (run 53254413724, 9d4174d52, MySQL, Matching Go to Rust, History Rust to Go, History first). The history shows a task scheduled but never started. The fixture's sticky timeout is 1 s, shorter than the SDK default. Why no poll took it in time was not traced, so a slow Rust dispatch is not excluded. The fixture now accepts only schedule-to-start timeouts of live runs and reports each one. None occurred in the final run.

Starts can be lost this way in a real handoff too. Give activities a start-to-close or heartbeat timeout that fits the work.

## Evidence

| Run | Code | Result |
| --- | --- | --- |
| [53260068030](https://github.com/auenkr/temporal-rs/actions/runs/53260068030) | e53510256fd991994f340e90ef965e5f40a77bd5, final code | Build and 20 of 20 offline jobs passed |
| [53249722351](https://github.com/auenkr/temporal-rs/actions/runs/53249722351) | d37dedb8b482b7299f452d79d5c7cbf4d0742092, same rust/ tree | 82 of 83 passed: build, 19 of 20 offline, 20 due, 20 running, 10 sequential and 12 handoff jobs. Failure 1 above |
| [53254413724](https://github.com/auenkr/temporal-rs/actions/runs/53254413724) | 9d4174d5296fce1fdd4d984917f1569ffa8aa40e, same rust/ tree | 7 passed, failure 2 above, the rest canceled |
| [53243330437](https://github.com/auenkr/temporal-rs/actions/runs/53243330437) | 988ee9921, same rust/ tree | Regular CI passed: formatting, clippy, tests and evals |

Go is pinned at 6f1263af4e13f70502187053004d4680d582e043. Each run tests all four mixed starting owners and the Go-only control, both orders, on PostgreSQL and MySQL. The final run covers 1,920 workflow runs and 4,200 retry deliveries.

To reproduce on a disposable Actions runner, follow the setup in the [planned Matching handoff](planned-matching-handoff.md), then run `bash scripts/planned-handoff-offline.sh <control|go|rust> <go|rust> <matching|history>` from evals/. The control needs Go History.

## Integration

Branch `wip/jan02-handoff-offline-retries` starts at 9c8960a91aac39658733fb95503e6220d0ad956b, the unchanged tip of `wip/jan02-handoff-due-retries`. The new range is `9c8960a91..wip/jan02-handoff-offline-retries`. Apply `5255314c7..9c8960a91` first, which main 5e5ea49fb does not have yet.

A trial application of the new range onto main 5e5ea49fb conflicts:

- Main's `Shared::history()` and `Shared::matching()` already repeat requests like this branch's `retrying_history()` and `retrying_matching()`. Keep main's server code and drop these two methods and their uses, including the one in `frontend/endpoints.rs` that merges without a conflict. Keep the unit test.
- In `evals/cmd/evals/workflow_signal_mixed.go`, keep the due and offline branches.

The merged tree has not been built or run.

## Limitations

- The 1 s start limit and sticky timeouts depend on load, so a busy runner can still fail a job.
- Workflow cancellation is requested while the services are up, not during an outage. Workflow termination is not covered.
- Activity timeouts, pause and reset are not covered.
- Rust History still uses plain clients on this branch, apart from its reactivation client. No failure was traced to that.
- Only polls are in flight while a service is replaced.
- Routing changes, Cassandra, single-session workers, multiple partitions or hosts, abrupt exits, overlapping owners and key reuse are not covered.
- The handoff safeguards remain eval-only. No server default changed.
