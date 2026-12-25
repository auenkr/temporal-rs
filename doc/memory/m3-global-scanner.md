# Task queue scanner in the global Worker

Integration combines M9 04aa85f7 with global registration b3c89988 and main 7c9cc831. M4 owns the scanner module. The server takes the classic task manager only with an SQL default store, enabled scanner configuration and explicit TEMPORAL_WORKER_SCANNER_EVAL=1 inside global eval mode. An eval namespace alone does not isolate deletions. The comparison provisions a separate PostgreSQL database because the activity scans the entire store.

The namespace owner starts the scanner with the existing retry API, cancels and joins startup before draining pollers, and registers the workflow and activity together on the scanner queue. Production shared queues stay guarded. TestGlobalWorkerCLI checks absent scanner pollers by default, unique owners after opt-in, the server-created twelve-hour schedule and two executions of a separate three-second cron chain. The second must carry the cron initiator and link to the first. Parent-close, DLQ and scanner activities must all have present empty headers. Scanner and DLQ handoff suites exercise Go and Rust replay.

The global comparison also feeds each complete cron history to the Go production scanner workflow replayer and the Rust scanner example with --replay. The Go overlay only registers the workflow for offline replay. No Go scanner worker polls the eval queue.

Job 159939703711 verified the server schedule and then saw a synthetic ContinuedAsNew close event. Go History get_history_util.go rewrites close-only reads with a successor for clients without FollowsNextRunID, even for failed and timed-out runs. Use close-only reads solely to wait. Require a successful completion and nonempty successor in the unfiltered history passed to both replay engines.

## Verified integration

On 165f400806c2161b2d2de15139d45d11ad2ed8a2, CI 51738921402, scanner 51738959667 and Worker components 51738921367 passed. [SDK job 159945182743](https://github.com/auenkr/temporal-rs/actions/runs/51738921367/job/159945182743) recorded zero scanner owners by default and one workflow and one activity owner after opt-in. PID 17721 started the twelve-hour schedule. The shorter probe completed runs 01a2abe5-b90f-784e-95e5-161b20316df6 and 01e0e739-c98b-4e58-b40f-61fb9c8dd3a6 with the same Rust identity. Both replayed with Go and Rust. Empty header assertions passed on parent-close, DLQ and scanner activities. The comparison did not wait twelve hours for a production interval.
