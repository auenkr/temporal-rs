# Paired heartbeat retry cleanup after transfer drain

[Public run 53091047869](https://github.com/auenkr/temporal-rs/actions/runs/53091047869) passed at `b4b4fcdf2d933ef931cabf06efe33492852e1bbd`, based on frozen `e3c8cb0dfa357442e0f1e2b287495f3f99841103` with Go `6f1263af4`. The [artifact](https://github.com/auenkr/temporal-rs/actions/runs/53091047869/artifacts/18382294624) includes per-arm `live.log`, process logs, routing traces and the runner's formatting patch. The temporary workflow was restored immediately. No runtime defaults changed.

[Earlier paired delivery](https://github.com/auenkr/temporal-rs/actions/runs/53080287441) left a row after 30 seconds. To isolate that observation, the new probe waits for original transfer deletion and rechecks the heartbeat retry in History SQL before handoff. It uses the earlier 8 s heartbeat / 110 s backoff alongside 55 s / 35 s. Both deadlines must pass and both rows must exist on the same physical queue before one green worker starts. The [undrained negative control](worker-undrained-retry.md) stays separate and manual.

Two independent all-Go arms and two mixed arms each ran both rollback phases with fresh private queues per arm. In go_go both owners switched to Rust then back to Go. In rust_go History switched Rust to Go then back, and Matching switched Go to Rust then back. Each phase also restarted the current Matching implementation gracefully after the 30 s sample. The exact green worker call sequence was attempts one and two for each retry, followed by one attempt for a separate pinned activity. All 16 retries restored run-specific heartbeat progress, completed under private-green and started after their individual deadlines (57 ms to 19.199 s late, rounded). Waiting for both rows accounts for different delays. All four normalized routing traces matched.

| Observation | Phase zero, all four arms | Phase one, all four arms |
| --- | --- | --- |
| Paired task IDs | 100001, 100002 | 300001, 300002 |
| Durable ACK after 30 s | 100002 | 300002 |
| Row still present at 30 s and after restart | 100002 | 300002 |
| ACK after restart | 200000 | 400000 |
| Next persisted task and resulting ACK | 200001 | 400001 |
| Rows after that completion | 0 | 0 |

Matching's version-specific activity backlog went from two to zero and stayed zero across restart. The persisted backlog also reached zero. The restart advanced the lease and cursor without redelivering either completed activity. A workflow-only worker let one new pinned activity persist on the same key. Live backlog rose to one and returned to zero after pickup. The test requires the new ACK and an empty physical queue within 30 seconds. The observation window does not establish a bound for deletion on an indefinitely idle queue.

For example, go_go phase zero on Rust Matching released at Unix ns `1798781126967863100`. Runs `01a2cfb3-ee71-7cdf-809d-4219b01bd4e5` and `01a2cfb3-ef71-7abe-bf8a-1b3b53856844` started at `1798781126972532637` and `1798781126973046366`. At completion durable ACK was still 100000 with one persisted backlog item. By `1798781127267202737` it reached 100002 with zero backlog. Row 100002 remained through lease 3 until task 200001 completed.

Go `pri_task_reader.go` calls `maybeGCLocked` on completion. Rust `backlog/fifo_reader.rs` calls `maybe_delete` there too. An active deletion or the delete interval can defer a second range deletion. The logs do not distinguish those guards. The final GC paths apply when draining another store. The existing isolated fixture sets one-second ACK and deletion intervals. Only priority storage was observed. These results support the same completion-driven cleanup behavior in both implementations and give no basis for a Rust-only fix.

To repeat in the isolated planned-transition Actions build, invoke `bash scripts/planned-paired-cleanup.sh` from `evals/` after building the test binary. Allow 48 minutes for the job and retain upload on failure. The runner enables `pipefail`, collects every arm, checks start and cleanup counts and compares traces. The original staggered case remains unchanged by default.
