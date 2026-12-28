# First target start failure during History replacement

Actions `52202223439` on `54812a5ac8fa7ec96b2e73042dd27b13f64d8a3e` **failed** the Go control's original 30s lookup. Rust Matching passed. The separate failed-start and redelivery check passed both lanes. One paired job, one iteration per lane, no reruns. This covers the missing logical RPC failure in `scheduler-rust-matching.md` (control `52198253405`).

Use that note's reusable workflow inputs plus `scheduler_target_start_fault: true`. The temporary caller was restored after testing. Only Matching varies. Go History replaces Go History at the same address with Go Frontend and Worker, pinned `6f1263af4`. The disposable server overlay on owner 08 returns Unavailable before invoking the engine for the held workflow, run, scheduled event 2 and first request ID including all its retries. No injected delays or extra client retries. The post-drain history read checks five events and the schedule, start, completion and close links after the original timing observations.

## Request correlation

In artifact `evals-scheduler-matching`, join `08-history-go.log` target-fault to `01-matching-{go,rust}.log` target-logical within each lane. IDs below are prefixes. Elapsed time uses replacement timestamps from first rejection to successful engine return.

| Matching | Held run | Rejected ID | Wire failures | Successful ID | Elapsed | Later rejected ID |
|---|---|---|---:|---|---:|---|
| Go | 01a2ba53-565c | f59945c7 | 4 | f2c42a8b | 142.598 ms | 1348cd09 |
| Rust | 01a2ba58-92ae | e9c71ef4 | 4 | 10e83a47 | 151.063 ms | 11f8a127 |

Go Matching reported `eval first target start` and Rust reported `Some(Unavailable)` at the logical boundary. Each recorded one success with a fresh ID. Go later reported workflow execution already completed and Rust reported NotFound. Both lanes verified one durable task start and completion, one callback and two completed targets in order. This tests pre-mutation rejection, leaving lost responses after commit and changed-address routing outside the experiment.

## Watcher and drain

Seconds from `temporal_{baseline,rust_matching}-watcher.txt`. H is persisted heartbeat, W the unchanged lookup anchor immediately after drain one, R the watcher retry and T the second target's history start. Drain spacing uses Actions ordinal log timestamps.

| Matching | W−H | R−H | T−H | T−W | Drain spacing | Strict |
|---|---:|---:|---:|---:|---:|---|
| Go | 35.118 | 66.999 | 67.036 | 31.918 | 32.065 | fail |
| Rust | 39.426 | 66.997 | 67.022 | 27.596 | 27.696 | pass |

Go's 30s window ended just 118 ms after the 65s heartbeat deadline, before watcher retry. Rust's window began 4.308s later in heartbeat age. The second starts differed by only 14 ms in heartbeat age. The diagnostic drain retained the Go failure. One pair supports recovery in both implementations and gives no reason to change production behavior or deadlines.

M2 enables this comparison with `target_start_fault` in the manual scheduler Matching pair workflow. It defaults off. The source run predates the integrated scheduler fixture.
