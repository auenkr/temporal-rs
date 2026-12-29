# SQL scanner recovery during an active delete

[Actions 52580168039](https://github.com/auenkr/temporal-rs/actions/runs/52580168039/job/162694727507)
passed all three focused cases at b1324d52c. Artifact 18169229258 contains
the scanner-hosts logs. The base is origin/main b4d3a0548 plus 801bb9769,
the previously verified [two-process fixture](worker-sql-scanner-handoff.md).
Take the incremental changes above 801bb9769 when that fixture is present.
The retained manual scanner-registration workflow includes the earlier
controls. This run exercised only TestScannerInFlight.

The PostgreSQL fixture holds all 48 expired tasks under a row lock and
checks pg_blocking_pids for a DELETE waiting on that connection. Before
SIGTERM it also requires a pending attempt-one heartbeat with the outgoing
identity. The per-host cases start the second Worker while deletion is
blocked. In ring mode both processes join before namespace creation and
the test stops the predicted owner. After exit and membership convergence,
all 48 rows must still be present before the lock is released.

| Placement | Outgoing PID | Survivor PID | Attempt two reported | Elapsed |
| --- | ---: | ---: | --- | ---: |
| Rust per-host | 19329 | 19503 | retryable cancellation | 10.43 s |
| Rust ring | 19698 | 19828 | retryable cancellation | 10.43 s |
| Go per-host | 20063 | 20250 | server heartbeat timeout | 380.44 s |

Elapsed time runs from the final lock observation to reading the completed
history. It includes retry delay and execution. It is neither a retry-start
measurement nor a shutdown deadline. The Go activity kept the five-minute
heartbeat timeout, as did Rust. Go's scavenger can additionally wait a
minute for its executor and another ten seconds for its activity loop.
The observed failures differ, so timing and failure-detail parity remain
open. The test requires a previous failure and logs its details.

Each original run recorded one scheduled activity, one visible start on
attempt two by the surviving process, one activity completion and one
workflow completion. The expired queue and tasks disappeared. A live task
remained at range 7. Both cron run IDs stayed unchanged and a separate
History probe completed on the survivor. Only the task queue activity was
interrupted. No mixed-language pair, hard crash, production activation or
runtime change is covered here.
