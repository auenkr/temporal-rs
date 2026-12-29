# Child queue acknowledgement and row lifetime after Matching death

The crash fixture checks the exact pending task before SIGKILL and after
reap. Its five-second quiet poll, fresh workflow on the same logical
queue, child history and process checks run before cleanup observation.
The follow-up retains that verdict and its timing separately. After the
PEERS window closes, each read-only PostgreSQL sample gets the original
task key's presence and its physical partition's queue metadata in one
statement. Samples are about one second apart. Two consecutive samples
must show a covering durable level and an absent task. A level regression
or row reappearance fails the check. The observation stops at about 110
seconds and issues no extra task, unload or poll.

## Original failure

[Actions 52474123654](https://github.com/auenkr/temporal-rs/actions/runs/52474123654/job/162332586458)
at `4074c0724`, artifact 18126182318, **failed**. All four crash
scenarios passed their delivery checks. All four stored levels reached
100000, covering task 1. Three rows were absent at the first sample.
For Go History with Go to Rust Matching, child
`01a2c0cb-c7ec-7e8b-90c9-383328e6700b` on partition 1 still had a
row at 110.038 s. The stored level first reached 100000 at 54.040 s.
The replacement log records a drop for that run because History found
the workflow closed. The retained data cannot identify the fresh
probe's physical partition or the level when task 1 was acknowledged.
The stored high-water mark alone cannot answer either question.

## Controlled routing with natural reader ordering

[Actions 52478307148](https://github.com/auenkr/temporal-rs/actions/runs/52478307148/job/162346352268)
at `6a61a8f73`, artifact 18126729167, **failed** on one row. Both
directions used pinned Go History. A disposable Go client overlay routed
the child to partition 1 and recorded the successful AddWorkflowTask
destination for both runs. Disposable FIFO reader probes recorded the
explicit task ID, number acknowledged, resulting in-memory level and
whether deletion was in progress immediately after the decision.

| Replacement | Fresh write partition | Level at task 1 acknowledgement | Deleting | First stored 100000 | Row at last sample |
| --- | --- | ---: | --- | ---: | --- |
| Rust | 2 | 100000 | yes | 55.042 s | absent |
| Go | 2 | 100000 | yes | 52.038 s | absent |
| Rust | 1 | 1 | no | 57.040 s | present at 110.038 s |
| Go | 1 | 100000 | yes | 55.039 s | absent |

Each child had exactly one explicit task 1 acknowledgement with count 1.
In the failed Rust control, Go History successfully routed fresh run
`01a2c0e8-ac35-7996-b6d5-27bbf7930aa6` to the same physical partition
as child `01a2c0e8-95e4-71a1-87e5-31af74039bad`. The worker received
the fresh run. No second FIFO acknowledgement for the probe appears in
the replacement log. A successful add can be matched synchronously and
does not establish another persisted backlog completion.

## Reader behavior

Pinned Go `6f1263af4e13f70502187053004d4680d582e043` calls
`maybeGCLocked` after `ackTaskLocked` in the priority reader. Rust
calls `maybe_delete` after `ack_in_memory` in the FIFO reader. At task
completion both use the gap from the last deleted level (default batch
100) or elapsed time since the last deletion (default 15 seconds).
The later empty scan can advance a drained reader over unused IDs via
`setReadLevelAfterGap` or `skip_to` without making that deletion
decision again. Periodic metadata persistence can therefore record
100000 independently of physical deletion. The 15-second interval
is not a background deletion deadline. See also matching.md, Rows of
completed tasks that stay.

## Same ordering on both receivers

[Actions 52482356078](https://github.com/auenkr/temporal-rs/actions/runs/52482356078/job/162359825851)
at `7bb9edb830c37ca3eb271d5ea1d0f9efe8695ae4`, artifact 18128114484,
**failed the 110-second deletion requirement on both receivers**. The
first failing assertion was the missing deletion observation in
`history-child-check.py` line 57. The paired checker reported both
failures together. The strict condition remains in place.

The disposable control used Go History for both directions and pinned
both writes to physical partition 1. Before applying the empty scan to
100000, the test overlay gave task 1 up to 300 ten-millisecond waits to
finish while the reader was at read level 1 and acknowledgement 0.
It did not alter the acknowledgement algorithm, deletion thresholds,
SQL data or the five-second delivery check. The observer first checked
the explicit acknowledgement against the child's run and physical key.

| Matching receiver | Child run | First durable 100000 | Last sample with row present |
| --- | --- | ---: | ---: |
| Rust | 01a2c0fe-6827-715e-ae1b-2c31a6a5f2d5 | 57.037 s | 110.036 s |
| Go | 01a2c100-4862-7299-8b40-63c9bec76e3e | 56.037 s | 110.035 s |

Both replacement logs show one explicit acknowledgement of task 1,
count 1, level 1, deletion inactive. All 111 read-only snapshots per
receiver contained the original row. Both worker polls stayed quiet for
five seconds and then delivered the expected fresh run. The successful
Go History add for that run targeted partition 1 in each case. Neither
log recorded a second FIFO acknowledgement. The retained histories end
at child termination 3, with no completion for either child run in the
task sidecars. These files were inspected separately because the failed
cleanup assertion prevents later checker assertions from running.

This reproduces row retention in pinned Go under the same ordering.
There is no demonstrated Rust-only behavior to fix. No production code
was changed. The samples do not establish when those rows will be
removed, how often this ordering occurs, or the fresh write partition
in the original uninstrumented failure. The caller was retired after
the three isolated runs. The original strict totals remain unchanged.

## A second durable FIFO acknowledgement clears the retained row

[Actions 52501333329](https://github.com/auenkr/temporal-rs/actions/runs/52501333329/job/162423765105)
at `c78bdacc2cde34373d44d736e673a43fbf5946c3`, artifact 18136863240,
passed the **intervention** on both replacement implementations. Passive
cleanup still **failed at 110 seconds** in both directions. All 111
passive snapshots per side contained task 1 even after the stored level
reached 100000. The original passive-only check and prior failed runs
remain unchanged.

The opt-in `child_second_ack` control runs after the timed delivery
checks and the full passive observation. Each side used pinned Go
History and the same acknowledgement-before-gap control as above.
Before polling, a read-only snapshot on the original physical key
showed both the original task with its pre-crash digest and the new
workflow's allocated task 100001 above the stored level. This rules out
a synchronous match. The worker polled partition 1 directly, verified
the new workflow and run at started event 3 and completed it through
Frontend. No SQL writes or runtime tuning were used.

Each replacement reader logged exactly two FIFO acknowledgements on
that partition. Task 1 advanced one task to level 1 with deletion
inactive. Task 100001 advanced one task to level 100001 with deletion
active. The second phase required two successive snapshots with the
partition empty and the persisted level covering the new task.

| Replacement | New durable run | First empty sample | First persisted 100001 |
| --- | --- | ---: | ---: |
| Rust | 01a2c16d-fcad-796a-aff8-f49eb0a7d987 | 40 ms | 7.338 s |
| Go | 01a2c16f-ff43-7a5f-939f-75c7a25bd475 | 39 ms | 56.218 s |

Times are observations since the second workflow completed. Both rows
were already gone at the first sample. The measurements cannot establish
exact deletion latency or a relative performance difference. This result
covers one priority FIFO partition per implementation with a subsequent
durable task. It gives no guarantee of cleanup on an idle queue. The
temporary Actions caller was removed. No production change was needed.
