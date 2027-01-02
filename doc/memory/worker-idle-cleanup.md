# Idle Matching queues after paired retries

[Run 53095070551](https://github.com/auenkr/temporal-rs/actions/runs/53095070551) passed at `a7fe0dfb6b092348f2f51e30d4ddd972c0e2cd57` from `f442c84ea` with pinned Go `6f1263af4`. The [artifact](https://github.com/auenkr/temporal-rs/actions/runs/53095070551/artifacts/18385730818) contains both live logs, service logs, normalized traces and runner formatting. The temporary branch trigger was restored immediately.

The [paired retry fixture](worker-paired-cleanup.md) first drains original History transfers, verifies both retry deadlines and releases the two persisted tasks together. In idle mode the test checks zero live backlog and a durable ACK covering both task IDs, confirms green is loaded, then stops both SDK workers. During 330 seconds of quiet it reads only SQL at 30, 150, 290 and 330 seconds. Neither the five-minute idle timeout nor the service process is changed. The isolated fixture retains its existing one-second ACK and task deletion intervals.

An `OnlyIfLoaded` partition describe with `AllActive` after the window checks that green disappeared. Explicitly selecting a build could create its physical queue. Both implementations skip marking queues alive for this request. The test then relaunches workers, requires green to reappear under a higher lease on the same Matching PID, checks zero backlog and watches for duplicate starts for five seconds. A separate pinned task is persisted on the same key and completed once. Exact SDK attempt counts are checked again at the end of each arm.

| Arm and phase | Matching | Rows at every quiet sample and after reopen | Lease | ACK before and after reopen | Rows after next completion |
| --- | --- | --- | --- | --- | --- |
| control 0 | Go | 100002 | 2 → 3 | 100002 → 200000 | 0 |
| control 1 | Go | 300002 | 4 → 5 | 300002 → 400000 | 0 |
| go_go 0 | Rust | 100001, 100002 | 2 → 3 | 100002 → 200000 | 0 |
| go_go 1 | Go | 300002 | 4 → 5 | 300002 → 400000 | 0 |

All four unloads were observed by 330 seconds. Rust also logged `Idle` for the green physical queues at 06:07:04.395 and 06:07:04.420 UTC on January 1, 2027. All eight retry deliveries retained their identities and checkpoints. No duplicate SDK execution was observed. All four subsequent tasks advanced the durable ACK and cleared the queue within the 30-second assertion window. These samples establish retention for at least 330 seconds and through reopen. They do not establish a maximum idle retention time or the exact unload instant on Go.

Go `liveness.go` and Rust `liveness.rs` reset a timer on activity. Normal idle unload stops the physical queue and persists progress. Go `pri_task_reader.go` and Rust `backlog/fifo_reader.rs` evaluate range deletion on task acknowledgement. A deletion in flight or the interval guard can defer another pass. Final deletion is associated with draining another store. In the Rust phase task 100002 started 507734 ns before 100001. SDK start order cannot prove internal ACK order or which deletion guard ran. The prior paired run also observed just one residual row under Rust. This sample does not establish a Rust-specific defect.

Operationally, check the Matching cursor and live backlog before interpreting a row as work awaiting delivery. Here the cursor covered every retained task. [Undrained History transfers](worker-undrained-retry.md) can instead redispatch an original stamp-zero task during backoff and cause an early SDK start. The two observations require different evidence.

To repeat in the isolated planned-transition Actions build, run `PLANNED_IDLE_UNLOAD=true bash scripts/planned-paired-cleanup.sh` from `evals/` after compilation. Allow 55 minutes, retain artifacts on failure and keep negative probes manual. With the flag unset the runner still uses the four-arm graceful restart comparison.
