# P0 native stream receiver selection

Apply this delta once after `9566494f46b2e6209734501a60e7f8a52bec2ba0`
on `666fac346a32952c7aa26e4553443c2d8d32107a`. It replaces the separate
post-ack and takeover producer picks, not the baseline or any validator.
The two standalone timeout retry hooks in global_restore.go are retained.

`history-native-stream-evidence.yml` accepts one `receiver_path` per run.
It passes the same selection to the reusable workflow and pairing script.
No branch name selects a receiver. Both Go and Rust sources run for each
selection. These are prior Actions results, **not** runs on this delta:

| Selection | Receiver behavior | Prior producer | Prior run |
| --- | --- | --- | --- |
| `baseline` (default) | Go through acknowledgment, no further restart | `04467fbd5` | 52182898960 |
| `go-go` | Go restart | `0b9d388a9` | 52190889790 |
| `go-rust` | Go acknowledgment, Rust successor | `7e02439f6` | 52193011472 |
| `rust-go` | Rust acknowledgment, Go successor | `05117a842` | 52194749535 |

Baseline keeps before.json and trace.json. Restart modes also retain ack.json
and bind both captures to the requested receiver path. Pairing verifies the
original replay, listener, delivery and checkpoint checks first. Restart adds
new receiver PID/inode, higher source epoch, no checkpoint rollback, exact
two-event history and one termination. Both mixed modes additionally require
reader progress after termination. These are graceful accelerated PostgreSQL
checks, not crash or strict unary evidence. Do not attribute earlier results
to the reconciled SHA. No dispatch here; M2 owns candidate selection.
