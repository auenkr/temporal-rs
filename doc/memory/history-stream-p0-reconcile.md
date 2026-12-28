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
to the reconciled SHA.

## Same-revision verification

On `99cac0a69fab72f697c1de09dc2ab8af1c399452`, Go pin
`6f1263af4e13f70502187053004d4680d582e043`, all four paths passed both
source lanes and pairing on Actions attempt 1. Artifact IDs by source:

| Path | Run | Go | Rust | Pair | Restart cursor | After termination |
| --- | --- | --- | --- | --- | --- | --- |
| baseline | 52198115097 | 18011217892 | 18011736591 | 18012265238 | not run | not run |
| go-go | 52198798208 | 18012181101 | 18011786486 | 18010693392 | 2097152 | not sampled |
| go-rust | 52199647687 | 18011478770 | 18011633644 | 18011992685 | 3145728 | 3145734 |
| rust-go | 52196705493 | 18011222247 | 18011730225 | 18009589317 | 2097152 | 3145734 |

Both sources in each row matched the listed cursor values. Reader 8589934593
stayed at 1048576 during exact task replay across epochs 1 → 2 and advanced
to 2097152 after two events. Baseline stopped there with Go receiver. Every
restart changed receiver PID and listener inode on port 8234, preserved the
two events at epoch 3 and replicated a single termination. Go listeners ran
Worker/Matching/History together; Rust listeners served History alone.

Serialize dispatches per branch: namespace-smoke concurrency uses ref and
fixture, not receiver_path. Overlapping dispatches 52196695148, 52196698549
and 52196702025 were canceled before evidence and are excluded. Only the
missing paths were dispatched again. No strict unary or crash claims.
