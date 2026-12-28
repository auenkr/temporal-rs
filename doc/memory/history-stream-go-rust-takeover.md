# Native stream: Go acknowledgment to Rust receiver

Actions `52193011472` attempt 1 passed on `7e02439f6a2245ac439999822dfbe6e4f4b335c7`
from `e559c56ee`, pinned Go `6f1263af4e13f70502187053004d4680d582e043`.
Pair job `161401310528`, artifact `18008823731`. The isolated branch
`t3/history-stream-go-rust-takeover` sets `NATIVE_RUST_TAKEOVER=true` for
both the accelerated native fixture and pairing. No production changes.

| Source | Job | Raw artifact | Task | Go → Rust receiver PID / inode |
| --- | --- | --- | --- | --- |
| Go | 161396930974 | 18010040755 | 1048582 | 25385/59446 → 26099/60278 |
| Rust | 161396931136 | 18010090831 | 1048581 | 26534/61044 → 27164/64902 |

Both sources replayed the exact unacknowledged task across source shard
epochs 1 → 2 with reader 8589934593 at 1048576. Go delivered two events and
acknowledged 2097152. The standby stopped, source shard 1 closed, then Rust
History took port 8234 using the same PostgreSQL standby store. Go Matching
and Worker ran separately. Rust read the identical two events locally. The
source reader was already at 3145728 in epoch 3, then advanced to 3145734
after one termination. Both final histories matched exactly at three events.

Compare the Go successor control `52190889790` separately: its restart
sample was 2097152. The invariant is no rollback, not equality of asynchronous
watermarks. These runs do not show a crash, reverse swap, absence of silent
wire replay or default-interval behavior. Pairing verifies `ack.json` and
`trace.json`; do not apply the older Go-only supplemental receiver gate or
combine these revisions for strict unary counts.

On M2, select `go-rust` in the manual History native stream evidence workflow. The run above verified the source branch only.
