# Native stream: Rust acknowledgment to Go receiver

Actions `52194749535` attempt 1 passed at `05117a84265c7d1444943589127f4b55ed43bf55`
from `c066f4b0b`, Go pin `6f1263af4e13f70502187053004d4680d582e043`.
Pair job `161406425962`, artifact `18010780639`. Only the reverse branch
`t3/history-stream-rust-go-takeover` sets `NATIVE_GO_TAKEOVER=true` in both
the native fixture and pairing step. Other selectors retain their prior roles.

| Source | Job | Raw artifact | Task | Rust → Go receiver PID / inode |
| --- | --- | --- | --- | --- |
| Go | 161402468557 | 18010756232 | 1048582 | 25154/55878 → 25683/58100 |
| Rust | 161402468157 | 18010800409 | 1048581 | 24460/57829 → 25143/61903 |

Both tasks replayed exactly across source epochs 1 → 2 before acknowledgment,
with source SQL reader 8589934593 still at 1048576. Rust received two events
and acknowledged 2097152. After graceful standby shutdown, source shard close
and Go replacement on the same standby database, epoch 3 retained 2097152.
Go read the identical local history, then received one termination, matching
all three source events. The persisted checkpoint advanced to 3145734.

The forward swap `52193011472` sampled a higher restart cursor, 3145728;
both directions prevented rollback. Keep their revisions separate. These
accelerated PostgreSQL tests establish persisted effects, not absence of
wire retries, abrupt crash recovery or default timing. No strict gate changes.

On M2 select `rust-go` in the manual History native stream evidence workflow. This sets `NATIVE_GO_TAKEOVER` during capture and pairing. The source run above did not exercise the integrated workflow.
