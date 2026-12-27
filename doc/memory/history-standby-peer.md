# ReplicateEventsV2 standby ownership — separate supplemental probe

[Actions run 52186084166](https://github.com/auenkr/temporal-rs/actions/runs/52186084166)
passed both jobs on 2026-12-27 UTC at `51c875ede3dda5d7fe29ce73c5fd00e277cf84db`
on `t3/history-standby-peer`. Both checked out Go `6f1263af4e13f70502187053004d4680d582e043`.
Only the test overlay and isolated workflow differ from frozen M6 candidate
`04467fbd5665f69ae740c43f29a7543a1bc8bb6a`. This does not retroactively
add peer traces to run 52182902111 or change strict coverage. For reuse,
take only `f3454286` (test), not the branch-only workflow narrowing.

After each successful delivery the fixture checks `grpc.Peer` equals
`127.0.0.1:8234`, exactly one `ss` listener PID matches the launched
standby process, and `/proc/<pid>/exe` is the expected binary by file
identity. Each row logged five successes before the final state marker
(ignore later grep echoes). Both retained the original suppression batch,
unchanged execution and branch on redelivery, current version 1, started
state and SQL `1|3`. The first delivery can retry for readiness.

| Standby | Job | PID / executable | Retained events UTC | Artifact ID / Actions SHA-256 |
|---|---|---|---|---|
| Go | 161374627545 | 32677 `bin/temporal-server-go` | 23:22:32 | 18006567999 `69510555fdd546c23651012bc1f573c129f897ed8a42e9257b209d70bb5a96ea` |
| Rust | 161374627131 | 32451 `rust/target/debug/temporal-server` | 23:22:00 | 18007421206 `4c4b219bb41f47ecb6a5a47df33c3e71a825dd74406b1f6c5370162c29b53b66` |

Artifacts `standby-peer-go-{go,rust}` include the workflow's `import.log`
tee (three-day retention). Evidence above uses job consoles and artifact
metadata. Only Go-first full fixtures ran; no crash matrix or Rust-first
rows were repeated.
