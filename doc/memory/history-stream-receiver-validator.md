# Native stream receiver archive validation

M2: pick `2385413ca` after `ca61c1bfa`. Do not pick the branch-only replay workflow `7d474337f`. No producer, import gate or runtime changes. Set `TARGET.receiver_path` to `go-go`, `go-rust` or `rust-go` for restart archives; omission means baseline only. The first component identifies the ACK receiver, the second the restarted receiver, not the sender lane.

The previous checker assumed a Go final standby and never read `ack.json`. It could miss the wrong ACK owner and reject a valid Rust final owner. Both sender lanes now bind the archived ACK to the trace, check process binary/services/port and distinct PIDs and socket inodes, advancing restart epoch and non-regressing cursor, restored history and matching three-event terminal digests. Mixed paths also require forward close progress. Only the three exact legacy restart revisions below permit absent path labels; reconciled restart captures require both labels. Baseline rejects ACK captures.

Actions replay `52198364782` passed all five jobs. Each row is a separate attempt-1 producer archive, not combined revision coverage. Artifact order: pair / native-go / native-sender. Counts are expected negative rejections enforced after positive acceptance.

| Revision | Receiver | Producer | Artifacts | Replay job | Rejections |
|---|---|---|---|---|---:|
| 99cac0a69 | rust-go | 52196705493 | 18009589317 / 18011222247 / 18011730225 | 161414144906 | 76 |
| 04467fbd5 | baseline | 52182898960 | 18005976782 / 18005354175 / 18006490558 | 161414144993 | 52 |
| 0b9d388a9 | go-go | 52190889790 | 18007884285 / 18008372546 / 18008357668 | 161414144607 | 74 |
| 7e02439f6 | go-rust | 52193011472 | 18008823731 / 18010040755 / 18010090831 | 161414145092 | 76 |
| 05117a842 | rust-go | 52194749535 | 18010780639 / 18010756232 / 18010800409 | 161414145082 | 76 |

## Completed same-revision set

Actions `52200648128` at `02ab3cec5` replayed only the remaining three attempt-1 captures. Together with the Rust→Go row from `52198364782`, validator `2385413ca` accepted all four paths on `99cac0a69fab72f697c1de09dc2ab8af1c399452` and rejected 278 mutations (52 + 74 + 76 + 76). No historical rows count toward this total.

| Revision | Receiver | Producer | Artifacts | Replay job | Rejections |
|---|---|---|---|---|---:|
| 99cac0a69 | baseline | 52198115097 | 18012265238 / 18011217892 / 18011736591 | 161421409937 | 52 |
| 99cac0a69 | go-go | 52198798208 | 18010693392 / 18012181101 / 18011786486 | 161421409661 | 74 |
| 99cac0a69 | go-rust | 52199647687 | 18011992685 / 18011478770 / 18011633644 | 161421410172 | 76 |

Retained artifacts only, no producer dispatch. Supplemental native delivery evidence, not strict coverage. Skip both branch-only workflow commits; the validator pick is unchanged.

M2 labels both acknowledgement and restart records. Select `go-go` for the manual `go` receiver, or use `go-rust` and `rust-go` directly. The separate `rust` cold-read fixture is outside this validator. Existing unlabeled M2 restart captures do not qualify. The source replay did not exercise the M2 producer changes.

## Separate P0 producer verification with receiver_path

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
