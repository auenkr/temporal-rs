# History replacement after the first mixed activity completion

[Actions 52184620601](https://github.com/auenkr/temporal-rs/actions/runs/52184620601)
passed `history_eager_mixed_partial` on `5ad2528cc6f57c3278562c67087175e80d9cdf09`
above [mixed swap](history-eager-mixed-swap.md). Artifact `18006054328` contains
reports, Matching logs and `history-peers/<label>/calls.jsonl` with per-phase
listener proofs. Select Rust History and Go Frontend, Matching and Worker.
One dispatch runs each lane once with disposable PostgreSQL databases.
Go pin `6f1263af4e13f70502187053004d4680d582e043`.

| Label | History PIDs | Completions before / after crash | Rejected replays |
| --- | --- | --- | --- |
| baseline | 33538 → 33734 | 1 / 2 | 4 |
| go_to_rust | 33981 → 34182 | 1 / 2 | 4 |
| rust_to_go | 34388 → 34591 | 1 / 2 | 4 |
| rust_to_rust | 34813 → 35021 | 1 / 2 | 4 |

The first owner granted 5 and 7 inline and dispatched only 6 via Matching.
Before killing History the fixture verified the completion linked to 5's
first-attempt start. With History stopped, only 6 and 7 remained in the
activity map, matching the original tokens and started clocks. The replacement
rejected 5 immediately with typed public NotFound. History remained protobuf
equal to the snapshot, both pending rows stayed byte-identical and Describe
reported both started on attempt one. Go peer PIDs stayed fixed.

Original tokens 6 and 7 then completed. All three replays before closure
returned the exact public activity-missing NotFound. The Go peer wrapper
recorded Unknown with that same message on all four rejections. Closed history
had one linked start and completion per schedule and no activity rows remained.

This covers an acknowledged first inline completion under controlled grants.
Matching-first completion, lost replies, in-flight writes and external activity
side effects remain untested. No production change was needed. The original
pre-completion selector was not rerun in this dispatch.
