# Matching alone pending after both inline completions

The [reconciled matrix](history-eager-mixed-reconcile.md) covered zero or one
committed activity. [Actions 52193154377](https://github.com/auenkr/temporal-rs/actions/runs/52193154377)
ran only `history_eager_both_inline` at `ca48cb14cf5351f86392670306162d7c2e8d5849`
above `c5db09cc9`. Artifact `18009248246` contains per-lane reports, Matching
logs, listener proofs and `history-peers/<label>/calls.jsonl`. Each lane used
fresh PostgreSQL databases with unchanged Go Frontend, Matching and Worker
at `6f1263af4e13f70502187053004d4680d582e043`.

| History | Source PID | Replacement PID |
| --- | ---: | ---: |
| Go → Go | 32486 | 32703 |
| Go → Rust | 32932 | 33156 |
| Rust → Go | 33364 | 33560 |
| Rust → Rust | 33769 | 33991 |

All four lanes passed once. The source acknowledged inline 5 then 7 and
history linked both completions to first-attempt starts. While History was
down, the sole persisted row matched the original Matching token for 6,
including its started clock. The replacement rejected 5 and 7 before 6
completed. History remained protobuf equal, the row stayed byte-identical
and Describe reported only middle started on attempt one.

The original token for 6 completed successfully. Replaying 5, 6 and 7 before
closure brought the total to five exact typed public NotFound responses per
lane. The Go peer wrapper recorded Unknown with the same expected message.
Closed history linked one start and completion per schedule and no pending
rows remained. No production delta. This controlled case excludes lost
replies, concurrent writes and external activity side effects. The previous
three selectors remain separate and were not rerun.
