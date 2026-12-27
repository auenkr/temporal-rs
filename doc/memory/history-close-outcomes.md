# Close-only outcome matrix

`wip/history-close-outcomes` builds on `c3fae0ef` without moving any earlier test branch. A single `history-close.yml` job exercises completion, Continue-As-New, nonretryable application failure and termination, each twice: Go → Go controls, then Rust → Go and Go → Rust with the other services in Go. Each case starts a fresh waiting workflow and saves a size-one close-only timeout cursor before replacing History.

The receiver resumes without an explicit run, waits in flight, then must return exactly the original run's terminal event with no next token. Compare that protobuf with the original run's full frontend history, independently decode result, successor input, application failure details or termination details, and check failure type/nonretryability and termination reason. Replay the same cursor both implicitly and explicitly after closure. A different run must produce the pinned InvalidArgument message.

Continue-As-New is the identity discriminator: the successor completes with a different event type. Check its ID against current execution and read its completion without a cursor before replaying the old cursor. Use the actual successor for the mismatched-run negative case. This does not cover retries or legacy synthetic follow events.

Actions run 52062607952, job 160978877838, passed both lanes at `408a4b42`. All eight mixed cases logged terminal responses without a cursor and successful replay and mismatch checks. For Continue-As-New, failure and termination respectively, Go receivers woke after 19.4, 15.9 and 7.6 ms; Rust receivers after 47.1, 44.0 and 28.6 ms. These are single observations, not performance targets. No additional Rust fix was needed.
