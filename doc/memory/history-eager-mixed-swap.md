# Mixed workflow activity grants across History replacement

[Evals 52182244842](https://github.com/auenkr/temporal-rs/actions/runs/52182244842)
passed on `aeaf403f7f6de910600b1eb936d4b93284d74b2c` above `88d929595`.
Artifact `18004114134` contains the three reports, Matching logs and
`history-peers/<label>/calls.jsonl` with listener proofs for `mixed-deliver`
and `mixed-complete`. Use `history_eager_mixed_swap` with Go Frontend,
Matching and Worker and Rust History selected. One dispatch covers all three
fresh PostgreSQL database pairs. Go pin `6f1263af4e13f70502187053004d4680d582e043`.

| Label | History ownership | PIDs | Original completions | Duplicate NotFound |
| --- | --- | --- | ---: | ---: |
| baseline | Go → Go | 30979 → 31187 | 3 | 3 |
| go_to_rust | Go → Rust | 31431 → 31630 | 3 | 3 |
| rust_to_go | Rust → Go | 31857 → 32061 | 3 | 3 |

All lanes used one controlled ordered grant batch (1, 0, 1). Events 5 and 7
returned inline. Only event 6 reached Matching, with one stored task before
pickup. History was killed after all three deliveries and before completion.
With History down, each persisted activity matched the original token's
identity, attempt and started clock. The replacement described three started
activities and the stored rows remained byte-identical. The listener proofs
verified different History PIDs and unchanged Go peers across both windows.

Each original token completed once. Replaying each before workflow closure
returned typed public NotFound with the exact activity-missing message. The
Go client wrapper records Unknown after service-error conversion and the
reporter checks that exact observation separately. Final history linked one
first-attempt start and completion to each scheduled event, the workflow
completed and the pending activity table was empty for its ID.

The fixture covers a crash after delivery. It does not exercise a lost grant
response, a crash during a completion, real grant contention or Rust → Rust.
No production, HANDOFF or strict inventory checker changes. The two phase
latencies exclude replacement time. Do not interpret them as recovery time.
