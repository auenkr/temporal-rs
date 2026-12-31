# Matching SIGKILL during concurrent workflow dispatch

[Actions 52939449656](https://github.com/auenkr/temporal-rs/actions/runs/52939449656) passed at 68ec6e5d8 against Go 6f1263af4e13f70502187053004d4680d582e043. Dispatch worker-restore-live.yml with path=matching-replace-paired and rollover, cross_rollover and dispatch_crash all true. The last flag defaults off.

After [the first takeover](matching-cross-rollover.md), eight concurrent Frontend polls race for 64 audited V1 workflow tasks. The first token triggers SIGKILL. The fixture withholds all completions until replacement. History establishes which runs started even if a reply disappeared. Only those runs may have lost their original SQL row offline. The dispatch audit phase keeps retry inserts separate from the original cohort.

| Owners | Tokens received | Starts before replacement | Still pending | Final ack root, 1, 2, 3 |
| --- | ---: | ---: | ---: | --- |
| Go → Go → Rust | 2 | 4 | 60 | 200000, 200001, 200000, 200000 |
| Go → Rust → Go | 1 | 4 | 60 | 200002, 200001, 200001, 200000 |
| Rust → Go → Rust | 1 | 6 | 58 | 200003, 200001, 200002, 200000 |
| Rust → Rust → Go | 1 | 7 | 57 | 200003, 200001, 200001, 200002 |

All 16 partitions reached range 3 and covered every original task ID. All 256 runs completed once. The 21 interrupted runs required start event 3, start-to-close timeout 4, reschedule 5 and attempt two at event 6. The remaining 235 required a single start at event 3. Exact histories and a bounded follow-up poll after 75 seconds found no duplicate starts or extra delivery. Counts at the crash vary with scheduling. Ack coverage does not imply immediate physical deletion.

[First run 52934661526](https://github.com/auenkr/temporal-rs/actions/runs/52934661526) stopped on gRPC code 9 in all four arms. The passing run logged FailedPrecondition with “Context timeout is too short.” on interrupted seven-second polls for both implementations. The eval allows that status only for remaining polls during the outage. First delivery and recovery polls must succeed. No Matching runtime divergence was established.
