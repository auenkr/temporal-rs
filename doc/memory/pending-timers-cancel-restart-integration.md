# History timer rebuild and CancelOther restart integration

`wip/dec31-timers-34ce50776` at `935e19a265c3dcaea74e599bcea6a5b715ea616e` combines History `615fe32c9..afc72ff27` and schedule `02b7a25b1..1fc47a698` above `34ce50776`. History applied cleanly. Two conflicts in the eval workflow and production matrix script were resolved by adding `scheduler_timer_cancel_restart` alongside the existing selectors. The [scheduler Clippy fix](pending-timers-cancel-integration.md), heartbeat eval isolation, cache actions, retry selection and strict Worker gate remain intact.

[Actions preflight](https://github.com/auenkr/temporal-rs/actions/runs/52902886507) reproduced tree `57438be14d82e670d9763d22950c420d21312acf` after Go and Rust formatting. Locked workspace Clippy passed for all targets with warnings denied. History also compiled with `eval-scheduler-chain` enabled.

The CI API showed zero runs for this SHA before dispatch and one after completion. [Full CI](https://github.com/auenkr/temporal-rs/actions/runs/52903529485) passed on attempt one in 20m55s, including [workspace checks](https://github.com/auenkr/temporal-rs/actions/runs/52903529485/job/163783769204), both builds and eight eval lanes. The [matrix verifier](https://github.com/auenkr/temporal-rs/actions/runs/52903529485/job/163791796280) confirmed 22 passing scenarios in each of 23 reports. All eight first-attempt eval artifacts and both binary artifacts were unexpired and matched the tested SHA.

Focused coverage and limits are documented separately for [History timers](history-state-pending-timers.md) and [schedule cancellation restart](schedule-selected-handover.md). The restart case starts after acknowledgment of the cancellation request, while the leader remains open.
