# History pending activities and mixed BufferAll timers

`wip/dec31-history-schedule-b1f25d318` combines History `b0a093a46..4edde0587` and schedule `b7dc25cad..0d2d093ab` above `b1f25d318`. The tested commit is `ad8c85e124db4da16ac9f941d0ba06ff629ba93b`.

History applied cleanly. Three conflicts in the eval workflow, Go selector and production matrix script were resolved by adding `scheduler_timer_all_mixed` alongside `scheduler_pending_patch` and the existing timer selectors. The mixed case receives the same five-minute timeout as the queued and BufferAll cases. The [heartbeat experiment](worker-heartbeat-stagger.md) stays eval-only. Cache actions, CI reuse, retry selection and the strict Worker gate were unchanged.

[Formatting preflight](https://github.com/auenkr/temporal-rs/actions/runs/52894949160) checked out the tested commit. Go eval and Rust workspace formatting produced the identical Git tree `f2ed647de96a0d6878b7108a19598980c6c26c4a`.

The CI API showed zero runs for the SHA before dispatch and one after completion. [Full CI](https://github.com/auenkr/temporal-rs/actions/runs/52895056422) passed with `full=true` on attempt one. [Workspace checks](https://github.com/auenkr/temporal-rs/actions/runs/52895056422/job/163756130542), both builds and all eight lanes passed. The [matrix verifier](https://github.com/auenkr/temporal-rs/actions/runs/52895056422/job/163764611933) confirmed 22 passing scenarios in each of 23 reports, including all isolated Worker comparisons. All eight attempt-one eval artifacts and both binary artifacts were unexpired and matched the tested SHA.

The full matrix covers its standard scenarios. Separate focused evidence is recorded for [pending activities](history-state-pending-activities.md) and [schedule handover](schedule-selected-handover.md).
