# Closed-parent recovery and scheduler overlap integration

Tested branch `wip/dec31-children-scheduler-935e19a26` at
`438329e3bf4fedbd2e57c3b09391c7d04cd881d6` starts from origin/main
`935e19a26`. It incorporates prior evidence `88dfc3fbc`, History
`afc72ff27..96edcb643` and scheduler `1fc47a698..00a119837`.
The integration retains main's scheduler marker writes and feature split,
existing scenario selectors, cache actions and CI gates. Pending cancellation,
termination and termination restart selectors were added alongside those
already present. No subsequent scheduler or History changes are included.

[Actions preflight](https://github.com/auenkr/temporal-rs/actions/runs/52916195063)
formatted `13b04969c`, passed locked all-target workspace Clippy with
warnings denied and checked History with `eval-scheduler-chain` enabled.
Applying the runner patch reproduced its exact Git tree
`d384c7812518f61fcada3777541deff5fa40a7a5`.

The CI API showed zero runs before dispatch and exactly one afterward.
[Full CI](https://github.com/auenkr/temporal-rs/actions/runs/52916810369)
passed on attempt one in 24m48s, including [workspace checks](https://github.com/auenkr/temporal-rs/actions/runs/52916810369/job/163827207383),
both release builds and eight eval lanes. The [verifier](https://github.com/auenkr/temporal-rs/actions/runs/52916810369/job/163837159945)
reported 22 passing scenarios in each of 23 reports. All eight attempt-one
eval artifacts and both binaries were nonempty, unexpired and associated
with the tested SHA. This evidence is separate from the tested commit.

The full matrix is distinct from the focused comparisons. See
[pending children](history-state-pending-children.md),
[timers and mixed work](history-state-pending-timers.md) and
[scheduler handovers](schedule-selected-handover.md) for scope and limits.
