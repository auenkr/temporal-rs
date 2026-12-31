# Closed updates and scheduler integration

Branch `wip/dec31-updates-scheduler-438329e3b` at
`b94b88295ff657a4fadbd33544547062f7c85d94` starts from main `438329e3b`.
It includes History through `e35bcdc5b`, prior evidence and scheduler
`00a119837..aa26238a5`. Conflict resolution retained main's selectors,
added timer SKIP and ALLOW_ALL, and excluded SKIP from the three-start
buffer path alongside cancellation and termination. Cache behavior and
production activation guards remain unchanged.

[Preflight](https://github.com/auenkr/temporal-rs/actions/runs/52927354275)
formatted `a0cdd8eca`, checked Go and Rust formatting, passed locked
workspace Clippy for all targets with warnings denied and checked History
with `eval-scheduler-chain`. Applying the Actions patch produced the same
tree `7dad5e5eea0951d12c5053f96fc74be3269c8119`.

The CI API returned zero runs for the tested SHA before dispatch and one
afterward. [Full CI](https://github.com/auenkr/temporal-rs/actions/runs/52928115329)
passed on attempt one in 24m05s including workspace checks, both release
builds and all eight lanes. The [verifier](https://github.com/auenkr/temporal-rs/actions/runs/52928115329/job/163874692385)
reported 22 scenarios passed in each of 23 reports. All eight attempt-one
eval artifacts and both binaries were nonempty, unexpired and associated
with the full tested SHA at verification.

For focused coverage and unsupported cases see [closed updates](history-state-closed-updates.md)
and [scheduler handovers](schedule-selected-handover.md). This evidence
is separate from the tested branch.
