# Update admission and scoped deployment integration

Source `b060f1eb2` combines the [remote update admission comparison](history-reapply-remote-updates.md) through `7954572f1` with [controller restart](worker-deployment-controller-restart.md) at `f2ffd4aaf` and [deletion](worker-deployment-delete.md) through `0cbea35bb` on `b4d3a0548`.

[Combined provider job](https://github.com/auenkr/temporal-rs/actions/runs/52585430834/job/162712950504) passed on `d42a55c75`. Only the disposable push trigger differs from the source revision. Both deployment flags were enabled together. Keep both Go fixtures and compare the provider, deletion and controller markers in one ordered diff.

Go and Rust each reported two current families at revision 1. Inactive versions closed and were forgotten with the controller absent and attached. Each controller completed one status query and received two signals across failure, recovery and failure after restart. The [artifact](https://github.com/auenkr/temporal-rs/actions/runs/52585430834/artifacts/18171893759) retains both logs. The manual workflow was restored.

Deletion still requires the additional matching namespace opt-in. This job covers scoped Workers with Go peers. Admission evidence comes from the separate paired History job. Public deletion across different Frontends and interrupted deletion are outside this comparison.
