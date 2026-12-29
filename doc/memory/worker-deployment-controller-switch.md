# Scoped deployment controller switches and replay

Apply the net changes after `ba7ab3164` on `wip/dec30-controller-switch`. In deployment-provision-live, select controller_switch. This enables scaling and the isolated controller and skips the already verified Go baseline. The other manual modes retain the [earlier comparison](worker-deployment-rust-controller.md).

[Actions 52619651873, job 162830608152](https://github.com/auenkr/temporal-rs/actions/runs/52619651873/job/162830608152) passed at `61a5242f9`. [Artifact 18187966170](https://github.com/auenkr/temporal-rs/actions/runs/52619651873/artifacts/18187966170) includes live.log and four binary protobuf histories. Each history is named for the incoming worker. Go was pinned to 6f1263af4e13f70502187053004d4680d582e043. [Controller source inspection](https://github.com/auenkr/temporal-rs/actions/runs/52614084498) covered the Go workflow in auto-scaled-workers 782664acf475.

The private eval-controller-switch queue runs one controller worker at a time in a new evals-deployment UUID namespace. Rust owns the parent and version throughout. Go owns Frontend, History and Matching. The Go SDK worker uses the pinned workflow at CancelTimersOnDeleteVersion (3). Both implementations use local test-invoke registration receipts and no-sync. No external capacity is launched. No server startup or reserved queue selector changed.

| Closed run operation | Completing worker | Incoming worker | History |
| --- | --- | --- | --- |
| Create | Rust | Go | go-switch-add.pb |
| Add secondary | Go | Rust | rust-switch-patch.pb |
| Patch provider.details | Rust | Go | go-switch-remove.pb |
| Remove secondary | Go | Rust | rust-switch-final.pb |

Each update continued as new. The outgoing worker completed a workflow task in the next run before shutdown. The driver killed the Rust subprocess or stopped the Go SDK worker, started its replacement, and compared the full controller description on the same run ID. The next update's activity identities and final workflow task prove ownership. The last Rust worker was checked by query only. Each closed history passed the Go SDK and Rust replay engines, with two timer starts, one successful update and one ordered validation and registration pair. Each public scaling call produced one scaling summary and one completed update activity. The group counts were 2, 2 and 1.

Run 52615955409 found a UTC encoding difference. Go decoded +00:00 into its local time zone and Z into UTC. Rust now emits Z and the full equality assertion remains in place.

This test covers cold replacement between updates. It does not cover an interrupted provider call, a fired stats or validation timer, task-add signals, later workflow revisions, external providers, or stock activation. The scoped Rust path uses a five-minute initial stats window and a six-hour validation timer, carries the next poll deadline, and rejects expired timers and pending work. Replay checks command compatibility. The provider activity payloads are fixture-specific and are not interchangeable in flight.
