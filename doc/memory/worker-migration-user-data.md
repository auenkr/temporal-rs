# Task queue user data migration children

Based on `09985f4df`, after the isolated catchup workflow. The classic and
sharded parents in pinned Go `6f1263af4e13f70502187053004d4680d582e043`
both need a leaf workflow that seeds task queue user data. See
`force_replication_workflow.go` and `sharded_parent_workflow.go` under
`go/service/worker/migration`. Only the sharded activity has the Sharded
prefix. Both children use the same flattened PageSize, RPS and Namespace
payload. Integer rates such as 1 must encode without a decimal suffix.

Opt in with `migration::user_data::register` on an isolated registry.
There is no startup binding or live replication activity. A missing parent
is rejected defensively in Rust. The comparison covers child starts only.

## Contract

* Schedule a seven-day start-to-close activity with a 30-second heartbeat,
  10-second initial retry delay and five-minute maximum interval.
* Signal `task-queue-user-data-replication-done` to the parent workflow ID
  with an empty run ID, so a continued parent can receive it.
* Successful seeding sends an empty string. Failed seeding sends the full
  activity error text including its cause. Successful signal delivery
  completes the child in both cases. Failed delivery fails the child.

## Probe

A pinned Go SDK worker polls a loopback mock service with no activity
pollers. It receives full workflow histories and returns commands. The
fixture synthesizes the corresponding activity and signal events and
retains the task inputs, replies and closed histories. Rust processes each
task with a fresh run and compares the activity ID, type, queue, encoded
payloads, all four timeouts and retry policy, signal namespace, target,
name and payload, and terminal result or failure message. Both replayers
consume the resulting histories. The three cases per family use rates
1, 1.5 and 2. No actual queue scanning, retry clock, parent continuation,
cross-cluster delivery or service takeover is exercised.

## Evidence

[Actions 52252246425](https://github.com/auenkr/temporal-rs/actions/runs/52252246425)
at `89ee46d46a2cae5cfe745eb72a98e8149e0caa9a`, job 161586018718,
artifact 18031289266, passed all 18 command comparisons, six Go and six
Rust replays of the same six histories, and focused Clippy with warnings
denied. Family 0 is classic and family 1 is sharded. The runner's rustfmt
patch was empty. Earlier 52251468180 passed Go only, then failed building
the Rust fixture because WorkerOptions has a private field. Set the public
fields on a default instance. Keep the deprecated signal namespace check
because the pinned SDK still sends it.

These two registrations plus catchup account for three of the nine Go
migration workflow names in isolated fixtures. None are active on shared
queues. Remaining dependencies include the sharded worker, both classic
force replication versions, the sharded parent and both handover versions.
