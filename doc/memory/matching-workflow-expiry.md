# Non-sticky expiry and fair-store handover

Base `24c6808667200833af475b77ad4e307103ff6dc0` and pinned Go
`6f1263af4e13f70502187053004d4680d582e043`. The two focused scenarios
have separate disposable databases. Each replaces the peer only after
graceful exit and both Frontend and History observing one member.
Both resolvers must agree on partition owners again before polling.

## Stock History and Matching

`matching_workflow_expiry` uses a real workflow update on a normal queue.
Go's `TaskQueueScheduleToStartTimeout` gives a speculative workflow task
five seconds even without sticky execution. A normal task instead carries
the run timeout. The test first completes a workflow task without setting
sticky attributes, then queues a heavier guard workflow and the update.
The guard pins the undeleted fair prefix. Both allocations are checked
byte-for-byte across replacement. The update workflow has two pending SQL
rows for one run, so the check distinguishes scheduled events 5 and 7.

The worker polls child partition 1. The root owns storage, and a poller
identity observed on the root confirms forwarding. The replacement task
must carry the update sequenced at 7. The worker explicitly rejects that
update and completes the workflow. The caller must observe the rejection.
History must contain the schedule-to-start timeout at 6, normal schedule
at 7, start at 8 and completion at 9. The test checks the final fair ACK,
both SQL stores, a direct empty restart poll and drained reader status.

[Stock run 53161294660](https://github.com/auenkr/temporal-rs/actions/runs/53161294660)
passed at `c90f33b4d469e839961af7139d00fd142f041ab9`. All four transitions
persisted event 5 at pass 1000, ID 2 with a five-second TTL. Go → Go,
Go → Rust, Rust → Go and Rust → Rust timed out after 5001, 5000, 5001 and
5001 ms respectively. The new normal schedule followed in the same
millisecond in each trial. The guard and replacement reached the worker,
and the expired task did not. Each stopped and restarted root had ACK
(1000, 100001), no physical rows and no remaining logical backlog.

## Fixture-only routing for task forwarding

`matching_forward_expiry` uses a disposable Go client load-balancer overlay
to select child partition 1 for writes to the private `expiryforward`
prefix. This removes random partition selection. The overlay leaves
History timers, request timeouts and Matching's forwarder untouched.
The earlier activity timeout override is disabled. The child owns SQL
and the root receives worker polls. The short activity must be persisted
in the child with an eight-second TTL and the root must record a forwarded
AddActivityTask before replacement. A live 90-second control follows the
timeout. A second live activity provides a distinct final acknowledgement
after the default deletion interval. Only live activities may reach the
root poller.

[Initial forwarding control 53162629553](https://github.com/auenkr/temporal-rs/actions/runs/53162629553)
observed an eight-second timeout, direct evidence of forwarding and a
successful live receipt on Go → Go. One row remained after that receipt.
Go checks the deletion interval on ACK advancement in
`fair_task_reader.go`. Waiting without more work does not itself trigger
another range deletion. The follow-up logs remaining levels and retains
the requirement that both stores be physically empty before restart.

[Forwarding run 53165473369](https://github.com/auenkr/temporal-rs/actions/runs/53165473369)
passed at `bf7b7095771834ac8b9979cfa3e6bbe06acc1668`. Each of Go → Go,
Go → Rust, Rust → Go and Rust → Rust recorded two root offers before
the child replacement and one schedule-to-start timeout at 8002 ms
with no start. The short allocation was (1000, 1). Both live controls
were received once at attempt one. The final ACK (2000, 100002) survived
restart, both physical stores emptied and the child restart poll was
empty. All four intermediate snapshots were already empty, so the cause
of the earlier retained row was not established. No production difference
was confirmed.

These are single trials per pairing. They do not cover a worker polling
while the peer is stopped, sticky retirement or task forwarding of the
speculative workflow itself. The stock case forwards the poll and the
route-pinned case forwards an activity task. The first build failed on a
Go import collision ([53160660749](https://github.com/auenkr/temporal-rs/actions/runs/53160660749))
and the initial routing fixture stopped on formatting
([53161318812](https://github.com/auenkr/temporal-rs/actions/runs/53161318812)).
