# Held workflow task completion

The queue_executors peer sample in 52051266755 did not establish that Rust
lost a NotFound variant: a worker can race deletion, and the peer log's
Unknown is not the direct wire status. `history_completion_order` uses three
isolated queues and checks persisted start 3 before responding. It tests a
successful empty completion and duplicate, termination before completion,
and deletion with the first token outstanding. Both deletion paths wait for
zero execution and current rows without probing History, then retry and
check absence again. Both sides must decode NotFound and match exact text.

Pinned Go 6f1263af4e13f70502187053004d4680d582e043 in
`service/history/api/respondworkflowtaskcompleted/api.go` checks non-running
state alongside missing tasks. Rust's shared `running` instead returned
`workflow execution already completed`. Only this RPC now checks running
state after lookup, preserving the separate persistence miss (quoted IDs in
`common/persistence/execution_manager.go`). No queue or deletion changes.

Actions: History completion ordering, artifact `history-completion-order`.
Inspect the direct 7234 traces and service manifests. Runtime results pending;
this tests fixed orderings, not race frequency or cache behavior after restart.
