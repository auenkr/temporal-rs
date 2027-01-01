# DescribeTaskQueue enum compatibility

Pinned Go `6f1263af4e13f70502187053004d4680d582e043` compares the numeric
`ApiMode` and `TaskQueueType` directly in `service/frontend/workflow_handler.go`.
The Rust Frontend used generated prost accessors that substitute the default
variant when a client supplies an unknown number. A nonzero unknown mode
therefore admitted partition names through legacy validation. A future
queue type could also be rewritten to Workflow before reaching Matching.

Compare the raw fields in `workflow_handler/task_queues.rs`. Only mode zero
allows partition names. Enhanced mode always routes the description through
Workflow. In other modes only a zero queue type defaults to Workflow.
Preserve nonzero unknown values on normal queues for the peer to interpret.

Use `EVALS_DESCRIBE_QUEUE=true` with the isolated mixed held-update fixture.
`workflow_describe_queue.go` issues identical public requests against both
Frontend listeners sharing Go Matching. The queue is empty and generated
per run to allow full protobuf equality on successful legacy status reads.
Compare exact InvalidArgument messages on reserved partition names. The
Rust handler test captures unknown type 99 at the Matching boundary.

[Focused Actions run 53059942210](https://github.com/auenkr/temporal-rs/actions/runs/53059942210)
passed candidate `0cffef67f` with driver `0a7b040c3`. Restoring the old
getter comparisons on the runner made the regression test fail as expected.
After restoring the candidate all seven task queue handler tests passed.
Eight paired gRPC checks agreed. Mode zero accepted the partition. Modes
1, 99 and -1 rejected it. The four root checks returned equal status-bearing
responses for default and activity types in modes 0, 99 and -1.

Scope is enum handling at the Frontend boundary. Unknown queue types were
checked with a recording Matching client only. Live Rust Matching and
pre-1.24 Matching responses using reserved legacy fields were outside this
run. The existing legacy response limitation remains in `protobuf.md`.
