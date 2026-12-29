# Ordinary History peer evidence

Base `7dd31d295`. Pick `1faaa1129` (equivalent to `f733ad58a`, pick once) then
`c8e1f8d55` together. The push caller is scoped to the isolated branch.
The ordinary `all` History trace still runs the original inventory report
before either supplemental checker. The two-scenario selector tests the
joins only. It cannot certify a complete inventory or change an earlier total.

## Reading the files

Under each `history-peers/{go,rust}`, match the nested call objects in
`describe-calls.jsonl` and `child-tasks.jsonl` to the corresponding raw
`calls.jsonl` multisets. The six original fields stay intact. Concurrent
calls can finish in different orders. Use the run ID in the supplemental
record, never the position of an identical successful deletion row.

For each fresh queue deletion, the pre-delete PostgreSQL query joins the
current pointer to its execution. It reads the namespace UUID, run UUID and
current status (1 running or 2 completed) without an additional History RPC.
The SDK's final typed missing response, empty visibility and zero execution
and pointer counts are in `deleted-<run>.json`. Each failed Describe after
its successful deletion must agree on the literal workflow and run IDs,
message and empty NotFoundFailure detail. The raw wrapper sees Unknown.
gRPC OnFinish, serviceerror conversion and the SDK must all give code 5.
The SDK sample is the final successful absence check, while the sidecar
retains every failed Describe during polling. `describe-check.json` lists
the rejected mutations for each implementation.

Child completion task identities are checked against `child-events.jsonl`
read after the trace window closes. Parent-close termination can precede
pickup. A missing task response cannot be attributed to termination solely
from a matching status string.

These joins apply only to newly captured evidence. The original four
unmatched Describe observations lack per-run state labels. Preserve their
original classification and the strict and supplemental reports unchanged.

## Focused verification

[Actions job 162283474052](https://github.com/auenkr/temporal-rs/actions/runs/52459125950/job/162283474052)
passed on `c8e1f8d552c8a145a74f38123faf33941d8ba006`, artifact
[`evals` 18119274304](https://github.com/auenkr/temporal-rs/actions/runs/52459125950/artifacts/18119274304).
Each History implementation passed both deletion states and rejected all
13 mutations. Both reported Unknown, wire/semantic/SDK 5, NotFoundFailure,
SQL 0/0 and visibility 0.

Both terminated children recorded WorkflowTaskCompleted with one reply and
close event 5. Go run `01a2c067-8da3-71c7-b5e1-a8d6b87d97b6` and Rust run
`b0baa891-7f1a-4ae9-9232-95579499be98` exercised the completed task path.
This run did not reproduce a child task rejection or closure before pickup.
