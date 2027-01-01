# Reverse cursors across Continue-As-New

The live append case at 6f83efc84 kept the current run unchanged. Pinned
Go 6f1263af4e13f70502187053004d4680d582e043 in
`service/history/api/getworkflowexecutionhistoryreverse/api.go` resolves
the current run on a fresh request. On continuation it rejects a conflicting
explicit run and assigns the cursor run before validating the branch.

In history_reverse, prepare a separate chain before each mixed handover.
Save event 4 and its cursor while closeOutcomeWorkflow waits. Signal
Continue-As-New and wait for the successor to complete before swapping.
Derive the successor ID from the old close event and check the link back
in the new start event. Keep the original ID before the SDK follows the chain.

After the swap, the saved bytes without a run ID must return [3] then
[2,1], retaining the old run and tip 4 until exhaustion. Fresh reads of
the predecessor include its close. Both explicit successor and current
reads match the successor's forward history in reverse. Combining the
successor ID with the predecessor cursor must return Go's InvalidArgument
message. Replay those same bytes with the original ID and a larger limit
to verify the whole pre-transition remainder after the rejected request.

[Actions run 53035195055](https://github.com/auenkr/temporal-rs/actions/runs/53035195055)
passed at c415f1693. Both Go controls and the Rust → Go and Go → Rust
swaps logged original=isolated successor=verified replay=ok. No runtime
change was needed. This covers a completed successor on PostgreSQL.
