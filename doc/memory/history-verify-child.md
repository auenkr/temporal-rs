# VerifyChildExecutionCompletionRecorded with a real child

Go 6f1263af's `verifychildworkflowcompletionrecorded` reads the parent. A
closed parent short-circuits verification. The fixture therefore pauses the
parent twice: while the child is waiting, then after receiving its result but
before closing. Both phases use the same persisted initiation ID and version.
The parent's child map supplies the child run, checked against the child's own
SQL parent link. Existing `verifyChildHistory` checks both histories and rejects
duplicate child lifecycle events; reuse it rather than a second history parser.

For a started child, Go compares workflow ID, not run ID. A different run ID
must still return typed WorkflowNotReady; a wrong or absent child workflow ID
must return NotFound. Verify explicit/current parent, invalid inputs, missing
parent, future event and unknown version. With an open parent, repeated success
requires the pending map entry to be gone. The same future event succeeds only
after parent closure. Check that verification does not advance the parent's
record version or history or change its execution info or pending map.

`History verify child completion` uses the shared compile gate and separate
Go/Rust History runs with Go peers, artifact `history-verify-child`. No resend,
replication conflict, zombie parent or cross-cluster behavior is exercised.
Stacked on 641062aa. Await the paired runner result before claiming parity.
