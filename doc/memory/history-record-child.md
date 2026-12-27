# RecordChildExecutionCompleted retry contract

Pinned Go 6f1263af, `service/history/api/recordchildworkflowcompleted/api.go`:
once the pending child has been removed, a duplicate on a still-running parent
returns NotFound (`Pending child execution not found.`), not an empty success.
This is compatible with delivery retries: Go's active transfer executor and
Rust's `services/history/transfer.rs` treat NotFound as terminal for this RPC.
After the parent closes without a reset, the message instead identifies a
completed workflow. The first-run ID is checked only when supplied, and a zero
initiation version is the legacy unversioned request, not a version mismatch.

`history_record_child` shares the verification fixture's SDK workflows, SQL
parent/child linkage and history checker. Before completion, malformed and
unlinked notifications exercise validation precedence without a close payload.
They must not alter the parent row or pending child map. Normal History transfer
delivers the first real completion. Replay the child's actual close event using
its persisted parent clock and initiation, twice explicitly and once by current
run, before and after replacing only History with Go. Require one child lifecycle,
no pending child, unchanged execution version/next ID/info and the original
result. Retry again against the closed parent. No resend, reset redirect,
retention-deleted parent fallback or multi-run child is exercised here.

Stacked on 77ea126f. The combined compile gate precedes `History record child
retries` (artifact `history-record-child`). Source-derived expectations only
until the paired job completes.
