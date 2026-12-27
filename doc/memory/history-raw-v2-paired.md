# Direct raw History V2

Actions run 52065168967, job 160987001708, passed both lanes at `21bc1b44`. The job logged direct HistoryService/GetWorkflowExecutionRawHistoryV2 calls to 127.0.0.1:7234 and confirmed both Go → Rust and Rust → Go cursor transfers, including all four error checks on each owner.

Existing `admin_reads.go`, `admin_parity.go` and replication backfill use the Admin service. `history_cursor.go` tests direct V1, whose boundaries are inclusive. The standalone `history-raw-v2.yml` calls History directly at 127.0.0.1:7234 and reuses V1's guarded disposable PostgreSQL fork fixture. No import API is involved.

Pinned Go `service/history/api/getworkflowexecutionrawhistoryv2/api.go` uses exclusive bounds, defaults a missing ID or version, and resolves an unmatched end against end minus one. On the version-10 fork ending at 5, `(6,10)` selects the fork. Start `(4,10)` with current end maps to LCA `(3,0)` and excludes node 3. Adjacent `(4,10)` and `(5,10)` select the fork but return no batches or cursor. Exact page-size fills may require a final empty page.

The eval checks selected history, persisted node IDs and proto3 bytes, normalized continuation fields, progress, termination, and exact InvalidArgument responses for negative start, absent histories, changed end version and changed run. Transfer opaque tokens both ways. Use cursor histories rather than the newest execution tip for normalization; Rust also requires the selected branch token to belong to the persisted execution. Deleted executions, branch-token refresh, malformed wire bytes and concurrent branch changes are outside this fixture.
