# Direct reverse History pagination

`history-reverse.yml` calls the paired PostgreSQL runner with `history_reverse` instead of its default deletion scenario. Base `68ee3ba3`, Go gitlink `6f1263af4e13f70502187053004d4680d582e043`. Only History changes; Frontend, Matching and Worker remain Go.

The completed SDK fixture has three persistence batches. A page size of one requests nodes, not individual events: expect `[5,4]`, `[3]`, `[2,1]`, then no cursor. Check the outer continuation's run and event bounds but forward the original bytes, including the opaque persistence token. Do not compare randomized IDs between databases. Instead compare complete protobuf responses and page slices on the same execution across takeovers.

The mixed lane runs Rust → cold Rust → Go → Rust. Each new host's first direct reverse read resumes the preceding host's saved first page without an explicit run ID. The Go control repeats with Go only. `SwapHistory` waits for ring removal and checks the replacement executable; `historyConn` records the peer and status. Malformed bytes and a different explicit run ID must match pinned Go's InvalidArgument messages.

Pinned Go `service/history/api/getworkflowexecutionhistoryreverse/api.go` captures the last version-history item on the first request and retains it while `NextEventId` moves. Check both tip ID and version on every nonterminal page. Also compare each event with the corresponding forward History event via the Go Frontend so a shared reverse-only content omission cannot pass.

Actions run 52059106924, job 160967735948, passed both lanes at `ba01a3a5`. Mixed logs show History PIDs 23349 → 23430 → 23479 → 23556 and both expected InvalidArgument messages on each host at 127.0.0.1:7234. Scope is a closed, single-branch PostgreSQL execution and History process restarts, not database restarts, archival or concurrent writes.
