# RawHistoryV2 metadata on retained replication branches

At 59863e132 the V1/V2 handoffs exercised a current-index change while
preserving branch bytes. Rust V2 required an exact stored token on resume.
Pinned Go 6f1263af4e13f70502187053004d4680d582e043 in
service/history/api/getworkflowexecutionrawhistoryv2/api.go calls
RefreshBranchTokenAfterRead in service/history/api/token.go. It searches
all live histories for exact bytes first, then for matching tree and branch
IDs. The refreshed token goes on the selected history in the response and
in the saved VersionHistories. The live current index must not replace the
cursor's selection. V1 has no corresponding refresh.

Use the existing disposable PostgreSQL fork, keeping the storage cursor
and query bounds. Simulate stale root metadata with an unknown field or
omit the fork ancestor after reading [1,2]. Check node 3 from the shared
prefix and node 4 from the correct suffix against persisted bytes. Verify
the entire version snapshot in each continuation and terminal exhaustion.
An explicit exclusive end (6,10) selects the fork in both directions even
when the snapshot current index is zero. The switch cases separately
exercise default bounds after the selected history becomes noncurrent.

Scope and limitations

- Rust reuses its live lookup before the resumed read. Go retries after
  reading. This fixture does not move storage during an in-flight read.
- Rust retains its rejection of unknown branch identities for nonempty
  reads. Go logs a foreign identity and keeps the page as read. Missing
  executions and pruned branches are outside this test.
- The probes use default validation and replacement settings. They exercise
  direct raw History reads with seeded divergence, not a remote replication
  stream, archive migration or shadow-mode configuration.

[Actions run 53045307927](https://github.com/auenkr/temporal-rs/actions/runs/53045307927)
passed at c844f78ba, including formatting, both Go controls, Go → Rust and
Rust → Go explicit fork refresh, both current-index switches and the
existing concurrent V1/V2 readers. No SQL conflict code changed.
