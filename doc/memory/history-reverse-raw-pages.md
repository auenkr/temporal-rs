# Reverse and admin raw History pagination

Go source pin `6f1263af4e13f70502187053004d4680d582e043`. No runtime change was warranted for these paths.

- Workflow reverse reads in `service/history/api/get_history_util.go` call `ReadFullPageEventsReverse` in `common/persistence/history_manager_util.go`. Rust already uses `read_full_page_events_reverse` in `engine/history_reverse.rs`. Count visible events across filtered storage reads and keep complete batches. For five events in batches of 2, 1 and 2, reverse page sizes 1 and 2 yielded lengths [2, 1, 2] and [2, 3]. The test store walks equal node IDs oldest transaction first in reverse, matching SQL's negated transaction IDs.
- Admin `getworkflowexecutionrawhistory` and `getworkflowexecutionrawhistoryv2` in Go each issue a single `ReadRawHistoryBranch` on the normal path. Rust does the same in `engine/replication/raw_history.rs` and `backfill.rs`. An empty page can carry a live token. With inclusive end 5 for V1 and exclusive end 6 for V2, node IDs were [[1], [], [], [3], [4], []] at size 1 and [[1], [3], [4]] at size 2. Both tests check cursor progress, exhaustion and exact decoded events. Workflow history's raw transport uses a separate full-page helper in Go.
- Rust workflow task history and appended suffix reads already loop over continuations in `engine/tasks.rs` and `engine/history.rs`. These were inspected only.

## Verification

Test-only picks after `4b9b13812` with forward fix `80767b680` are `1b844b725` then `5ec434c51`. Skip the temporary workflow trigger. First run 52508344994 passed the eight tests and mutation checks but failed rustfmt on one call.

[Run 52508976936, job 162449584847](https://github.com/auenkr/temporal-rs/actions/runs/52508976936/job/162449584847) on `5ec434c518321524a8050987c1988c50f9277be7` passed all eight tests and formatting. Substituting single reads in both workflow directions on the disposable runner failed both reverse tests and three forward tests. Both admin tests and the exact-limit forward control stayed green. The final workflow is manual-only.

Scope is Rust shard APIs with a synthetic store compared to pinned Go source. No live Go, PostgreSQL, transport or V2 branch refresh was exercised in this check.
