# Read-only SQL reconciliation for the SDK canary

Base a35b44979. Build the independent checker in Actions with
`go -C evals build -mod=readonly -o ../bin/check-canary-sql ./cmd/check-canary-sql`.
The public SDK client remains separate. Run after the launcher exits
and before discarding the PostgreSQL service, from the repository root.

```bash
DBNAME="canary_$arm" VISIBILITY_DBNAME="canary_visibility_$arm" \
  bin/check-canary-sql "$RESULTS/$arm"
```

Inherit SQL_HOST=127.0.0.1, SQL_PORT=5432, SQL_USER and SQL_PASSWORD
from the disposable Actions job. The checker accepts matching database
suffixes of four g/r letters or frontend, history, matching and worker
for the separate rollback launcher. The namespace comes from the
Frontend entry in before.json. Additional live/ manifests and changed
PIDs are outside this check. Continue using the SDK and process checks.

Each database has its own read-only repeatable-read transaction, rolled
back after SELECTs. There is no atomic snapshot across databases. Stop
writers first. Neither retained SDK artifacts alone nor another arm's
database can stand in for the original pair.

* Validate the three planned results and nine distinct run IDs, child
  and continuation links, public histories and closed visibility page.
* Resolve the namespace to its binary ID. Match every execution's
  decoded identity, type, queue, closed state and status, and next
  event ID. Require six distinct current workflows pointing to completed
  children and successors on the matching execution shard.
* Follow the execution's single branch for each run. Decode history_node
  batches in node order, check shard, branch, contiguous IDs and compare
  each event with the SDK protobuf. This fixture has no forked branches
  or reset ancestors. It does not audit unrelated orphan trees.
* Require the same nine run identities, workflow types, queues, terminal
  statuses, close presence and history lengths in executions_visibility.
* After successful reconciliation, require 15 precise rejections against
  independent in-memory copies. They cover missing or duplicate rows,
  next event and state corruption, a stale current predecessor, missing
  history, branch, node and event corruption, open or incorrect visibility
  and wrong namespace. No database writes are used for these controls.

## Isolated verification

[All Go](https://github.com/auenkr/temporal-rs/actions/runs/52460457094/job/162287831359)
at 700400f5d verified nine executions, six current pointers, nine histories
and nine visibility rows. All 15 negative controls passed. The runner
formatted the Go files before building. The next revision applies that
formatting and adds the named database suffixes used by the rollback
launcher. No rollback session was started by this checker.

[Rust History with three Go peers](https://github.com/auenkr/temporal-rs/actions/runs/52460988211/job/162289558181)
at 91dea74ec passed formatting and verified the same counts and all 15
rejection controls. Both checks used temporary branch-only Actions
workflows removed after verification. These two fresh arms are the full
SQL evidence. The earlier 16-arm SDK matrix and the separate rollback
run did not retain database snapshots and gain no SQL coverage here.
