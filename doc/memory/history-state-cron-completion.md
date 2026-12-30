# Successful cron snapshot continuations

Dispatch `history-state-backfill.yml` with `cron_completion=true`.
The Go source starts an @every 3s workflow with no retry policy.
Complete each predecessor with its run ID as the result, then cancel
the last run by worker command. Native delivery stays blocked.

At Go pin 6f1263af4e13f70502187053004d4680d582e043,
`common/util.go` sets the cron initiator even on the first run.
The root has no previous run ID and can schedule its first task in a
separate batch. In `service/history/api/respondworkflowtaskcompleted`
the completion handler emits WorkflowExecutionCompleted with a new
run ID and calls handleCron with the result. The next start carries
the schedule, original input and previous result, with attempt one,
positive backoff and no continued failure.

Rust permits this five-event linked completion and a worker-canceled
cron successor. Linked snapshots bypass current. The terminal snapshot
uses BrandNew. Existing predecessor and late successor checks enforce
run links and schedule identity when the adjacent runs are available.
Failed cron continuations, timeout-driven cron and combined retry
policies are outside the new path.

[Run 52807414448](https://github.com/auenkr/temporal-rs/actions/runs/52807414448)
on ab7070561 passed formatting, eleven Rust tests and both receivers.
Both two-run and all six three-run orders passed. Each receiver fetched
22 chain histories once each. Only the canceled run became current.
Duplicate and full replay retained schedule, completion results, run
links, attempt, branch identity and decoded SQL events. A stale
predecessor returned Aborted without refetch or checked SQL row changes.
