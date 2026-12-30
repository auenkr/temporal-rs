# Repeated run timeouts after Continue-As-New

Use `timeout_exhausted=true` on `history-state-backfill.yml`. Native
delivery stays blocked. The Go source continues a root into a run with
a four-second run timeout. Leave every subsequent task unpolled so
the timer executor creates the actual retry histories. Maximum attempts
is two for three-run chains and three for four-run chains. The root
does not count toward the continued run's attempt limit.

At Go pin 6f1263af4e13f70502187053004d4680d582e043, the retry decision
in `service/history/workflow/retry.go` counts the first attempt.
The timer executor records IN_PROGRESS and a new run ID when another
retry is scheduled. When the finite limit is reached, the close records
MAXIMUM_ATTEMPTS_REACHED without a successor. This differs from both
execution deadline expiration and a missing policy.

The Rust snapshot path checks the start-to-close failure, consecutive
attempt numbers and matching policy limits when a neighboring run is
available in either delivery direction. A retry must follow a non-root
run. A linked timeout must have another attempt available, and an
exhausted retry must close at its declared finite maximum. Linked runs
still bypass current. The scope remains three-event run timeouts with
a scheduled, unstarted first task. Execution-wide expiration, cron,
standalone timeout roots and timeout after task start remain guarded.

[Focused run 52791165398](https://github.com/auenkr/temporal-rs/actions/runs/52791165398)
on ece60951b passed Go and Rust formatting, the focused Rust tests and
both receivers. All six three-run orders plus forward and reverse
four-run orders passed. Each receiver fetched 26 chain histories once
apiece. Only the exhausted retry became current. Duplicates preserved
events, attempts, branches and links. A stale immediate predecessor
returned Aborted without changing checked SQL rows or refetching.
Full-chain replay retained the same owner. Other four-run orders were
not exercised.
