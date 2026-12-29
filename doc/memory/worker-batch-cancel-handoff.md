# Partial cancellation heartbeat and Worker replacement

The strict 11-success gate failed in both directions in
[job 162422916218](https://github.com/auenkr/temporal-rs/actions/runs/52501088995/job/162422916218)
at `bfdcb4c73f93cd0db5b5e005a963cc7ee82f5d5c`.
[Handoff artifact](https://github.com/auenkr/temporal-rs/actions/runs/52501088995/artifacts/18136297197)
has seven-day retention.

The [static chain](worker-batch-public-chain.md) uses the same capped query
and pacing. The public SDK checked all 13 running workflow/run pairs and
the exact 11 selected pairs before requesting cancellation. Each direction
used a fresh namespace. Within each arm the Go Frontend, History and Matching
processes, databases and namespace stayed fixed. The launcher verified
SIGKILL and reaped the system Worker after an attempt-one partial heartbeat.
The SDK reread the pending activity and counted visible cancellations before
the launcher started a distinct process. The checker bound the heartbeat
and attempt-two activity to the batch run and the expected Worker identities.

Go→Rust and Rust→Go both saved page one, two successes, no errors and an
estimate of 11. Three cancellations were already visible while stopped.
Both replacements supplied the exact saved cursor. The retry returned
2+2+2+2+0 rows. Each batch reported 10 successes. Each of 11 target
histories had exactly one cancellation request and ended canceled. Both
excluded workflows completed without a cancellation request. Read-only SQL
verified 14 executions, current rows, histories and visibility rows per
arm, with 11 canceled and three completed.

## Same-language controls

[Job 162427885399](https://github.com/auenkr/temporal-rs/actions/runs/52502555853/job/162427885399)
at `35ef85002f48f249db1caacbef4336f2f462cfc6` failed the same strict gate.
[Restart artifact](https://github.com/auenkr/temporal-rs/actions/runs/52502555853/artifacts/18137926069)
also has seven-day retention. Go→Go and Rust→Rust matched saved=2,
visible=3, resumed cursor, attempt two, retry rows 2+2+2+2+0,
reported=10 and the full history and SQL outcomes above. Go reused its
hostname-based identity. The reaped PID and new PID distinguish the
processes. Rust identities included their distinct PIDs.

This reproduces the discrepancy on pinned Go alone. The observed numbers
are consistent with page-level progress lagging a completed cancellation.
The running/paused filter excludes closed workflows on retry, leaving
eight eligible rows to add to two saved successes. The count sample
does not identify which workflow left the query. These runs establish
neither a Rust-specific regression nor successful progress accounting.
The job-result failure prevents the later full chain and mutation gates
from completing. Preserve the 11-success requirement.

Use `a258ce905` then `b484811e` on the static chain. Skip temporary
push triggers and removals. The manual workflow takes `handoff=true`
for cross-language replacement or `restart_control=true` for same-language
restarts. Controls require the observed 2/3 gap. A different timing
window is inconclusive for this comparison. No production changes.
