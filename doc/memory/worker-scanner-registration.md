# Guarded scanner registration in Worker startup

[Actions 52566802111](https://github.com/auenkr/temporal-rs/actions/runs/52566802111/job/162648136479)
passed at `e18cac4f7` on integrated base `9500695cd`. The
[manual comparison](../../.github/workflows/scanner-registration.yml)
builds the Worker CLI once with worker-batch, uses pinned Go peers and
keeps the history inventory separate from the disposable PostgreSQL
scanner and visibility stores. Global tests passed 22 with three ignored.
All four scanner target guard tests passed.

## Registration dependency

Pinned Go `6f1263af4` in `service/worker/scanner/scanner.go` selects
queues separately from handlers. Scanner.Start registers the task queue,
History and executions workflow/activity pairs on each selected classic
scanner queue. Rust previously installed only each queue's own pair.
The global Worker now builds a shared registry from the admitted SQL
dependencies. A second queue receives a copy only when it has its own
binding. Each cron still starts on its original queue.

The existing global namespace, per-scanner opt-ins, dynamic settings,
loopback database checks and disabled History retention requirement
remain intact. No new poller starts by default. Go skips the executions
scanner startup on SQL. Rust keeps its explicit execution dry-run
binding separate and does not advertise an unbound executions handler.
Build ID and schedule scanners are unchanged.

## CLI results

With both dynamic settings enabled and neither scanner opt-in set, the
scoped global Worker was active but both scanner queues had zero workflow
and activity owners and neither cron existed in the eval namespace.
With both opt-ins the Rust Worker owned both queues and started both
twelve-hour schedules. No scanner pollers appeared in temporal-system.
The executions queue stayed unpolled in both namespaces in the paired case.

The History workflow and activity ran on the task queue scanner queue
and left all seeded tasks intact. The task queue workflow and activity
then ran on the History queue, removed three expired tasks and their
idle queue, and retained the live control at range 7. Each activity
started on attempt one. Go and Rust replay accepted both histories.

This checks scoped startup and handler dispatch. The History inventory
was empty. It does not establish stock activation, execution repair or
automatic retention deletion.
