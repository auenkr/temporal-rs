# Persisted execution age and shared History scanner wiring

The scoped poller previously used a fixed minimum age and a fixed QPS
while Global registered its own dynamic settings. Both now use
history::register_configured for the workflow and activity. The activity
reads QPS once per invocation and minimum age per branch. Inventory, Admin
authority, namespace selection and queue startup remain with the caller.
Stock activation and the server's disabled verification guard are unchanged.

Select persisted=true in worker-history-retention-live.yml to use the
live poller on disposable Actions PostgreSQL. The existing direct client
and response-only age modes remain available. The persisted fixture checks
the terminated execution and its distinct running successor, then updates
only the exact seed's WorkflowExecutionInfo.LastUpdateTime. The update
requires matching original bytes and the expected current successor.
Exactly one row must change. A forced History reload must return the
original database state with only the timestamp changed. The poller checks
the persisted nanoseconds without modifying the response.

[Actions 52601392275](https://github.com/auenkr/temporal-rs/actions/runs/52601392275)
at 411359fcc passed TestHistoryRetentionLive in both jobs. Both jobs
subsequently failed on the same rustfmt line wrap in the poller test.
[Formatting 52602457278](https://github.com/auenkr/temporal-rs/actions/runs/52602457278)
passed at f2be99032. These are separate functional and formatting results.

* [Go History and Admin](https://github.com/auenkr/temporal-rs/actions/runs/52601392275/job/162767914848)
  read 2026-12-28 17:00:13.758972166 UTC twice for 01a2c363-9795-7183-ab70-d38ee9d5d9c5.
* [Rust History and Admin](https://github.com/auenkr/temporal-rs/actions/runs/52601392275/job/162767915208)
  read 2026-12-28 17:03:49.469837506 UTC twice for 44019240-35de-4499-822e-22d8800089af.

Both arms preserved the 27-hour-old execution on a registry miss, deleted
it through Admin after resolving 24-hour retention plus a two-hour buffer,
then removed only its 72-hour-old inventory branch on a History miss. A
second branch for that exact target was 47 hours old and kept its tree
and node through all passes under the 48-hour minimum. Each pass recorded
three successful inspections, one skip and zero errors. The running
successor and recent closed control retained their database state.
This is a seeded persisted timestamp, not elapsed wall-clock expiry.
No live QPS throughput or production deployment was tested.
