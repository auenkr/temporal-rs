# Registered remaining-execution checks on PostgreSQL

[Actions 52507529397](https://github.com/auenkr/temporal-rs/actions/runs/52507529397)
passed at `0ad5f05570762ee26a7dcbabd1a1870f294c26f9` over `85c7c4550`.
[Artifact 18138458370](https://github.com/auenkr/temporal-rs/actions/runs/52507529397/artifacts/18138458370)
contains the identical JSON traces, three snapshots and the runner formatting
patch applied before compilation and retained in the follow-up.

Pinned Go `6f1263af4e13f70502187053004d4680d582e043` used SDK activity
dispatch. Rust dispatched synthetic remote activity contexts by name through
the registry from ReclaimVisibility::ensure_registry. The Worker dev dependency
enables temporal-workflow's test-dispatch feature to call the same find_activity
lookup used by worker tasks. DeleteExecutionsActivity failed lookup before
any count. No queue was polled or added to startup.

Each of nine cases read the real visibility manager once. Both sides used the
same namespace ID, all-divisions query, caller namespace and preemptable
priority. Counts were 0 for the empty namespace and 6 for the populated one.

| Cases | Outcome |
|---|---|
| Empty, nothing reported undeleted | Success |
| Six visible, first attempt, unchanged at seven, changed at eight or no prior heartbeat at nine | Heartbeat 6 and retryable ExecutionsStillExist with detail 6 |
| Six visible, unchanged at eight | Non-retryable NoProgress with detail 6 and no heartbeat |
| Zero visible with 3 reported, six visible with 6 or 9 reported | Non-retryable NotDeletedExecutionsStillExist with the reported count in message and details |

The [seven-row fixture](worker-reclaim-sql.md) used disposable PostgreSQL
17.5, a SELECT-only reader and read-only transaction defaults. All rows
matched before and after each implementation. The comparison checks emitted
heartbeat values in process. It excludes heartbeat transport, persisted
retries, live Worker routing and SQL outages. The dedicated queue still
requires the [other Go registrations](worker-reclaim-ensure.md) before
shared polling is viable.
