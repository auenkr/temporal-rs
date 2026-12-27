# Direct ReapplyEvents and owner lifetime

The existing replication_reapply driver calls Admin. This fixture uses the
global namespace harness but directly invokes History on 127.0.0.1:7234
without gRPC retries. Version 1 is local, version 2 is remote. A foreign
source run ID must route to the active current run. The Go and Rust lanes
each keep Go Frontend, Matching, Worker and standby; only active History
is replaced. The fixture checks actual executables, SQL shard range, record
version, next event, signal count, pending task and full event attributes.

Pinned Go 6f1263af4e13f70502187053004d4680d582e043 keeps appliedEvents in
memory (mutable_state_impl.go). The resetter records the source run, event
ID and version, not a signals_requested_sets row. A double delivery within
one batch plus a warm retry should commit one event. A fresh Go owner must
first see that persisted event unchanged. Redelivery after restart is
expected to commit one more event, not to provide durable exactly-once
delivery. The test checks this distinction rather than assuming permanent
deduplication. No force-reload probe between warm retries.

Actions: History direct ReapplyEvents, history-direct-reapply-{go,rust}.
Runtime evidence pending. Scope: running global workflow, signals only,
transition history disabled. No replication implementation changes.

Schedule job 52064921525 at 0fee4f2a uses the older workflow title but its
branch selects history_schedule_task, asserts the sole manifest scenario,
and names the artifact history-schedule-task. This is source verification,
not a claim that the queued run passed.
