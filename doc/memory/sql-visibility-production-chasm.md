# Production CHASM visibility routing

At 4c07ec5db the interop visibility registry recognized only the synthetic
visibilitytest.record component. Its manager comparison could not establish
production alias behavior. In temporal-server the production frontend passes
Unsupported to workflow_handler as the fallback. The handler wraps it in
StandaloneRegistry before constructing the SQL visibility manager. That
wrapper already handles activity.activity, nexusoperation.operation and
scheduler.scheduler. Worker schedule invariants reuse it. History background
and Matching supply empty registries to their workflow managers. The current
CHASM list/count callers are the frontend and Worker schedule invariants.
Do not replace every empty registry with the test registry.

The first missing dependency on the standalone read path was Go's system
alias lookup. WithBusinessIDAlias registers a WorkflowId alias and
chasm/visibility.go accepts that alias with or without Temporal. Rust's
production mapper required exact strings. TemporalActivityId and
TemporalOperationId therefore failed before SQL. TemporalScheduleId had a
separate converter fallback. The production mapper now accepts the prefixed
form only for registered WorkflowId aliases. Ordinary component fields keep
exact spelling. Unknown archetypes still delegate to the existing fallback.
No change to feature checks, namespace replication transport, service
registration, namespace filters, or default division selection.

[Focused run 52947152846](https://github.com/auenkr/temporal-rs/actions/runs/52947152846)
passed at 10e772b32. Dispatch Persistence with only chasm_business_ids
enabled. The Go oracle uses each pinned library's NewNilLibrary registration.
The Rust test checks 36 mapper results including cross-component names and
unregistered prefixed fields. For all six business ID spellings on MySQL,
PostgreSQL and SQLite it checks the generated filter for both the archetype
division and workflow_id. This verifies production mapper and SQL conversion
without starting services or executing SQL. The separate MySQL manager eval
still uses a synthetic registry. Namespace mutation visibility and enabling
non-legacy replication remain outside this change.

## Live frontend handoff

[Focused run 52950206154](https://github.com/auenkr/temporal-rs/actions/runs/52950206154)
passed at fc926f435. Dispatch Persistence with only live_business_ids enabled.
The pinned Go cluster created three activities and three Nexus operations
with paired business IDs on unpolled queues, plus an ordinary workflow
sharing target-0. The harness verified distinct run IDs and replaced only
the frontend with the production Rust temporal-server binary. History,
Matching and Worker stayed on Go with the same PostgreSQL databases.

Each frontend returned one matching run and count one for ActivityId,
TemporalActivityId, OperationId and TemporalOperationId on all three IDs.
WorkflowId list and count returned only the ordinary workflow for target-0.
That gives 26 checked responses per frontend. This verifies live gRPC
routing and division isolation for Go-created rows on PostgreSQL.

[Initial run 52948836259](https://github.com/auenkr/temporal-rs/actions/runs/52948836259)
exhausted Go's default namespace visibility quota of 10 requests per second.
Retrying the entire sequence kept consuming the quota. The focused client
now paces unary calls at five per second on both frontends. Server limits
and feature guards remain unchanged.
