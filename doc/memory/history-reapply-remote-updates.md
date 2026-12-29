# Active History reapplication of remote workflow updates

Base `b4d3a0548`. Use the manual **History direct ReapplyEvents** workflow
with `remote_updates=true`. Enabling `remote_close` alongside it retains the
cancellation and termination checks. One job uses Rust History followed by
a fresh pinned Go History, Go Frontend and Matching, and disposable PostgreSQL.
The fixture sends directly to port 7234 and checks the actual gRPC peer.

The running path checks the target update registry (including in-memory
entries) by admitted request ID or accepted protocol instance ID. Source
event identity and target update ID are distinct deduplication keys. The
selection pass tracks earlier admissions in the same batch before mutating
the cached run. An acceptance without a request contributes no new admission.
For a closed run the old registry is not the reset branch's registry.
The existing mutable-state reset logic preserves admitted origin and turns
a request-bearing acceptance into an admission with REAPPLY origin.
See pinned Go service/history/api/reapplyevents/api.go and
service/history/ndc/workflow_resetter.go at `6f1263af4e13f70502187053004d4680d582e043`.

Per owner the fixture checks local-version filtering and missing accepted
payload, repeated source events, a different source event for each existing
update ID, and a closed execution reset. It compares request content and
origin, contiguous version-1 history, pending workflow task, current run,
SQL buffered admission pointers, and unchanged row versions on
no-ops. The closed case also checks the failed task's base and new run IDs
and rereads the original history unchanged.

Scope ends at durable admission. This does not exercise worker processing,
an in-memory-only pending update, replication fork resolution, or every
malformed event. The separate Rust Admin mixed-batch guard now uses an
unsupported options update after a signal.

[Initial run](https://github.com/auenkr/temporal-rs/actions/runs/52580407608)
stopped on Rust after public admission 3. The initial fixture incorrectly
expected a positive SQL admission pointer. Pinned Go historybuilder/event_store.go
buffers UpdateAdmitted in add() and workflow/mutable_state_impl.go copies
the pointer before flush. The corrected fixture requires exactly BufferedEventID
(-123) and EmptyEventID (0) in SQL and separately checks real positive event
IDs in public history. No service change was made for this observation.

[Paired job 162703049952](https://github.com/auenkr/temporal-rs/actions/runs/52582578679/job/162703049952)
passed on `10ba650f0` with both options enabled, 26 direct RPCs, ten update
SQL snapshots, twelve close snapshots and formatting checks. Both owners
showed running row versions 2, 2, 3, 3 and next IDs 3, 3, 5, 5. Both reset
targets admitted event 5 and scheduled task 6 with next ID 7. Both retained
the buffered pointer pair in every admission. The follow-up restores the
original push filters and leaves the new scenario opt-in.
