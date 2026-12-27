# RecordActivityTaskStarted: race, replay and stale IDs

Stacked on `ca5365efdd0f2a760f3056ecdcc2041b04357d70`. The limiter scenario
already sends a start twice but checks success only. Rust's shard context
test previously required identical responses. Go's `recordactivitytaskstarted`
returns early for a matching request ID: only scheduled event, scheduling
time, priority, started time, attempt and clock survive. A different request
ID fails before stamp validation. The Rust test now expects that projection.

`history_activity_start` uses one paired Actions job with disposable stores,
all-Go versus Rust History with Go peers. Do not poll Matching: two direct
History clients on one connection race for a single retryable activity. The
winner is nondeterministic. Require one success, one typed TaskAlreadyStarted,
then exact replay even with a changed stamp. Verify the persisted winner,
clock, transient event ID, attempt and times, and absence of new history
events before and after Go takes over. This does not prove simultaneous
execution inside the server or cover versioned pollers.

An old non-activity ID returns ErrActivityTaskNotFound. At or beyond the
next event ID, Go retries ErrStaleState (two handler attempts); Rust drops
the lease and reloads once. The probe compares the final status to Go's
conversion of the sentinel. It does not inject a genuinely divergent cache.
The stale stamp error also carries the activity ID, type and current stamp.
These are source-derived expectations pending Actions evidence.

## First-response follow-up

Run `52060282331`, job `160971478940`, failed the compound first-response
assertion on `03f2c4a0`. The supplied response shows event 5 without a task
ID. The excerpt alone does not identify the leg or show the expected event.
Do not treat it as a paired pass or a confirmed Go failure.

Pinned Go `6f1263af4e13f70502187053004d4680d582e043` returns the scheduled
event from `GetActivityScheduledEvent`. `ApplyActivityTaskScheduledEvent`
caches a pointer; `historybuilder/event_store.go` assigns task IDs in place.
Rust's `ShardContext::cache_event` clones the event before `history.finish`
assigns task IDs to the outgoing batches. A warm read can therefore return
zero while durable history and a cold Go owner see the assigned ID.

Branch `t3/history-activity-start-oracle` refreshes only active scheduled
activity cache entries from finalized batches. It still checks exact full
event equality and replay before and after takeover. A mismatch now reports
both IDs and both events separately from the other first-response fields.
The coordinator confirmed the Rust leg failed in `52060282331`, then reported
Actions rerun `52064151940` passed at `3924fe26e87145a66ead19f8c41320cf191b72ff`.
The scheduled event comparison still includes the assigned task ID. This is
paired start-race evidence, not a run of the subsequent integration merge.
