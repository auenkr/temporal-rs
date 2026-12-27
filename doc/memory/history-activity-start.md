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
