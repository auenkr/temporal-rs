# Sticky query timeout, cache reset and History replacement

Enable GATEWAY_STICKY_CLEANUP=true with the [stalled query controls](frontend-gateway-stalled-query.md).
After the existing Frontend handoffs restore the original Frontend, the
extra case uses a separate workflow and SDK worker. Keep Frontend and Go
Matching alive. Replace only History, Go to Rust or Rust to Go, with each
Frontend. Use the disposable Actions databases temporal_gateway_poll_
followed by the original History and Frontend names separated by an underscore.

The handler enters before the 250 ms HTTP deadline. Release the worker
after the two-second sticky dispatch timeout and require NotFound for the
late answer and its duplicate. The worker interceptor records the queue of
the poll that actually delivered each standalone query. Inspect the run's
PostgreSQL executions.data as WorkflowExecutionInfo before dispatch, after
expiry before recovery, with History stopped, and after the successor query.
Compare the exact sticky queue, timeout and last completed workflow task
started event ID. This case never calls ResetStickyTaskQueue explicitly.

## Baseline

[Run 52657974124](https://github.com/auenkr/temporal-rs/actions/runs/52657974124)
at bb0a41a52 initially expected a durable clear and a normal queue after
replacement. Both expectations were wrong. [Artifact 18203935079](https://github.com/auenkr/temporal-rs/actions/runs/52657974124/artifacts/18203935079)
shows all four cases retained the sticky name, two-second timeout and
started event 3 throughout. Both successors delivered the next query on
the original sticky queue. Pinned Go resetstickytaskqueue returns a Noop
update after clearing the cached state. No workflow task or persistence
write is needed. Commit d31cc2c55 corrects the assertions.

The difference was visible before replacement. Both recovery queries
(SDK and HTTP) went to the normal queue under Go History and the sticky
queue under Rust History with either Frontend. Rust kept the Matching
call alive but lost the cleanup when the HTTP caller expired.

## Runtime change

Commit 7516734b9 keeps the cache reset inside the separate sticky task.
It bounds the reset by five seconds and reacquires the same run after
dispatch. A completed run, closed shard, session binding, changed queue,
changed timeout or later completed workflow task prevents stale cleanup.
Only the caller can issue the normal queue fallback. The callback clears
cached stickiness without persisting the mutation. Bound sessions and
normal queries retain their caller lifetime.

## Verification

[Run 52660524885](https://github.com/auenkr/temporal-rs/actions/runs/52660524885)
at ee6cc0290 passed all four combinations, including formatting.
[Artifact 18204835200](https://github.com/auenkr/temporal-rs/actions/runs/52660524885/artifacts/18204835200)
retains all 16 SQL observations. Each execution kept its original sticky
name, two-second timeout and started event 3. All four held queries used
sticky routing, all eight subsequent SDK and HTTP queries used normal
routing, and all four successor queries used the original sticky queue.
The prior 16 late-answer cases, duplicate checks and HTTP controls passed.

This verifies routing in the absence of another workflow mutation between
expiry and takeover. It does not race a newer assignment or session against
cleanup, compare Rust Matching, or assert byte equality of unrelated fields.
