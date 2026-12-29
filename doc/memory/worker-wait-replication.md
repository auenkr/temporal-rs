# Shared migration activity WaitReplication

Base `1731e3123`. The [stock inventory](worker-watermarks.md) lists the
missing replication wait. In migration/handover.rs the workflow obtains
per-shard minimum task IDs before calling WaitReplication. Namespace state
changes come later and stay outside this binding. The [History configuration
guard](worker-watermarks-live.md) is an independent pick, `3f0bf906d`.

Pinned Go `6f1263af4e13f70502187053004d4680d582e043` implements the loop in
service/worker/migration/activities.go. Read History with system/preemptable
metadata and exactly the requested remote cluster filter. Require the shard
count, sort by ID and report the first missing cluster even when another
shard is lagging. Missing progress here is retryable, unlike WaitCatchup.

A positive maximum with zero acknowledgement and an absent or epoch
acknowledgement timestamp must wait. Otherwise equality with the maximum
suffices. For unequal IDs the acknowledgement must meet the per-shard
minimum (zero for missing keys) and either the task gap or time gap must
be within tolerance. Duration units are nanoseconds. The wait sleeps one
second, records an empty heartbeat and reads fresh progress.

## Scope and integration

The isolated wait and watermark constructors share queue registration code
but produce separate registries. Each uses the existing `evals-migration-`
validation, exact task namespace and activity name, default compatibility
copies and dedicated classic and sharded names. No registry is attached to
startup. Preserve the combined count/list bindings and the dev-only
test-dispatch dependency when integrating.

The comparison uses Go SDK test activity registration and Rust registry
dispatch with recording History services. Go queue labels follow pinned
source. Rust uses paused time and observes its heartbeat channel. No Matching
polls, heartbeat RPC, active replication, remote access or handover occurs.
Rust cancels immediately during the delay. Go sleeps before the next
context-aware call, so cancellation timing is outside the comparison.
Go readiness gauges and diagnostic logs are outside the Rust binding.
Stock activation still needs complete shared registries and lifecycle
coverage, including WaitHandover and all mutation dependencies.

## Verified evidence

[Actions 52524415873](https://github.com/auenkr/temporal-rs/actions/runs/52524415873)
passed on `98d31485bb4016fe4dbe98e2568d32125a1a2886` after runner formatting.
Artifact 18145228865 holds both traces, the pin, source excerpts and the
format patch applied in the follow-up. All 48 rows matched byte for byte
across the four routes.

* Equality, exact task tolerance, exact time tolerance, initialized zero
  acknowledgement and null minimum map completed after one read.
* Excess lag, unmet minimum and unset acknowledgement each needed one
  heartbeat and a second read. An Unavailable on that second read remained
  retryable, as did an immediate Unavailable.
* Wrong shard count and missing remote progress matched Go's retryable
  messages. Unsorted shards 3, 1, 2 reported missing progress on shard 2
  even though shard 1 was lagging.

The worker-batch server check, three isolation tests, two watermark tests
and three wait tests passed. Rust cancellation during the first delay
prevented another read. Invalid namespace, wrong dedicated name, mutation,
local activity and absent input probes made no History call. The ignored
live watermark probe belongs to the earlier disposable History run.
