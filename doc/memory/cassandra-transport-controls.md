# Cassandra transport: production decision

Keep the distinct `writeTimeout` rejection in `15b288d6b`. No runtime,
driver, registry source or lockfile changes are part of this branch.
[Actions 51950794919](https://github.com/auenkr/temporal-rs/actions/runs/51950794919)
at `7a8d4ddff7be32639581841a4dc284a047873db0` passed all eight stock
controls, formatting and example Clippy. **Passing means the test reproduced
the differences**, not that the drivers are interchangeable under stalls.

## Reproduction

`cassandra-transport.yml` uses the pinned Go connector (gocql 1.7.0) and
the unchanged Rust Matching connector (Scylla 1.10.0), one data connection
per host and a disposable Cassandra 4.1 node. The CQL v4 relay runs on
loopback over TCP and verified mutual TLS, recording connection IDs, stream
responses and monotonic events. It waits for each entire marked SELECT
before replacing its padding with a small SELECT for the real database.
Unmarked setup and recovery traffic is forwarded unchanged. No mutations
are injected. Both sessions must read again after each scenario.

The request budget is 1200 ms. Go uses a 300 ms write deadline except in
the split case, where it inherits 1200 ms. Rust explicitly verifies the
300 ms guard before connecting with inherited settings. Timings from this
run are examples, not performance claims.

- **Blocked:** two synchronized 12 MiB requests; the relay stops reading
  for 2100 ms after the first prefix. Go sent a partial frame and no full
  probe on either transport. TCP calls returned writev errors at 609/610 ms;
  mTLS calls returned write errors at 300/2106 ms. A socket deadline is not
  a bound on every concurrent caller's cleanup latency. Rust callers timed
  out near 1202 ms. On both transports the relay completed **both frames**
  on the same connection after the two Rust futures had already returned,
  checked by a marker written after both joins. Never infer an unapplied
  mutation from a request timeout or blindly replay an ambiguous operation.
- **Split:** 750 ms read pause on a large request plus 750 ms response
  delay. With identical inherited budgets Go succeeded in 1519/1532 ms;
  Rust returned `RequestTimeout` near 1203 ms. This demonstrates that
  adding a write timer alone cannot reproduce Go's response semantics.
- **Slow:** 650 ms reply delay with no stalled write succeeded for both,
  even though Go's write budget is only 300 ms. **Late:** 1800 ms reply
  delay timed out near 1201 ms for both; a subsequent read succeeded.

## Supported API and minimum dependency boundary

The Actions registry check reported 1.10.0 as the newest non-yanked stable
Scylla release. Its `client/session_builder.rs` offers coalescing, TCP buffer
sizes, connect and keepalive timeouts, not a replaceable transport, fatal
writer deadline or per-stream flush notification. `client/execution.rs`
wraps the entire request runner in a timeout. `network/connection.rs`
submits serialized requests through a channel and `network/connection/stream_slots.rs`
marks dropped waiters orphaned. Cancellation does not retract queued frames.
The writer drains `try_recv` until empty before flushing; disabling the
coalescing delay does not bound that drain. In contrast gocql `dial.go`
disables write coalescing for TLS, `conn.go` sets deadlines on direct writes
or coalesced flushes and starts the response timer after the write.

An upgrade or a wrapper around `query_unpaged` cannot supply this behavior.
The smallest credible dependency change is a supported, versioned driver
release with an opt-in session policy covering these coupled paths:

1. Pass the resolved write and response budgets to each host connection.
   Leave existing driver defaults untouched for other consumers. Collect a
   bounded batch before writing, capped by frames, bytes and coalescing time;
   admit a single oversized frame alone. Avoid coalescing TLS for Go parity.
2. Apply one absolute deadline across `write_all` and `flush` for that
   batch, never reset on partial progress. On expiry or partial error fail
   the router, discard the stream and wake queued and in-flight callers.
   Never resume a partial frame on a replacement connection.
3. Associate a flush result with each submitted stream. Start the response
   budget at successful flush, handle replies arriving before that signal,
   and keep caller cancellation separate from both timers. Preserve orphan
   safety, paging, retries and outer RPC deadlines. Bound queue admission
   separately rather than spending the response budget there.

Do not adopt the earlier runner-only batch timer as a fork: it covered an
unbounded drain and left the whole-request clock in place. Before removing
the guard, require a reviewed, pinned dependency and rerun these controls
with parity expectations, plus sustained producers, partial flush, cancelled
waiters, reconnect, paging and ambiguous LWT outcomes. The relay cannot
prove kernel-level byte offsets or production multi-node failover. Discovery
still reads peer metadata even with seed filtering; see
[connection settings](matching-cassandra-config.md).
