# Matching Cassandra: bounded writes and independent replies

Base `e5abe9821`, pinned Temporal Go `6f1263af4e13f70502187053004d4680d582e043`,
gocql 1.7.0. Only Matching opts into the vendored Scylla 1.10.0 session
policy. See [source and license provenance](../../rust/vendor/scylla/TEMPORAL.md).
The dependency is a direct path, not `[patch.crates-io]`. Its upstream
tests and benches are retained for review and reproduction. The import is
about 80k lines, not 80k lines of new logic. Review the local delta with
`git diff ca6b26492153b9298cf89a5b7a520c67ff9f0502 -- rust/vendor/scylla`.

## Why the driver boundary matters

The stock driver's `client/execution.rs` times the entire request. Dropping
that future after submission can orphan a stream without stopping the writer.
In Actions 51950794919 both blocked SELECT frames completed at the relay
after both callers timed out, on TCP and mTLS. A 750 ms write stall plus
750 ms response delay failed a 1200 ms request budget while Go succeeded.
A mutation-only timeout, transport proxy or global session reset is not an
equivalent fix. Do not integrate the earlier runner-only driver experiment.

The Matching connector resolves connect (10s by default), response (inherits
connect), and write (inherits response) independently, using positive overrides.
It disables the default whole-request deadline, not explicit statement or
caller deadlines. It opts into the following contract for all CQL frames:

- Queue reservation still precedes stream allocation. TCP yields once to
  coalesce, then collects at most 32 frames and 256 KiB before writing.
  Oversized frames travel alone. TLS does not coalesce, following gocql's
  `dial.go`. A queued orphan removed before sending releases its stream ID.
- One deadline spans all partial writes and the buffered flush. Failure
  breaks the connection via the existing router: stop the reader and writer,
  drain queued work, fail outstanding slots and notify the connection pool.
  A partial frame is never resumed. No replay is added by the connector.
- Successful flush notifies each stream of the same monotonic timestamp.
  Response deadlines start there, not at dequeue or when the waiter next runs.
  The existing stream slots retain early replies and discard late replies
  after caller timeout. A response timeout is not a write error and is not
  retried by either built-in retry policy. Other service guards are unchanged.

## Evidence and limits

Actions 51952452470 passed all ten paired cases through a test-only entry
before enabling distinct write timeouts. Actions 51953300727 repeated them
through the public connector and passed five focused driver tests, including
cancel-before-dequeue, a full batch followed by a stalled flush and upstream
slot lifecycle checks. Actions 51953300764 passed store controls and
51953234003 passed live fairness. No registry source or build-time patch
is used. The separate driver test target uses its upstream development lock
from the same verified archive, not the application dependency graph.

`cassandra-transport.yml` compares both clients over loopback plaintext and
verified mutual TLS, one pooled data connection each. The relay reads a
marked CQL v4 frame in full before stripping padding from the read-only
SELECT and forwarding it to a disposable Cassandra node. Two simultaneous
12 MiB SELECTs must both fail on a blocked socket with only a partial frame
observed, for 300 ms explicit and 1200 ms inherited limits. The same session
must recover. Both clients must pass split 750+750 ms and 650 ms response
cases, and time out on a 1800 ms response with a 1200 ms response budget.

This proves outcomes, not identical scheduler timing: Go sometimes reports
a second error after TLS cleanup or two TCP write budgets; Rust fails all
pending calls when the first write deadline breaks that connection. The
limits are per batch and per response, not an absolute RPC deadline or
queue wait bound. The admission channel remains bounded by count, not total
bytes. Cancellation after transmission starts cannot undo a mutation. Read
back ambiguous operations before retry. The fixture does not simulate every
LWT outcome, long-run load, failover or kernel buffer size. Seed-only mode
still reads peer metadata; TLS validation does not provide DNS-SNI routing.
Track upstream security fixes and prefer replacing this fork once an
upstream release passes the same controls without local changes.
