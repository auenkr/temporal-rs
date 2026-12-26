# Cassandra socket write deadlines: experiment only

Production: `15b288d6b0d60cda990b13721c0affc8caf63963` (Actions 51943361042).
Experiment: `7f3756618785bdafb90f0548df8f3f70e30b2b31`, Actions
[51948430240](https://github.com/auenkr/temporal-rs/actions/runs/51948430240).
The checked-in connector still rejects a distinct positive `writeTimeout`.
The dedicated workflow patches only its disposable checkout and a private
copy of the locked Scylla 1.10.0 source. No workspace dependency override,
registry edit, production binary or production lockfile change is needed.

## What the controls measured

Pinned Temporal Go `6f1263af4e13f70502187053004d4680d582e043` defaults
`connectTimeout` to 10s outside debug, `timeout` to connect timeout, and
`writeTimeout` to timeout. Positive values override each stage. gocql 1.7.0
`conn.go` sets a deadline on the connection just before a direct write or a
coalesced flush, including CQL reads. It starts the response timer **after**
writing. A socket timeout can leave a partial frame, so the connection closes.

The loopback relay stops consuming a large outbound frame after setup and
stays blocked for 12s. The TLS case stalls encrypted bytes before a separate
verified mTLS relay to disposable Cassandra 4.1. Both clients send one padded
16 MiB SELECT, not a database mutation. An explicit Go routing key bypasses
the token-aware policy's preliminary prepare; a leading CQL comment prevents
gocql auto-prepare. Without these, a second write or empty pool can obscure
the first failure. The Go observer checks a timed-out network write; Rust
checks the driver's broken-connection write error. Both must successfully
read again on the same session after losing the connection.

Observed wall times in milliseconds, one run including serialization:

| Transport | Write budget | Go | Experimental Rust |
| --- | ---: | ---: | ---: |
| TCP | inherited 1200 | 1213 | 1210 |
| TCP | explicit 300 | 312 | 309 |
| mTLS | inherited 1200 | 1203 | 1211 |
| mTLS | explicit 300 | 312 | 309 |

These are functional checks, not latency benchmarks. Rust's probe uses a
6s statement timeout so the independent 1200ms inherited writer deadline
is observable. With equal budgets the normal Scylla whole-request timer can
win before the socket deadline. The experiment does not prove caller error
parity, nor does it measure a fully default 10s stall.

## Recommended boundary

Seek an upstream optional per-session writer deadline (driver default off),
propagated through connection and host settings to the common writer above
TCP and rustls. Apply the resolved Go budget there, not only to mutation
statements. Start after dequeue, cover partial writes and buffered flush, and
on expiry return a fatal write error so the existing router drains in-flight
streams and replaces the connection. Do not retry ambiguous writes in the
adapter. A local fork maintained by line-number patches is not a production
solution; keep the guard until an equivalent supported API is available.

This prototype times an entire writer batch, including coalescing delays.
Unlike Go, Scylla drains incoming requests while writing; sustained traffic
could exhaust the batch budget despite continuous progress. A production
implementation needs bounded batches, a defined timer boundary after
coalescing, and tests for partial flush, concurrent streams, cancellation,
slow readers, setup, reconnect and response-vs-write timer races. This does
not change TLS handshakes, DNS SNI or discovery. Seed filtering still reads
`system.local` and `system.peers` and requires matching advertised addresses;
Go can skip initial peer lookup. See [connection settings](matching-cassandra-config.md).
