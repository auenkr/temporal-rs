# History and Frontend startup on Cassandra

Pinned Go `6f1263af4e13f70502187053004d4680d582e043`, gocql 1.7.0, the
vendored Scylla driver 1.10.0. Builds on the store and ring evidence in
[the execution handoff](cassandra-execution-handoff.md).

An ordinary `temporal-server` build now starts History or Frontend on a
Cassandra main store. The `cassandra-certification` feature and
`TEMPORAL_CASSANDRA_CERT` are gone. Default stores and settings are unchanged.
Only the startup guard was widened, and only as far as the table says.

Passing runs. Rust sources and workflows are the same in all three commits; only
evals changed between them.

| Run | Commit | What |
| --- | --- | --- |
| [53181447466](https://github.com/auenkr/temporal-rs/actions/runs/53181447466) | 30feeb8ec2dac87d7de90aa66dff3d1c70ce4ee1 | `cassandra-startup.yml`: format, clippy, unit tests, recovery, secured |
| [53181111756](https://github.com/auenkr/temporal-rs/actions/runs/53181111756) | 661b606f882de4831972ac57455e5b35b9e9abbe | three nodes, two lost while no History runs |
| [53181114985](https://github.com/auenkr/temporal-rs/actions/runs/53181114985) | 661b606f882de4831972ac57455e5b35b9e9abbe | three nodes, two lost under a live History, owners killed |
| [53176745521](https://github.com/auenkr/temporal-rs/actions/runs/53176745521) | 1e2f4f6466e650975a272461b31d30dd86fdd52f | single-node stores and History |
| [53176739174](https://github.com/auenkr/temporal-rs/actions/runs/53176739174) | 1e2f4f6466e650975a272461b31d30dd86fdd52f | Matching stores and Matching cluster |
| [53176742276](https://github.com/auenkr/temporal-rs/actions/runs/53176742276) | 1e2f4f6466e650975a272461b31d30dd86fdd52f | transport deadlines |

## What starts

`reject_unverified` in `rust/crates/temporal-server/src/startup/persistence.rs`
decides, before any connection is made.

| Setting | History, Frontend | Matching |
| --- | --- | --- |
| Services in the process | exactly one | exactly one |
| Visibility | postgres12, postgres12_pgx | not restricted here |
| Secondary visibility | refused | not restricted here |
| `enableGlobalNamespace` | refused | not restricted here |
| Consistency | LOCAL_QUORUM with LOCAL_SERIAL, or unset | as the driver |
| `disableInitialHostLookup` | refused | allowed |
| Hosts, port, keyspace, shard count, `maxConns`, timeouts, datacenter | allowed | allowed |
| Password authentication, `allowedAuthenticators` | allowed | allowed |
| TLS with host verification | allowed | allowed |
| TLS without host verification, named address translator | refused | refused |

The guard's message starts with `not verified in the Rust server: Cassandra
with`. A combined process is refused even if it includes Matching. Worker is
refused earlier, as `not implemented in the Rust server: worker`; internal
frontend is refused by the guard. Run these services with Go.

To widen the table, extend `cassandra_startup_test.go` first, then the guard,
its unit test and this file together.

## Lost replies

`driver_error` in `temporal-matching-cassandra/src/lib.rs` follows Go's
`ConvertError`. No response in time, a request timeout and a Cassandra write
timeout are `Timeout`. Overloaded is `ResourceExhausted`. An Invalid error about
the disk usage threshold is `PersistenceStorageLimit`. The rest, including read
timeouts and broken connections, is `Unavailable`. Appending history turns a
timeout into `AppendHistoryTimeout`.

The distinction matters because the persistence managers repeat `Unavailable`
by themselves. Earlier a write whose reply was lost was `Unavailable` too. It
was repeated, met its own result, and a committed shard update was reported
as lost ownership. Now the caller sees DeadlineExceeded, History takes the
shard again with a higher range, reloads, and recognizes the request ID when
the client repeats the call.

A connection that breaks with a write in flight still gives `Unavailable` and
an automatic retry, as in Go. Condition failures after such a retry can come
from the caller's own first write.

## Archetypes

Current-row keys follow Go: 0 and the workflow archetype use the fixed
current run ID, other archetypes the ID as a 128-bit UUID. Standalone activities
need this. Rust refused them before.

## Evidence

`.github/workflows/cassandra-startup.yml` has no shared state. Each job has its
own Cassandra 4.1 node and PostgreSQL 16. Owners follow one another.

- `TestCassandraStoreRecovery` runs the Rust and Go stores through a CQL proxy
  that withholds the RESULT of a committed write. Shard update, create and
  history append are each sent once, time out, and give the same outcome when
  repeated on purpose. Each side reads, updates or deletes rows of a custom
  archetype from the other.
- `TestCassandraStartup` runs real processes with 16 shards. History goes
  Rust, Go, Rust and, in the other order, Go, Rust, Go, with Frontend and
  Matching of the first implementation. Across these exchanges: activity
  retry, held activity, timer, child, external signal and cancel, duplicate start,
  standalone activity, signal, continue-as-new, reset, terminate, visibility
  listing and deletion. Both orders must leave the same multiset of event types
  (workflow task events left out).
- `recovery` mode also loses the reply to a live signal batch. The batch is
  sent once, the RPC returns DeadlineExceeded, the range rises, and the
  repeated request writes nothing and leaves one signal event.
- `secured` mode uses password authentication, an authenticator allowlist, a
  datacenter, `maxConns` 4, postgres12_pgx and a mutual-TLS relay. It first
  checks nine refusals, including a wrong password.

In the proxy test, count shard updates by `SET shard = ?`. Asserting ownership
is an UPDATE of `range_id` as well, in both implementations.

## Starting servers right after an outage

Go and Rust find the cluster through `cluster_membership` rows with a heartbeat
in the last 20 s. Heartbeats are 10 to 15 s apart and fail without a quorum.
A server started soon after quorum returns can miss the survivors and answer
`Not enough hosts to serve the request`. [Run 53176748617](https://github.com/auenkr/temporal-rs/actions/runs/53176748617) and
[run 53176751642](https://github.com/auenkr/temporal-rs/actions/runs/53176751642) failed like that. Later runs logged survivors whose
last heartbeat was 25 s and 41 s old at that point. Wait for fresh heartbeats, as
`cassandraHeartbeats` in `cassandra_live_test.go` does. The cutoff and the
cadence are the same in Go's `common/membership/ringpop/monitor.go`. The
failure with only Go processes was not reproduced.

## Fixture notes

- Cassandra 4.1 puts a warning before the result of the first PREPARE after USE
  (frame flag 0x08). A proxy that reads statement IDs has to skip it.
- Go's Cassandra store dereferences `Checksum`. Give snapshots and mutations one.

## Not covered

- Independent hosts, several datacenters, sustained partitions, a crash
  during Paxos. The three-node runs use one runner.
- Overlapping History owners. Every owner exits before the next one starts.
- Cassandra's own TLS listener. The relay ends TLS.
- Load. `query_unpaged` with values prepares its statement on each call, which
  costs a round trip that Go's statement cache avoids.
- Elasticsearch, MySQL and SQLite visibility, dual visibility, global namespaces
  and replication, other consistency levels, Worker, combined roles.
