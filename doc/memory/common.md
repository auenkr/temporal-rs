# Configuration and common libraries (M2)

Crates: `temporal-common` (no dependency on configuration), `temporal-dynamicconfig` (uses it),
`temporal-config` (uses both). Module and item docs name the Go counterpart; this file has what is
not visible there.

## Where Go packages went

| Go package under `common/` | Rust |
|---|---|
| `config` | `temporal-config` |
| `dynamicconfig` | `temporal-dynamicconfig`; `keys.rs` is generated |
| `serviceerror` and `go.temporal.io/api/serviceerror` | `temporal_common::error` |
| `metrics`, `log` | `temporal_common::{metrics, log}`; `defs.rs` and `tags.rs` are generated |
| `backoff`, `retrypolicy`, `clock` with `hybrid_logical_clock` | `backoff`, `retry_policy`, `clock` |
| `quotas`, `cache`, `locks`, `headers`, `tasktoken`, `failure`, `payload`, `tqid` | module of the same name (`task_token`) |
| `authorization`, `api` | `authorization`, `api` |
| `primitives` with `timestamp` | `primitives`, `timestamp` |
| `util.go`: shard functions; retry policies; error classes | `shard`; `backoff::policies`; methods of `ServiceError` |
| `rpc` with `encryption`, `auth` | `temporal-rpc` |
| `contextutil` metadata, `metrics` context | `baggage` |
| building of the authorizer and claim mapper from the configuration | `temporal_config`, methods of `Authorization` |

Replaced on purpose, do not port:

- `future`, `goro`, `channel`, `locks.ConditionVariable`: Tokio (`watch`, `oneshot`, `JoinSet`, `Notify`)
- `locks.PriorityMutex`, `locks.IDMutex`, `collection.SortedSetManager`: no user in the server
- `collection` concurrent maps, queues, slice and map helpers: `Mutex<HashMap>`, `BinaryHeap`, iterators
- `log.NewThrottledLogger`: keep a `DynamicRateLimiter::outgoing(rps)` (`history.throttledLogRPS` and so on) and
  test `limiter.allow()` before the `tracing` event. Go never limits its fatal and panic levels.
- `constants.go`: each constant is defined in the crate that uses it

Not ported, and who needs it:

| Go | Needed by |
|---|---|
| `rpc.CreateLocalFrontendHTTPClient`, `cluster.FrontendHTTPClientCache` | Nexus callbacks (M5, M6) |
| `collection.{PagingIterator, IndexedTakeList, OnceMap}`, `circuitbreaker`, `effect`, `finalizer`, `predicates` | history (M6) |
| `rpc/interceptor`: everything not in the RPC section below | frontend chain (M5) |
| `util.go`: blob size limits, `GrantEagerDispatch`, merging and cloning of messages | the service that calls it |
| `telemetry` (OpenTelemetry traces), `pprof`, `deadlock`, `wideevents`, `health`, `softassert` | operations; ask the orchestrator for an owner |
| `rpc/{grpcfaults, httpfaults}`, failpoints | Go's own fault tests |

## Generated tables

`.github/workflows/common-compat.yml` builds `rust/crates/temporal-common/reference` into the pinned
Go server with `go build -overlay`, so it sees private fields without changing `go/`. It writes the
dynamic config keys, metric definitions and log tags, and commits them on `worker/m2-*` branches. A
setting with a new kind of converter makes the generator panic instead of guessing.

## Compared with Go

The job `compare` of the same workflow makes the reference program produce random cases, which
`tests/reference.rs` of each crate checks. The seed is the run id and attempt; the log shows it with the
number of cases of each kind. Rerun with that seed to reproduce a failure.

| Compared | Cases |
|---|---|
| farm hash: `Fingerprint32`, `Fingerprint64`, `Hash32` | every key of 1 and 2 bytes; all lengths below 300 bytes, below 130 also with only bytes from 0x80 up; long keys; non-ASCII text |
| `WorkflowIDToHistoryShard`, `MapShardID`, `VerifyShardIDMapping` | random and empty ids, shard counts up to the maximum |
| `tqid`: parsing, RPC names, routing and gradual change keys, parents, validation | malformed names, unknown kinds and types |
| dynamic config: every key except `testing.failpointRules` | defaults, random files with constraints, invalid values, long lists; also the number of errors and warnings of the loader |
| `GradualChange`, `RolloutAccepts` | around the switch time |
| `time.Duration`: arithmetic, text, parsing, conversion from floats and messages; `math.Pow` | numbers near the limits, malformed text |
| `backoff`: retry intervals and delays, cron; `retrypolicy` validation and defaults | overflowing policies, time zones with DST |
| hybrid logical clock: next, order | counters and clocks at their limits |
| `serviceerror`: every detail type from and to a status, classification, texts | unknown and damaged details, statuses without details |
| headers: client version check, propagation, caller info, principal, experiments | malformed versions and ranges, missing and repeated values |
| payload helpers, failure truncation, task tokens | odd encodings, limits inside a character |
| token bucket (`rate.Limiter`): allow, reserve, cancel, new limits | zero, infinite and changing limits |
| rate and burst from configured limits, share of a cluster-wide quota | negative, huge, infinite and NaN limits |
| random trees of rate limiters: single, multi, routing, per caller, priority, shared limit | delays of all reservations and the tokens of every limiter after each step |
| waiting for a rate limiter on a simulated clock | deadlines that have passed or are too early, cancelled waits, recycled tokens |
| log lines, a scrape of the Prometheus endpoint, StatsD packets (command `output`) | every kind of field; odd names and tags |
| default authorizer for every API; claims from JSON web tokens | wrong keys and algorithms, damaged tokens, permission patterns; every form of a time and of a JSON text (`claims_text`) |

The test orders the fields of a `Failure` before it compares a newly made status: Go writes them in another
order than prost, which has no meaning.

**Unit tests only**, so not yet proven equal to Go: waiting for several limits at once, which uses the
real time. There Go's error texts also differ (`rate: Wait(n=1) would exceed context deadline`); Rust has the
texts of the single limiter everywhere.

**Not compared:** the values of Tally's four gauges about itself (`tally_internal_*`, only their names
and labels are). Go keeps tag sets in one shard per processor under a random seed and counts them once per
shard and spelling, so for tags that need sanitizing two runs of Go already differ. Rust counts each
sanitized tag set once. For the same reason the generator runs with `GOMAXPROCS(1)`: otherwise the number of
`prometheus_metric_definition_conflicts` is random too. Tags in StatsD names are sorted before
comparing, because Go writes them in random order if there is a `tagSeparator`. The order of Prometheus series
such as `m{a="x"}` and `m{b="x"}` is not compared either: Go sorts by label values only, so it is random.

The generator keeps the UDP socket of every StatsD case open. `Stop` of Go's Tally handler does nothing, so
the scopes of finished cases send for as long as the program runs, and the kernel may give a later case the same
port. In run 51534433467 one case received `tally.internal.*` gauges without its prefix that way.

With OpenTelemetry two tags such as `a-b` and `a_b` become two labels with the same name in a scrape, which
Prometheus rejects. That is Go's behaviour, and Rust does the same.

The evals compare rendered configurations (`evals/scripts/compare-render-config.sh`): every file in
`go/config`, byte for byte.

## Farm hash

`temporal_common::farm` is a port of `dgryski/go-farm` and the only implementation in the workspace.
CI fails if the crate `farmhash` comes back into `Cargo.lock`, even indirectly. Its version 1.1.5 differs
from Go in three ways:

- `fingerprint32` and `hash32` of 1 to 4 bytes are wrong if a byte is 0x80 or above.
- `fingerprint64` is wrong for keys of 128, 192, 256, ... bytes.
- 5 to 24 byte keys overflow in `fingerprint32`, which panics in debug builds.

Who hashes what in Go, to judge what the first point could have affected ("short": at most 4 bytes):

| Caller | Key | Short and not ASCII? |
|---|---|---|
| `calcRampThreshold` in `worker_versioning.go` and matching's `version_rule_helpers.go` | workflow or run id | **yes**, a workflow id: other side of a ramp than Go |
| Elasticsearch bulk processor (`Hash32`) | visibility task key: shard and task numbers | no, ASCII; the hash also stays in the process |
| membership ring, `service_resolver.go` | `host:port` of members; lookups by shard number, partition, namespace id, or in the replicator the source cluster's name | only a tiny non-ASCII cluster name |
| `GradualChange` | the caller's key; a task queue partition gives a key with namespace, name and type | no for partitions |
| `RolloutAccepts` in replication's `stream_sender.go` | workflow id | **yes** |
| other `RolloutAccepts` (heartbeats, CHASM schedules, Nexus) | namespace name, NUL, id | only with an empty or tiny namespace name, so no in practice |
| `WorkflowIDToHistoryShard` | namespace id, `_`, workflow id | no, the namespace id has 36 bytes |
| replication queues, time skipping notifier | namespace id, `_`, ... or run id | no |
| `user_data_manager.go`: parent of a sticky queue | RPC name of the sticky queue | only a tiny non-ASCII sticky queue name; SDKs put a UUID in it |
| `task_util.go`: SQL task queue id | namespace id and more | no |
| schedule jitter in `spec.go` | nominal time and seed | no, the time alone is longer |
| CHASM component ids | fully qualified name | no, ASCII |
| `util.go`: hash in error messages | error text | **possible**, only shown in the message |

In Rust only `shard`, error hashes, `GradualChange` and `rollout_accepts` used the wrong values; matching and
membership had their own correct copy.

## Headers of the current request

Go carries received gRPC metadata in the context. `temporal_common::headers::scope` keeps it in a
Tokio task-local instead.

- The scope holds *all* received metadata, not only the caller. Go forwards caller, client version,
  experiments and principal from the same place, and authorization needs headers that are never
  forwarded. `propagate_current` sends on only what `headers.Propagate` does in Go.
- A server interceptor calls `scope(metadata, future)`. `with_caller` is Go's `SetCallerInfo`.
- Without a scope the caller is empty, like `GetCallerInfo` on a plain context.
- `tokio::spawn` loses the scope. Use `scope::spawn` for work that belongs to the request, and
  `scope::background` with a caller of its own for everything that outlives it. Otherwise background
  work would be billed to the rate limits of whichever request started it.

## RPC (`temporal-rpc`)

`Connection` takes the place of `grpc.ClientConn`, `Factory` of `RPCFactory`. Every unary call sends the
current headers and adds the trailers it receives to `temporal_common::baggage`, Go's metrics context and
`contextutil` in one. The history and matching services should

- add `trailers::BaggageLayer` as the outermost layer, which sends `metrics-trailer-bin` and `contextmetadata-*`.
  A Go frontend takes user latency and log tags from them. It runs outside `headers::scope`;
- wrap handlers in `errors::respond`, which catches panics and shortens messages (`ServiceErrorInterceptor`);
- call `Authorization::new_authorizer` and `new_claim_mapper` of `temporal-config` for the frontend's `Gate`.

Connect as a client. One `Factory` per process; it must be made inside a Tokio runtime:

```rust
let tls = TlsProvider::new(config.global.tls.clone(), &metrics)?;
let factory = Factory::new(&config, Dependencies { /* see its fields */ })?;
let connection = factory.history("10.0.0.1:7234")?;  // matching, local_frontend, remote_frontend
let client = HistoryServiceClient::new(connection)
    .max_decoding_message_size(client::MAX_RECEIVE_MESSAGE_SIZE);
```

`Connection` is a `tower::Service`, cheap to clone, and reconnects by itself. Without a factory use
`Connection::new(Target, Options)`. `Target::Members` follows a list of `ip:port`.

Start a server. TLS comes from `internode_server()` or `frontend_server()`:

```rust
let listener = server::listen(&service.rpc).await?;
server::keep_alive(Server::builder(), &settings)     // only between services
    .layer(BaggageLayer)                             // history and matching
    .add_service(service)
    .serve_with_incoming_shutdown(server::incoming(listener, tls.internode_server()?), stop)
    .await
```

Handlers find the caller's address and certificate in the request extension `server::PeerInfo`.

Different from Go, or not there yet:

- No HTTP client for the local frontend, which Go uses for Nexus callbacks.
- `hyper` has no limit for pings of clients (`keepAliveServerConfig.minTime`, `permitWithoutStream`) and no
  maximum for idle connections.
- `rustls` is stricter: it rejects X.509 v1 certificates and a CA certificate as the server's own. It does
  not name accepted CAs to clients.
- Clients notice new CA files, Go keeps the first ones.
- Connections open with the first request. `close` lets requests in progress finish. A request that never
  left is not repeated, as gRPC would do.
- Streaming requests also carry the current headers.
- Go's sampled log lines about context metadata in trailers are left out.

## Pitfalls

- Go's integers wrap, Rust's panic in debug builds. Use `wrapping_*` for arithmetic on values from
  requests or configuration, and `go::f64_to_i64` instead of `as i64`, which saturates.
- A trait with default methods that read the clock must be forwarded in full by `impl for Arc<L>`;
  otherwise the limiter's own clock is ignored without an error.
- `serde_json` needs the feature `float_roundtrip` to parse floats as Go does.
- Dynamic config defaults with constraints beat configured values that are less specific.
- `testing.failpointRules` is rejected when set, because failpoints are not ported.
- `chasm.tests.*` keys exist only in Go builds with the tag `test_dep` and are left out.
- Go patterns from users go through `go::regexp::compile`: `\d`, `\s`, `\w` and `\b` are ASCII only in Go.
- Go's base64 decoder ignores unused bits at the end, the crate `base64` rejects them by default. Tokens
  that Go accepts depend on it.
- `escape_debug` escapes combining marks, `strconv.Quote` does not. Use `go::strconv::quote`.
- Versions of clients are read by `go::semver`, not the crate `semver`, which has other error texts and
  does not know the odd inputs that Go accepts.
- Times of a token (`exp`, `iat`, `nbf`) above about 9.22337197e18, 1e300 for example, count as long
  ago, as in Go on amd64: such an `exp` has expired and such an `iat` or `nbf` is accepted. Go on arm64
  should differ, because it limits the conversion instead (not tested). Run 51428802244 shows the inputs.
- Rust's formatting of floats differs from Go in the last digit if two numbers are equally close:
  2047667600183414.25 is `...4.3` in Rust and `...4.2` in Go. Use `payload::encode`, `go::json::to_vec` or
  `go::strconv::format_float`, not `to_string`, for floats that others read.
- `encoding/json` replaces invalid UTF-8 and half surrogate pairs and `json.Decoder` ignores what follows
  the value; `serde_json` rejects both. Use `go::json::from_slice` and `from_start` for data from users.
  Known difference: `serde_json` allows 127 nested levels, Go 10000.

## Server startup (`temporal-server/src/startup`)

Ported from `go/temporal/{fx,server_impl,cluster_metadata_loader}.go` and the persistence limits of
`service/fx.go`. `cli.rs` calls `startup::run`; tests call `run_until` with services of their own
(`tests/startup.rs`).

To add a service, implement `startup::Service` in `src/services/<name>.rs`, add an arm to
`Implementations::build` and the name to `IMPLEMENTED` (`src/services/mod.rs`). `build` gets a `Shared`:
configuration, dynamic configuration, metrics, TLS, persistence managers, clusters, namespaces, membership,
connections and authorization. Each service of a process has its own `Shared`, as in Go.

| Step | Go's order, which `run_until` follows |
| --- | --- |
| Prepare | authorizer, claim mapper, schema versions, metrics, dynamic configuration, TLS, row in `cluster_metadata` |
| Build | matching, history, internal-frontend, frontend, worker; the gRPC port is opened here |
| Start | system namespace, then for each service: caches, `Service::start`, gRPC server, membership in the background after `join_delay` |
| Stop | in reverse order: `drain`, gRPC server (closes connections after `grace`), `Service::stop`, caches, membership, connections, database |

- The service leaves the membership itself in `drain`, because how and when is different for each.
- `num_history_shards`, `failover_version_increment` and an enabled `enable_global_namespace` come from the
  database if it has them. Read them from `Shared::config`, not from a configuration loaded elsewhere.
- Not implemented, and an error at startup: Cassandra, custom data stores, fault injection, failpoints,
  `otel.exporters`, `remoteClusterAuth.require` (Go cannot do that from a configuration file either).
  `global.pprof` only logs a warning, because the usual configuration files set it.
