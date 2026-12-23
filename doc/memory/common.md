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
| `util.go`: shard functions | `shard` |

Replaced on purpose, do not port:

- `future`, `goro`, `channel`, `locks.ConditionVariable`: Tokio (`watch`, `oneshot`, `JoinSet`, `Notify`)
- `locks.PriorityMutex`, `locks.IDMutex`, `collection.SortedSetManager`: no user in the server
- `collection` concurrent maps, queues, slice and map helpers: `Mutex<HashMap>`, `BinaryHeap`, iterators

Not ported yet: `rpc` (TLS, client connections), the remaining gRPC interceptors, constructors of
the authorizer and claim mapper from configuration, `collection.{PagingIterator, IndexedTakeList,
OnceMap}`, throttled logging, remaining constants of `constants.go` and helpers of `util.go`.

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
| farm hash: `Fingerprint32`, `Fingerprint64`, `Hash32` | all lengths below 300 bytes, long keys, non-ASCII text |
| `WorkflowIDToHistoryShard`, `MapShardID`, `VerifyShardIDMapping` | random and empty ids, shard counts up to the maximum |
| `tqid`: parsing, RPC names, routing and gradual change keys, parents, validation | malformed names, unknown kinds and types |
| dynamic config: every key except `testing.failpointRules` | defaults, random files with constraints, invalid values, long lists; also the number of errors and warnings of the loader |
| `GradualChange`, `RolloutAccepts` | around the switch time |

**Unit tests only**, so not yet proven equal to Go; M2 is not done before these are compared: retry
intervals, cron and schedules in `backoff`, clocks including the hybrid logical clock, service error
details and status conversion, quotas, headers, task tokens, payload and failure helpers,
authorization decisions, metric and log output, rendered configurations. M5 compares
rendered configurations in the evals of `worker/m5-frontend`.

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

## Pitfalls

- A trait with default methods that read the clock must be forwarded in full by `impl for Arc<L>`;
  otherwise the limiter's own clock is ignored without an error.
- `serde_json` needs the feature `float_roundtrip` to parse floats as Go does.
- Dynamic config defaults with constraints beat configured values that are less specific.
- `testing.failpointRules` is rejected when set, because failpoints are not ported.
- `chasm.tests.*` keys exist only in Go builds with the tag `test_dep` and are left out.
