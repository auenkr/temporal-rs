# Automatic History import recovery on owner crash

M2: apply `dab82dce707cbd89d250c2ed5552345d0f001a28` on `d79274d96` plus this note. No service change. Actions `52138804014` passed all four `history-import.yml` jobs including the existing explicit transfer and earlier import cases. Go pin `6f1263af4e13f70502187053004d4680d582e043`.

## Supported path

`client/history/client_gen.go` hashes the namespace and workflow and runs ImportWorkflowExecution through the redirector. The default basic redirector follows typed ShardOwnershipLost with a nonempty OwnerHost, not raw Aborted or Unavailable. `common/rpc/grpc.go` Dial installs the status converter. `client/history/retryable_client_gen.go` wraps the whole operation with ThrottleRetryContext, so a transient failure starts another resolver lookup. `common/resource/fx.go` supplies `common.IsServiceClientTransientError` in production. The normal History policy caps ordinary errors at two attempts (50ms initial interval); do not infer that this default spans a process crash.

`AUTO_IMPORT` uses two independent Go history.NewClient pools with rpc.Dial and history.NewRetryableClient. Each caller issues one final import. The supported static resolver seeds only 7334 throughout, initially the non-owner. No resolver update, endpoint override after crash, manual hint following, application retry or gRPC retry. The observer validates identical input and ownership hints; only payloads sent to 7234 count for the insert gate. The retry wrapper uses the production predicate with an explicit 250ms exponential policy capped at 2s, 48 attempts and 85s, a 90s caller deadline and 96 wire invocations per caller. This tests production routing and retry code, not dynamic ring discovery in the test client. Both servers use real membership; replay goes through the live Go Frontend AdminService.

## Results

| Owner → survivor | Job | Wire calls per caller | Winner | Time to checked SQL snapshot |
| --- | --- | --- | --- | --- |
| Go → Go | 161222614928 | 13 | 0 | 9.345s |
| Go → Rust | 161222614804 | 13 | 1 | 9.010s |
| Rust → Go | 161222615036 | 11 | 0 | 7.337s |
| Rust → Rust | 161222614584 | 11 | 0 | 7.429s |

Each trace alternated 7334 Aborted (owner 7234) and 7234 Unavailable until 7334 returned one empty OK and one AlreadyExists `duplicate task, completing it`. Both owner payloads were outstanding with the target insert open, no execution/current row and four staged nodes. Owner process death left the survivor PID intact; shard 2 advanced range 1→2. Each pair had one execution and current owner, record version 2, next event ID 6, write version 1 and unchanged physical history digest. Frontend duplicate replay preserved the state/data hashes and all four raw blobs `[1 3 4 5]`. The inherited cold-nodes marker here is a read on the live survivor, not a restart. Timing includes the two-second insert gate and SQL checks; these observations are not latency guarantees.

## Default production retry policy during takeover

M2 pick `68592862925e8fa4d2b840dbda4d89e59834e414` on `4cbf6e742`.
[Actions 52141591388](https://github.com/auenkr/temporal-rs/actions/runs/52141591388)
passed all four jobs, including the separate bounded `AUTO_IMPORT` case and
prior regression suite. No production or timeout changes.

`DEFAULT_IMPORT` mirrors pinned Go `common/resource/fx.go:328–333` using
`common.CreateHistoryClientRetryPolicy` with the default dynamic setting
`RetryUnboundedOnSystemResourceExhausted` and `common.IsServiceClientTransientError`.
`common/util.go` sets a 50 ms initial interval and two ordinary attempts.
Each attempt includes the redirect in `client/history/client_gen.go`.
All eight original calls returned nil response and Unavailable after exactly
`7334/Aborted → 7234/Unavailable → 7334/Aborted → 7234/Unavailable`.
The final description in every job was `connection error: desc = "transport: Error while dialing: dial tcp 127.0.0.1:7234: connect: connection refused"`.
The fixture asserts status and exact trace, recording OS text for diagnosis.

| Owner → survivor | Job | Caller 0 / 1 exhaustion (ms) | Explicit winner | Explicit recovery (s) | Bounded automatic (s) |
| --- | --- | --- | --- | --- | --- |
| Go → Go | 161231630194 | 225.4 / 222.7 | 0 | 8.070 | 7.472 |
| Go → Rust | 161231630647 | 183.5 / 180.6 | 1 | 7.687 | 7.379 |
| Rust → Go | 161231630745 | 236.7 / 236.7 | 0 | 8.093 | 7.609 |
| Rust → Rust | 161231630615 | 198.2 / 202.0 | 1 | 7.712 | 7.406 |

Elapsed times start before client setup. Exhaustion is captured when each
call returns, even though results are logged after convergence. Recovery
includes the insert gate and SQL checks. These are individual observations.

After shard 2 advanced range 1→2 on the surviving PID, the transaction marker
was gone, zero execution/current rows existed and all four staged nodes had
their original digest. Only then did each original client explicitly retry
the identical final token once within the original 90s deadline. Each added
one 7334 invocation. One returned empty OK, the other AlreadyExists `duplicate
task, completing it`. The bounded case recovered without application retry.
Both paths verified one durable execution and current owner, record version
2, next ID 6, write version 1, unchanged history digest and stable execution
hashes after Frontend duplicate replay. Raw blobs matched `[1 3 4 5]` exactly.

Unavailable alone cannot establish rollback. The explicit retry here depends
on independently verified state and ownership. This exercise uses a static
resolver seed with live server membership and PostgreSQL. It does not test
resource exhaustion, dynamic client discovery or ambiguous post-commit loss.

## Combined routing comparison

Start from 3f436179d after the passing divergent matrix 52277557004.
The import engine, Go fixture and workflow on M2 212820d07 still match
the original af0557a1a base. Apply the divergent range first. Use 616cb328f
and 50521531d for the two fixture additions in that order. Their original
counterparts dab82dce7 and 685928629 would duplicate the same tests.
Only the workflow insertion point conflicted. Preserve both mixed-version
and divergent runs, explicit transfer, both overlap orders and rejection swap.
No runtime change is part of this routing comparison.

Source runs 52138804014 and 52141591388 covered the static-seed routing
fixtures separately from the combined receiver. Require all four pairs
to log both recovery markers and exact raw nodes for each policy. The
default policy requires independently observed rollback before explicit
retry. Bounded automatic recovery uses a custom policy.

Actions 52283107744 at bc0b2748e passed Go → Go 161687944544,
Rust → Rust 161687944955, Rust → Go 161687944982 and Go → Rust
161687945061. This includes the single fork and mixed continuation.
Sibling and nested imports require separate combined evidence.

## Seven-route receiver

On e0b262cf6, 5f4a544ca already includes mixed, divergent, nested and
sibling imports with the Rust ownership fix and receiver lease check.
Use only the new routing delta here. Skip the older fork and routing
picks listed above on this receiver. Keep the Go pin and both overlap
orderings. Require cold nodes 1,3,4,5 in each branch case, SQL 6/11/11
for mixed and divergent, and 6/21/21 for nested and sibling. The last
two must read the middle branch as well. Routing exercises separate
operations in the same build, without injecting failure into a fork.
Actions 52302962187 passed at 7b9ec08f3 on e0b262cf6. Go → Go
161754122852, Rust → Rust 161754123298, Go → Rust 161754123377 and
Rust → Go 161754123432 passed the four branch cases, both routing policies,
explicit transfer and the overlap controls. This run predates the third
fork and sibling publication race.

## Routing delta for d91eb349f

Apply this commit alone on d91eb349f. It includes the routing fixture
from 7b9ec08f3 and leaves M2's Rust and fork selectors intact. The
third-fork log uses the sibling middle marker and SQL 6/31/31.
The eight-node third fork and seven-node sibling race stay separate.
Skip the older routing and fork picks listed above.

M2 run 52317410883 at 88fad9123 passed service checks in all four jobs
but failed Go formatting. The indentation correction passed the isolated
format check 52321001156. Neither that evidence nor 52302962187 tests
this combined revision. No repeat matrix was dispatched.
