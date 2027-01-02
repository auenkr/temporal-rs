# CHASM automatic intervals and routed registration

[Actions 53167665960](https://github.com/auenkr/temporal-rs/actions/runs/53167665960)
passed on `bf96bf69b0d0db278c059375c05866f15b7b2f8f` from
`78b98e57e7d6d3c8f93beeeba2ba92fa9258e222`. Pinned Go stayed at
`6f1263af4e13f70502187053004d4680d582e043`. The run also built
the unmodified default Rust server and passed 14 standalone retry tests.

## Registration

The target calls History DescribeMutableState for the scheduler archetype
and exact namespace, business ID and run before locking the target pointer.
It checks the database snapshot's running state, root, Invoker transfer,
unique ready action and backoff. It rebuilds the request with the source's
last result, applies Go Frontend defaults and compares the complete History
envelope. The task-local scope covers only creation of this validated run.
The prior issuer-side permit map is gone. The normal target request ID and
current execution condition deduplicate concurrent starts.

The [isolated Go sender](../../evals/core-parity/chasm_interval.go.inc)
reads the source over its own History connection, checks the pending action
and creates a callback using pinned Go and the latest execution transition.
It sends through the real Go Frontend. Each of six Rust dispatches rejected
a changed target and a future transition with InvalidArgument. Two identical
submissions returned the same target run while the transfer was pending.
The [trace check](../../evals/core-parity/check_interval.py) binds each
target to the persisted workflow ID, run and receiving History PID.

Only the Actions checkout redirects automatic tracked outbound calls through
the loopback sender on port 17239. The receiver and source-state RPC remain
unchanged. The sender owns no shards. Go-first used sender 7248 and receiver
8339. Rust-first used sender 9091 and receivers 9341 and 10579 in successive
phases. Each prior History process exited before the next started. This
proves separate-process submission with an isolated RPC fixture. Production
routing between two simultaneous History hosts with disjoint shards and a
source-owner loss during the RPC remain untested.

## Automatic overlap

Each schedule used an isolated queue and three five-second UTC ticks with an
inclusive end time. No manual trigger or backfill created these targets.
The leader stayed running through the last tick. The second owner completed
it, then the original owner returned and drained remaining work.

| Policy | Starts | Skips | Waiting after tick three |
| --- | ---: | ---: | ---: |
| SKIP | 1 | 2 | 0 |
| BUFFER_ONE | 2 | 1 | 1 |
| BUFFER_ALL | 3 | 0 | 2 |

[Go-first](core-parity/chasm-interval/go.trace) and
[Rust-first](core-parity/chasm-interval/rust.trace) retain exact target
and run identities. Each order checked six real completions and six
different-result duplicates, inherited results, FIFO close order, empty
future times, token 1 and all target rows. The strict 22 methods, seven
same-owner restart checks per language, 84 original handoff calls, 60
manual calls and 84 tracked calls passed again, including the 1,001-hour
SKIP backfill with a 450-action cursor.

[53164324498](https://github.com/auenkr/temporal-rs/actions/runs/53164324498)
showed the relay needed a direct gRPC connection to inspect wire errors.
[53165549699](https://github.com/auenkr/temporal-rs/actions/runs/53165549699)
showed that pausing causes Go to drop an automatic action selected after
a completion. Rust now checks pause on selection. The bounded active test
uses EndTime to stop generation while permitting already queued actions.
[53166400830](https://github.com/auenkr/temporal-rs/actions/runs/53166400830)
on `a3638a0889a6862ae7a259df913e5de3b28bd299` passed that comparison
with Rust-generated unversioned references before the Go sender added
its transition checks.

Coverage is for unlimited, whole-second fixed intervals. Limited tracked
budgets, arbitrary calendar specs, dispatch crashes, callbacks racing start
acknowledgement, workflow retries, timeout-derived expiration, overdue
deferred actions and idle retention expiry remain outside these checks.

[Inventory 53169032947](https://github.com/auenkr/temporal-rs/actions/runs/53169032947)
passed on `f2d775659820b7106f40860e25135fbbe86d9468`. It reproduced
the 342-row RPC inventory and rechecked the manual, tracked and interval
archives. Both focused workflows returned to manual dispatch.
