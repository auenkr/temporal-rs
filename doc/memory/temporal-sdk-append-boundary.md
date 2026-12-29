# In-flight signal recovery while a public history cursor is outstanding

On `843a86297` apply `cf90f83d1` and the manual-only cleanup together.
[Actions 52482991118](https://github.com/auenkr/temporal-rs/actions/runs/52482991118/job/162361975073)
passed on `cf90f83d125cf64b64fb3ba1ca3fe8586e1fda3f` via a temporary
branch trigger. [Artifact 18129491235](https://github.com/auenkr/temporal-rs/actions/runs/52482991118/artifacts/18129491235)
has digest `sha256:8aecad5c5521de46951fa26c41d1b8a9fbc22a514e309fe3a4c94225b2a5e309`.
For retained checks set CANARY_OPEN_CURSOR, CANARY_SWAP_HISTORY,
CANARY_CURSOR_CRASH and CANARY_APPEND_FAULT to true.

The disposable evaluation uses the official Go SDK v1.51.0 public
WorkflowService client, a loopback PostgreSQL relay, and temporary
triggers in canary_history. No server hooks or production changes.
The all-Go control at `6f1263af4e13f70502187053004d4680d582e043` ran first
without faults. Rust Frontend PID 22998 stayed fixed in the fault arm.

Both original calls returned Unavailable. The run ID was
`01a2c0f7-3c54-74df-8ba0-22486a36e44e`. Each explicit retry used the
identical public request, including payload and request ID formed from
that run ID and the suffix below. The original call ended before recovery.

| Request suffix | History SIGKILL and recovery | Next event ID at kill | Signal ID rows / target nodes | SDK events before retry | Settled after retry |
| --- | --- | ---: | --- | ---: | ---: |
| -append-1 | Go 22997 → Rust 23871 | 329 | 0 / 0 | 328 | 332 |
| -append-2 | Rust 23871 → Go 24012 | 335 | 1 / 1 | 336 | 336 |

* After page 2, PostgreSQL backend 1681 waited on the fixture advisory
  lock inside the BEFORE INSERT trigger for node 329. The launcher killed
  Go before releasing the lock. The trigger aborts any surviving insert.
  A separate connection saw neither the node nor the deduplication ID
  before and after death. Only the Rust retry added the signal.
* After page 5, a trigger marked the connection inserting the second
  signal ID. The relay held PostgreSQL's COMMIT response before Rust
  received it. A separate connection saw node 333, the request ID and
  next event ID 335 before and after death. Go completed the pending
  workflow task before the explicit retry. The retry added no signal.

The checker compares the original and retry JSON, independent in-flight
and stopped reads, recovered pre-retry prefixes and settled request rows.
Each settled request had one deduplication row and one signal event.
The same opaque cursors resumed at 57 and 142. Both arms matched across
12 pages, including IDs 312–336 on the final page and 361 positions
after closure. Read-only final SQL matched all 18 histories, 18 executions,
12 current rows and 18 visibility rows. All 70 fixture/public and 30 SQL
rejection checks passed.

This tests one direction per boundary. It does not cover the interval
between a committed history node and mutable-state commit, arbitrary
transport retry counts, database loss or simultaneous owner failures.
The pre-insert fixture assumes the pinned 328-event starting prefix.
