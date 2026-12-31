# Seed replay on receiving Workers and Matching

Base `b02a5258d` and Go `6f1263af4e13f70502187053004d4680d582e043`. The eleven queue payloads in `evals/worker/testdata/seed-replay` come from [producer run 53041265763](https://github.com/auenkr/temporal-rs/actions/runs/53041265763/artifacts/18360379416), under `worker-global-live/rust`. Use numeric message IDs 6 through 10 for the interrupted Go → Go recovery and 21 through 26 for the lost-ack Go → Go recovery. The directory name identifies the enclosing fixture. The filenames identify the actual producer pair. See `worker-migration-scoped-seed.md` for the injected faults.

The `seed-replay.yml` workflow restores source task IDs from filenames and maps the source namespace to a global test namespace. Pinned Go uses one mocked Admin fetch per task in `handleReplicationTasks`. Rust uses an in-memory source with a namespace creation followed by the recovered batch and checks the cursor on the next fetch. Both capture the Matching requests without optional event metadata. The workflow compares the encoded requests byte for byte before passing each implementation's requests to its own live Matching RPC endpoint with a fresh local namespace per sequence. Only the destination namespace ID changes at this boundary.

The live phase starts Matching, Go History and Go Frontend on disposable PostgreSQL databases. No Worker service runs there. This separates global admission from storage effects and does not test network transport between clusters, Go batch cursors, or global outbound replication. The payloads contain only a hybrid logical clock. Do not extrapolate to version-set revival or deployment merges.

[Focused run 53042871260](https://github.com/auenkr/temporal-rs/actions/runs/53042871260) passed on `bcbf5e78c`. The [artifact](https://github.com/auenkr/temporal-rs/actions/runs/53042871260/artifacts/18362426825) contains paired requests, per-step traces, service logs and the runner formatting patch applied afterward. All eleven request pairs were byte-identical. Both implementations returned success on every apply and ended with five rows and zero queue type 1 messages in the isolated databases.

| Input | Final SQL versions A through E | D clock (wall, logical, cluster) |
| --- | --- | --- |
| ABCDE | 1, 1, 1, 1, 1 | 103, 4, 1 |
| ABCDDE | 1, 1, 1, 2, 1 | 103, 4, 1 |

The second D preserved the entire user-data protobuf while moving both PostgreSQL and Matching cache versions from 1 to 2. E still applied at version 1 with clock (104, 5, 1). A duplicate suppression check based on payload equality would diverge from pinned Go. No runtime correction was needed.

## Batch interruption and mixed Worker restart

The follow-up from `74ab362b8` uses the five distinct messages 6–10. `seed_admin_test.go` invokes the pinned Go Frontend `GetNamespaceReplicationMessages` with a mocked namespace queue. It records request and response protobufs for four fetches and checks queue reads and the single acknowledgment write. Both Worker processors must issue those exact request fields in order. A fresh processor always sends −1 for both last retrieved and last processed. The source resolves that sentinel using the stored acknowledgment for `standby`.

| Fetch | Both request cursors | Source reads after | Delivered | Source ack after fetch |
| --- | --- | --- | --- | --- |
| Initial | −1 | 5 | ABCD at boundary or ABCDE mid-batch | 5 |
| First restart | −1 | 5 | ABCDE | 5 |
| Next poll | 10 | 10 | empty | 10 |
| Second restart | −1 | 10 | empty | 10 |

At the boundary the processor completes through D and holds 9 in memory. It is discarded before another fetch. Mid-batch the test interrupts at the Matching call for E before accepting it, using a caught test panic in Go and dropping the pending poll in Rust. The incomplete batch leaves the local cursor at −1. Both paths capture exactly four successful requests before restart. The follow-up fetch after processing E carries 10 and advances the source acknowledgment. The final fresh processor sees no more work.

The mixed replay joins the first four captured requests from one Worker with the restarted five from the other. Each direction runs on both live Matching implementations, keeping one owner and namespace throughout each sequence. This exercises processor replacement and live application in separate stages. It does not kill a server process, persist the source ack to SQL, or switch Matching binaries mid-sequence.

[Focused run 53043940239](https://github.com/auenkr/temporal-rs/actions/runs/53043940239) passed on `dff6ed433` with [transcripts and traces](https://github.com/auenkr/temporal-rs/actions/runs/53043940239/artifacts/18361808525). All 18 batch request pairs matched byte for byte. The 47 trace lines per Matching implementation agreed, including the 11 previous control deliveries. Both stop points and both Worker directions yielded `ABCDABCDE` and five final SQL rows with versions `2,2,2,2,1`. Cache versions agreed after each delivery, full clock-only payloads stayed unchanged, and there were zero queue type 1 messages on the local targets. No scoped runtime discrepancy was found. The branch includes the runner formatting patch and the workflow is manual again.

## PostgreSQL source and process replacement

The follow-up from `2a226432f` replaces the mock queue and precomputed responses above. `seed_restart.py` runs four cases on separate Actions PostgreSQL databases named `temporal_seed_{mid,boundary}_{go,rust}`. Each starts with six already acknowledged messages (IDs 0–5) and publishes A through D using the pinned namespace replication queue. Mid-batch includes E from the start. At the boundary E is published on the first restart. The initial ack of 5 is the only fixture write to the standby acknowledgment.

Each processor sends its actual Admin request protobuf over files to a new pinned Go Frontend test process. Each invocation constructs a SQL factory, opens the namespace queue, calls the production Admin handler for fetches and closes the database. Standalone probes reopen the same database to inspect the stored standby level. Each request checks both cursor fields, the acknowledgment before and after the handler, the response high-water mark and every source task ID. Retaining the six older messages makes ignoring the stored acknowledgment observable.

The driver waits for an explicit checkpoint before sending SIGKILL to its own isolated Worker test executable and requires the signal exit status. The first kill follows four successful Matching captures. The mid-batch Go callback blocks at E and Rust drops the pending poll at E before signaling readiness. The opposite implementation starts fresh and polls twice, first receiving the redelivery and then acknowledging it. After the second kill the original implementation starts in another process to check for residual delivery. The driver requires all twelve markers, including successful completion of the four final processes.

Scope remains limited to real processor code in test executables, a file adapter to pinned Admin and separate live replay of captured requests. No shared service polling, live intercluster RPC, database server restart or crash during an in-flight SQL commit is involved.

[Run 53045028082](https://github.com/auenkr/temporal-rs/actions/runs/53045028082) passed on `9440529da` in 4m56s. The [artifact](https://github.com/auenkr/temporal-rs/actions/runs/53045028082/artifacts/18361194973) includes `restarts.log`, the request/response files, checkpoint markers, both Matching traces and the runner formatting patch. All four cases read 5 from PostgreSQL after the first kill. A fresh −1 fetch returned exactly IDs 6–10 without changing 5. The next fetch with both cursors at 10 returned no tasks and advanced the stored level to 10. Independent probes read 10 after the second kill and after the final −1 fetch, which returned zero tasks. The eight kills and four normal exits produced `ABCDABCDE` in each case. Both live Matching traces agreed on `2,2,2,2,1` for SQL and cache versions with unchanged payloads. No runtime correction was needed.

## Live Admin gRPC across process replacement

The follow-up from `c795968ce` supersedes the file-based Admin transport above. Each case runs one pinned Go `AdminHandler` on a loopback-only gRPC listener at `127.0.0.1:17439` through three isolated Worker processor processes. Go uses the generated Admin client and Rust forwards the processor's tonic request through the generated Admin client. No Admin request or response crosses a file. Files still hold fixture inputs, readiness markers, logs and captured downstream Matching requests.

A unary interceptor records the TCP peer, both request cursors, message IDs and acknowledgment levels around the real handler. Each case requires four calls. The server drains the final response before exiting. The separate PostgreSQL probe after the first kill also publishes E for the boundary case. The source database remains the same through all three processes, and independent probes reopen it after each exit.

This covers plaintext interprocess HTTP/2 on one runner with Go as the source Admin. It does not cover Rust as the source Admin, remote cluster discovery, TLS or authorization, WAN faults, full Frontend middleware, real Worker membership changes or two deployed clusters. The Worker processors still use controlled ownership and namespace admission. Matching RPCs run separately from the acknowledgment path against disposable local namespaces. A successful capture is sufficient to let the processor proceed, so the fixture cannot establish the ordering of a real remote Matching commit relative to the source acknowledgment. Shared polling remains disabled.

[Focused run 53046059068](https://github.com/auenkr/temporal-rs/actions/runs/53046059068) passed on `5f81892a6` in 4m47s. The [artifact](https://github.com/auenkr/temporal-rs/actions/runs/53046059068/artifacts/18363616201) records 16 live fetches across 12 distinct TCP peers. Each restarted processor reused its connection for the acknowledgment fetch. Both Go → Rust → Go and Rust → Go → Rust passed at both interruption points. After D the persisted ack was 5, the new −1 fetch returned IDs 6–10, the next fetch advanced 5 to 10, and the final process received zero tasks at −1 with durable ack 10. The mixed captures remained `ABCDABCDE` and the two Matching traces agreed on `2,2,2,2,1`. No production change was needed.

## Paired Rust and Go source Admin

From `a2d56ad1a`, `seed-replay.yml` repeats the four handoffs for each source on eight independent PostgreSQL databases. The pinned Go source uses the loopback handler above. The Rust source starts `temporal-server --allow-no-auth start --service frontend` on loopback with its own default and visibility databases. A gRPC health check gates Worker startup. The production Rust Frontend already supplies `with_namespace_queue` and exposes `GetNamespaceReplicationMessages` through its normal Admin service. Both implementations use page size 100, resolve a retrieved cursor of −1 from the cluster's stored ack, and update the processed level after reading the page when the processed cursor is present.

The client-side observations in `source-go` and `source-rust` are saved after protobuf decoding for comparison. Neither side reads those files to answer a fetch. Compare each request and response using the same Worker implementation across sources. Independent pinned Go SQL probes check the standby level after D, after the restarted processor has applied all five captures but before it polls again, after the acknowledgment kill and after final restart. For Rust the last probe also follows Frontend shutdown. Matching replay takes the Rust-source captures only after checking equality with the Go-source captures.

This covers the Rust source service with real gRPC and SQL. The Go baseline still registers the pinned handler directly. Source seeding and independent SQL probes use Go. The test does not configure remote cluster discovery, TLS, network partitions, or full Worker daemons. Downstream Matching remains a separate replay, so acknowledgment timing relative to a live Matching commit remains unverified.

[Run 53047117656](https://github.com/auenkr/temporal-rs/actions/runs/53047117656) passed on `f0b97e7c3` in 6m13s. The [artifact](https://github.com/auenkr/temporal-rs/actions/runs/53047117656/artifacts/18363209936) contains source-specific logs and captures, both downstream traces and runner formatting. All 16 paired requests and 16 paired responses matched byte for byte after client reserialization. The 36 downstream captures matched across sources. Across eight cases, 24 Worker test processes and 16 SIGKILL exits, the four durable probes consistently returned 5, 5, 10, 10. Each first restart received IDs 6–10, each final restart received none, and both Matching owners ended at versions `2,2,2,2,1` for `ABCDABCDE`. No scoped runtime divergence was found.

## Live Matching commits before source acknowledgment

From `19067685d`, the restart cases in `seed-replay.yml` place real Matching RPCs in the Worker processor's acknowledgment path. The earlier two producer controls still use captured inputs. For the live cases, cross Go and Rust source Admin, Go and Rust destination Matching, both starting Worker implementations, and two D interruption points. Each case has a separate source PostgreSQL database and fresh target namespace. Rust source Frontend uses loopback port 17233 so the destination Go Frontend can use 7233. Only Matching, History and Frontend start on the destination.

Both Worker implementations call the loopback Matching proxy at port 17435. It checks the original namespace, task queue and full user-data payload, maps only the namespace ID to the disposable destination, then forwards to the live owner on 7235. The proxy reads the Matching cache and independently queries the PostgreSQL row before releasing a successful response. The Worker stays blocked on the first D while the driver kills it with SIGKILL. The proxy requires the original RPC to disconnect.

| First interruption | Observed D at kill | Expected committed sequence | Final versions A–E |
| --- | --- | --- | --- |
| `pre` before forwarding D | No SQL row | ABCABCDE | 2,2,2,1,1 |
| `post` after D commits and before returning its response | SQL and cache version 1 | ABCDABCDE | 2,2,2,2,1 |

Both initial pages contain IDs 6–10. The trace label `abcdabcde` describes attempts, including the blocked D. The `pre` trace explicitly records D as absent. The first fresh process must receive the entire page. Independent source probes check 5 after the first kill and again after all five replayed Matching commits before the next poll. That poll acknowledges 10. After a second kill and a final fresh fetch the probes must still read 10 with no further Matching call. The final query verifies every stored protobuf and the exact set of queue versions.

The stops surround the Matching RPC and do not interrupt an open SQL transaction. Worker test processes use controlled namespace admission and membership. The proxy maps to local destination namespaces. Full Worker daemons, deployed cluster discovery, TLS, partitions, concurrent owners and Matching server crashes remain outside this fixture.

[Focused run 53048337696](https://github.com/auenkr/temporal-rs/actions/runs/53048337696) passed on `b9e9f532c` in 5m33s. The [artifact](https://github.com/auenkr/temporal-rs/actions/runs/53048337696/artifacts/18363468276) includes both 83-line traces, live logs, source RPC observations, and the runner formatting patch. All 16 cases across 48 Worker processes and 32 forced exits matched the table. The durable acknowledgment sequence was 5, 5, 10, 10. All five final payloads were intact, with no early acknowledgment or missing delivery. Go and Rust Matching traces agreed exactly. No runtime discrepancy required a fix.
