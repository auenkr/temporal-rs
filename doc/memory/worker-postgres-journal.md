# Worker-side cancellation recovery experiment

Starting at 49f70a5b7, `worker-journal.yml` loads the membership producer
at 7ec1c1064 and builds clean Go 6f1263af4e13f70502187053004d4680d582e043.
The Go Frontend, History and Matching stay up during the handoff. The only
server patch is applied to a disposable Rust Worker build by
`evals/worker/testdata/worker_journal.py`. It enables the module under
`rust/evals` only for the generated namespace and its query cancellation
job. The production manifests, registration and heartbeat format stay intact.

The Worker commits each fetched page before releasing targets to processors.
A job run and page number identify the immutable members and both cursors.
Replay checks the input cursor and adjusted selector. Before dispatch, the
Worker records a per-run intent with the same deterministic UUID as Go.
History DescribeMutableState supplies the persisted namespace, workflow,
run and winning cancellation request ID. The Worker checks those fields
before and after applying the operation. A match needs a previous intent
for replay credit. Missing evidence, including History NotFound, cannot
fall through to ordinary closed-target success. This proves request
acceptance. Separate public histories and SQL establish terminal outcomes.

The single processor parks before dispatch four. The launcher waits for
both the SDK checkpoint and a PostgreSQL barrier, kills and reaps the
source, and waits for outage histories before starting the replacement.
The launcher and SDK still exchange process and observation files. Neither
Worker uses those files to recover or synchronize. The PostgreSQL tables
are private to the disposable database and require no Temporal table reads
by the Worker. The History RPC is an internal service API on a single
loopback host. Public SDK history alone omits the winning request ID.

| Source | Replacement | Available evidence |
| --- | --- | --- |
| Journal Rust | Journal Rust | Both use the page and intent records. This is the tested arm. |
| Stock Go | Journal Rust | No first-dispatch page or intents. The resumed page lookup fails closed. |
| Journal Rust | Stock Go | Records exist but Go does not read them. |
| Stock Go | Stock Go | Neither writes nor consumes the journal. |

Stock Rust also lacks the hooks in either role. The other rows describe
capabilities, not additional runs. Keep the [strict stock control](worker-batch-count-parity.md)
separate. It found 10/10 reported for eleven actual cancellations in all
four stock handoffs. The [Frontend experiment](worker-query-recovery.md)
covered all four only with an adapter on both sides.

This fixture tests a bounded membership query with a two-row cap, one
processor and sequential ownership. It does not snapshot future unfetched
pages, fence concurrent Workers, handle retention or route across History
hosts. The original unrelated-operation control passes another job's UUID to the
same classifier against each real persisted winner. It does not launch a
second racing job. A new execution reusing a batch job ID also needs care
because the Go UUID includes the job ID and target pair but omits the job run.

## Actions evidence

[Initial run](https://github.com/auenkr/temporal-rs/actions/runs/53055516410)
reached the SDK checkpoint but left all journal tables empty. The original
scope combined the activity workflow ID with the batch type. Check the
actual StartBatchOperation request job ID and cancellation variant instead.
The launcher now limits its subsequent SQL barrier wait to 15 seconds.

[Passing run at abeeba3a9](https://github.com/auenkr/temporal-rs/actions/runs/53056801085)
verified 2/11 running, three visible cancellations, a fourth held before
sending and a replacement on activity attempt two. Six pages contained
eleven unique target runs. The heartbeat cursor matched the input to the
replayed second page. The replacement credited one persisted winner and
created eight new intents. All eleven unrelated UUID checks rejected.
Final public counts were 11/11 with zero errors. Both excluded controls
stayed open through cancellation and completed afterward. SQL verified
fourteen executions, current records, histories and visibility rows, with
eleven canceled and three completed. The workflow is manual-only again.

## Real competing requests during the outage

[All three isolated jobs passed at 7bc0f2626](https://github.com/auenkr/temporal-rs/actions/runs/53057563533).
Each job gets its own PostgreSQL service, generated namespace and private
queues. The launcher reaps the old Rust Worker and waits for the SDK to save
its stopped checkpoint, histories and membership snapshots before intervening.
No replacement polls until the intervention finishes. Each arm starts from
2/11 saved, three visible cancellations and the fourth target held.

| Intervention | Batch complete | Batch failed | Verified outcome |
| --- | ---: | ---: | --- |
| None | 11 | 0 | Recovered third target and dispatched eight new targets |
| Two competing public cancellation requests | 10 | 1 | Batch won third, outage client won fourth, seven new batch targets |
| Remove confirmed third intent | 10 | 1 | Matching persisted request ID alone did not earn replay credit |

Both competing RPCs returned `OK`, including the call on the already
canceled third target. Only the fourth target carried the competing UUID
in persisted History state and the competing identity and cause in its
cancellation event. The replacement recorded the foreign winner in `denied`
without creating a batch intent for that target. On missing intent, the
launcher archived the removed row outside the Worker and the replacement
recorded the matching UUID with a missing-intent denial. The checker
recomputes both operation IDs from each exact workflow/run pair and checks
the exception against the interrupted page. A successful RPC or a canceled
status by itself cannot identify the winning operation.

All three jobs checked 11 unique cancellation events, two excluded controls,
14 SQL execution/current/history/visibility records and 11 canceled plus
three completed executions. The strict stock comparison remains unchanged.
These are ordered first-writer cases during a restart, with a real separate
public client. They do not test simultaneous writes between the Worker's
preflight and dispatch or multiple active Worker owners.

## Competing inside the replacement's ownership check and dispatch

[Both dispatch orders passed at 77c64a380](https://github.com/auenkr/temporal-rs/actions/runs/53058451827).
These two cases start the competing client after the replacement starts.
The held fourth target is fixed by the source barrier. On attempt two the
Worker reads an empty cancellation ID, commits its intent, then publishes
`unowned`. The Go client in the launcher acknowledges readiness. The
PostgreSQL trace gates dispatch and records both request IDs. Each arm waits
for the first cancellation to close before the second request, ensuring
reproducible ordering with two successful RPCs. The Worker rereads persisted
History state after both calls. No sleep determines the winner.

| Order after readiness | Persisted owner | Public successes | Public failures |
| --- | --- | ---: | ---: |
| Client OK, Worker OK | Competing client | 10 | 1 |
| Worker OK, client OK | Batch Worker | 11 | 0 |

In the client-first case the earlier intent is valid but loses. The prototype
now persists a post-dispatch denial with the expected and actual IDs and
leaves the intent unconfirmed. The checker independently recomputes both
UUIDs, checks all seven trace stages in order, and binds the history event's
identity and cause to the winner. Both arms verified 2/11 saved, three
visible at the kill, one recovered target, exactly one cancellation event
per selected run, two untouched exclusions and all fourteen SQL records
in each of the four checked categories.

The clients run concurrently across the check and reconciliation window.
The barriers deliberately order RPC completion, so this does not measure
two in-flight writes inside History or overlapping Worker pollers. The
manual workflow retains the three earlier cases alongside these two. Only
the new orders ran in this follow-up. Stock controls remain separate.

## Overlap inside one History owner

[Four focused jobs at d1d785860](https://github.com/auenkr/temporal-rs/actions/runs/53059390045)
passed. `worker-history-overlap.yml` runs the same restarted Rust Worker
with Go Frontend and Matching against one History service per disposable
cluster. The `gggr` jobs use pinned Go 6f1263af4e13f70502187053004d4680d582e043
with a build overlay in requestcancelworkflow.Invoke. The `grgr` jobs add
a probe around the Rust cancellation engine's request_lease. Both probes
are confined to Actions and arm only for the fourth run selected by the
journal. A launcher file names that run. It carries no recovery state.

The Worker and public client both send before either records success.
Separately, the History log must contain exactly six steps for the same
process, shard and target with both independently computed request IDs.
The designated first handler holds the workflow lease with an empty winner.
It cannot proceed until the second handler has entered that same process
and reached the point immediately before lease acquisition. The second
handler acquires the lease with the first request ID already present.
The checker then compares the forced database reload, journal decision,
public counts, history event identity and cause. The rendezvous orders
lease acquisition only. Neither probe writes a winner or alters the result.

| History | First lease | PID / shard | Batch successes | Failures |
| --- | --- | --- | ---: | ---: |
| Go | Client | 6493 / 2 | 10 | 1 |
| Go | Worker | 7066 / 2 | 11 | 0 |
| Rust | Client | 6570 / 1 | 10 | 1 |
| Rust | Worker | 6509 / 2 | 11 | 0 |

Both RPCs succeeded in every job. In both client-first cases the Worker
entered History first but lost the lease order and received no credit for
the contested target. Each run verified one cancellation event on each of
11 targets, two untouched exclusions and 14 records per SQL category.
These observations prove concurrent handler lifetimes and serialized
workflow mutations. They do not show simultaneous writes or measure how
long the second request spent waiting inside the lock implementation.
No Go/Rust attribution discrepancy was observed. Production sources and
the earlier stock and ordered controls remain unchanged.
