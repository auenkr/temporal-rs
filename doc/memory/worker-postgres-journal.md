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
hosts. The unrelated-operation control passes another job's UUID to the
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
