# Elasticsearch visibility keys

Go pin 6f1263af4e13f70502187053004d4680d582e043 uses GetDocID for index, get and delete. At 511 run bytes it drops the workflow and separator. Below that threshold it keeps the separator even when the first workflow rune cannot fit. Bulk index acknowledgements use the decimal shard and task key, while deletes correlate by document ID. Both writes use TaskID as the version.

The key comparison step compiles the two Go functions, delimiter and TruncateUTF8 directly from the checkout, removing the util package qualifier. It compares 6,204 UTF-8 document cases and 16 signed integer pairs against the standalone Rust module. No cluster is involved.


## Workflow writes at the bulk processor boundary

The Rust visibility crate now builds BulkRequest from store::Record, optional store::Closed, or DeleteWorkflowExecutionRequest. Supply the NameTypeMap for the destination index. Starts and upserts share a builder. A present document means index, an absent one means delete. The v7 client must set version_type to external for both operations. The acknowledgement key is processor metadata, separate from the document ID.

GenerateESDoc omits CreateTime, includes parent IDs independently even when present but empty, and includes both Memo and MemoEncoding only for nonempty memo bytes. The JSON memo is standard padded base64. Attribute decoding permits lists and metadata fallback. An invalid string or date drops the entire attribute, including a list containing one bad item. The inclusive limits are 32,766 UTF-8 bytes per string and Unix nanoseconds 0 through i64::MAX per date. Decode failures still fail the write. Closed fields are applied last and ExecutionDuration is signed nanoseconds.

The focused workflow copies the Go eval into the pinned Elasticsearch test suite and captures Processor.Add calls with successful mock acknowledgements. Rust uses the real visibility crate in a temporary example. Compare parsed JSON with integer precision preserved. The artifacts contain both sets of requests and the runner formatting patch.

Remaining dependencies include the index type provider lookup and error/metric handling, configuring the production client, production wiring to the History retry path, read/query support, and Store/factory integration. The factory continues to reject Elasticsearch. These comparisons do not establish live cluster compatibility.

[Actions run 53034269628](https://github.com/auenkr/temporal-rs/actions/runs/53034269628) passed on ef69c9c4b against Go 6f1263af4. All 6,220 key cases and five full requests matched (empty start, populated start, upsert, close and delete). The runner formatted the sources before comparing them. Its format.patch was applied in the documentation follow-up.

## Bulk acknowledgement handling

Go processor.Add coalesces outstanding submissions by visibility task key (document ID for deletes). PendingWrites::register returns the request only for the first submission. Retain that batch until the bulk callback, then pass it and the parsed response to complete. Use None on a failed call. Serialize registration and completion in the processor, releasing any lock before enqueueing or awaiting an acknowledgement. Waiters have independent timeouts. Timing out does not cancel the pending write. A retry before completion joins the existing write, while a retry after completion submits again.

In processor.bulkAfterAction the lookup uses _id alone, ignoring order, operation and the top-level errors flag. Multiple responses for one ID resolve to the highest numeric status, retaining the first on ties. This can make 409 supersede 400 and acknowledge both writes. All 2xx and 409 succeed. A 404 succeeds unless its error type is index_not_found_exception. A missing response item or failed bulk call yields a NACK. AddBulkRequestAndWait maps every NACK, even a mapping error, to retryable Unavailable. The visibility task processor decides when to retry.

The shared acks.json fixtures exercise mixed responses, ID collisions, duplicate pending keys, transport failure, and resubmission. The Go eval uses the pinned processor's Add and bulkAfterAction with a mock bulk client, then feeds the resulting futures through the real store wait method. A separate late completion case checks the timeout and duplicate waiter path. No Elasticsearch process or production service is involved. The Rust adapter uses the key retained on the typed request. Raw malformed request source recovery, shutdown handling, metrics, and live transport remain outside this comparison.

[Actions run 53035205430](https://github.com/auenkr/temporal-rs/actions/runs/53035205430) passed on 28774682e against Go 6f1263af4. Four batches had 20 submitted requests for 23 waiters, matching 10 ACKs and 13 Unavailable errors. The separate 1 ms timeout and late ACK shared one submission. All prior key and document comparisons passed. The follow-up applies the runner's formatting patch.

## Bulk lifecycle and retry ownership

At Go pin 6f1263af4, client/client_v7.go RunBulkProcessor calls RetryItemStatusCodes() with no codes. A failed item completes its own task with a NACK. The queue retries that task. Replaying it inside the bulk processor would create a second retry loop. In Go see service/history/queues/executable.go Nack and backoffDuration. Rust already implements this scheduling in temporal-history/src/queues/queued_task.rs (nack, may_resubmit, backoff). It tries immediate submission for eligible early attempts and uses the task rescheduler when admission fails or immediate retries are exhausted. Preserve the Unavailable result through the store when connecting these layers. HTTP transport retries are a separate concern.

BulkProcessor takes an injected BulkTransport and explicit worker count, action and byte limits, and periodic interval. Each worker batches independently. Reserve bounded capacity before registering a new waiter. Never hold admission or pending-write locks across transport I/O. Flush barriers wait for previously accepted writes. Start and stop are idempotent and stopped processors cannot restart. Closing admission drains workers. The five-second stop timeout from client/bulk_processor_v7.go bounds the caller's wait while detached workers can still deliver replies. Rust reports a timeout to its caller where the Go processor logs it.

The lifecycle eval injects a RoundTripper into the pinned Go v7 client. All responses come from the fixture. Rust uses the same scenarios through BulkTransport. The fixture acts as the task caller and immediately resubmits only the failed task. It does not exercise the live History queue, HTTP connection retries, or production Elasticsearch. The byte comparison uses a one-byte limit to force a flush. Exact escaping-dependent NDJSON sizes and multi-worker distribution are unverified. Rust dispatches round-robin. The production store factory is unchanged.

[Actions run 53035977371](https://github.com/auenkr/temporal-rs/actions/runs/53035977371) passed on 7668f2455. The two-action batch returned one 200 and one 429. Only the failed ID appeared in the next interval flush. The byte trigger, shutdown drain, post-stop rejection, five-second timeout and late ACK traces matched. The Rust explicit flush and empty flush checks passed, as did the existing key, request and acknowledgement comparisons. The runner's formatting patch is included in the follow-up.

## HTTP bulk transport

HttpBulkTransport implements BulkTransport for a single explicitly supplied endpoint. The injected reqwest client controls TLS, request timeouts and pooling. Use a client with redirects disabled. The workflow supplies a disposable loopback address with no proxy. No service defaults or factory selection changed.

Temporal pins olivere/elastic v7.0.32. BulkService.Do posts application/x-ndjson to /_bulk with a trailing newline. BulkIndexRequest.Version uses a pointer, so an explicit zero remains present. BulkDeleteRequest.Version is an integer tagged omitempty, so zero disappears. Both carry version_type external. The processor uses the same uncompressed NDJSON encoding for its byte threshold. With gzip enabled the request adds Content-Encoding gzip and Vary Accept-Encoding.

RetryItemStatusCodes() disables retries of individual response items. It does not disable bulkWorker.commit's RetryNotify for whole-call errors. The v7 bulk backoff starts at retry number one with 200 ms times 2^retry and jitter in [1,2), stopping when the jittered delay reaches 10 seconds. The lower-level connection retrier uses 128 ms and 513 ms. Decoded responses return immediately, including a response with errors:true or missing IDs. History owns subsequent per-task retries. An exhausted whole-call failure completes the batch with NACKs.

The Go HTTP eval starts disposable httptest servers for the pinned processor and the Rust executable. It compares method, URI, media type, gzip and Vary headers, fixture Basic Auth, final newline, parsed NDJSON lines with exact integer precision, request counts and per-item ACKs. The 250 ms client timeout is a fixture setting. TLS, AWS signing, multi-node health and failover, exact randomized timing, and live cluster interoperability remain unverified.

[Actions run 53037000974](https://github.com/auenkr/temporal-rs/actions/runs/53037000974) passed on 9d94580e0 against Go 6f1263af4. Mixed success and 429 produced ACK/NACK after one HTTP call. A missing index item and a delete 404 produced NACK/ACK after one call. HTTP 503, malformed JSON and a timed-out first request each recovered on the second call with ACK/ACK. The existing lifecycle, acknowledgement, document and key comparisons also passed. The follow-up applies the formatting patch produced before testing.

## Disposable Elasticsearch readback

Go's develop/github/docker-compose.yml uses Elasticsearch 8.5.0. The focused workflow runs that version in a disposable single-node container bound to runner loopback, installs the unmodified pinned schema/elasticsearch/visibility/index_template_v7.json and verifies HistoryLength maps to long. The script removes the container on exit. The Go and Rust clients use gzip and the same processor paths as the loopback eval.

The node fixture reuses the populated start, upsert, close and delete captures from the respective implementations. It assigns a per-scenario index, external versions starting above 2^53 and corresponding task keys. Four isolated indices exercise Go, Rust and alternating writers starting with each language. The fixture checks real-time GET _source and _version after every batch. Decoder.UseNumber prevents rounding the JSON numbers. A lower or equal index version and a stale delete must ACK while leaving the current source and version unchanged. A close shares one bulk with an invalid HistoryLength on a different ID. Only the invalid write should NACK. After deletion the tombstone must reject immediate stale recreation, then a higher version may recreate the document. The final refresh and count check for remaining documents.

The scope is the bulk write boundary. The reader is an independent HTTP GET in the fixture. This does not test a Rust visibility query store, the live History queue, multi-node failover, authentication or TLS. The stale-recreation case is immediate and does not cover tombstone expiry. The production factory and History retry ownership are unchanged.

[Actions run 53037709508](https://github.com/auenkr/temporal-rs/actions/runs/53037709508) passed on 9c7057ab3 against Go 6f1263af4 and Docker Elasticsearch 8.5.0. All 40 batches (44 items) matched across four writer sequences. All four mixed batches returned ACK/NACK and left the rejected document absent. The final refreshed count was zero. No transport change was needed. The elasticsearch-writes artifact contains node-version.json and node.jsonl with each readback. The follow-up applies the runner's formatting patch.

## History visibility task write path

WriteStore::start explicitly binds an index, search attribute provider, BulkProcessor and ACK timeout to the existing visibility Store trait. Hand this store to Manager::new for writes. Search attribute types are resolved for each index operation. Delete uses the document ID. A NACK stays Unavailable through the manager so History can resubmit the task. The adapter reports Unimplemented for reads and schema changes. The production datastore factory remains unchanged.

The focused Actions checkout installs the test module under shard::tests::queues and adds test-only dependencies to the runner copy of temporal-history. The existing in-memory shard fixture produces persisted start, upsert and close tasks. The test selects the persisted tasks and submits QueuedTask instances to two real FIFO workers. The executor invokes WorkflowApi::process_visibility. It uses the ordinary Manager and WriteStore with the HTTP processor. The fixture exercises History scheduling and mutable-state loading without starting a server or running a polling queue reader.

A transport wrapper corrupts HistoryLength on just one outgoing start in the first two-item batch. The actual Elasticsearch mapping rejects it. No fixture code resubmits that task. The checks require one failed and one successful attempt of the affected task, one successful attempt of its peer, and just the failed task ID in the second bulk. A workflow task then upserts a keyword and a later task completes the workflow. The fixture captures the stored mutable-state protobuf, task ID and real-time Elasticsearch GET for each stage.

Pinned Go consumes the same persisted snapshots and uses its own RecordWorkflowExecutionStarted, UpsertWorkflowExecution and RecordWorkflowExecutionClosed implementations against a second index. The comparison checks complete document sources and external versions. This isolates the visibility write boundary. It does not run a second Go History service or test production routing, visibility queries or shard failover.

[Actions run 53038808139](https://github.com/auenkr/temporal-rs/actions/runs/53038808139) passed on 4dc72e38d with Elasticsearch 8.5.0 and Go 6f1263af4. History submitted [6291460, 6291466] then [6291460]. Task 6291460 received an Unavailable NACK and succeeded on attempt two. The peer succeeded once. Go and Rust matched full readback at start version 6291460 (Running), upsert 6291477 (Running, Keyword01 blue), and close 6291487 (Completed). Previous bulk checks including the 40 cross-writer batches passed. The follow-up includes the runner's formatting patch.

## Opt-in workflow lists

WriteStore::with_workflow_list attaches WorkflowList to the existing Store::list path. Without that explicit call the target remains write-only. WorkflowList uses the shared visibility query parser, supplied type map and mapper, Elasticsearch filters for namespace and division, and a search request with allow_partial_search_results=false. The supplied HTTP client and credentials can be shared with the bulk transport. No production routing has changed.

Pinned Go 6f1263af4 has two default sort fields, CloseTime and StartTime, descending with missing values first. The template also sorts by RunId, but adding that third value to a default token breaks Go handoff. Manual default pagination compares dates at nanosecond precision, interpreting integer extrema as missing. Exact ties on both default fields can be skipped at a page boundary in Go. Use explicit ORDER BY for a RunId descending tie-breaker. Explicit sorts put missing values last and use native search_after. A full page always returns a token, even when consuming it yields an empty final page. QueryTime is carried across pages to anchor NOW(). Keep sort numbers as JSON integers throughout.

The list fixture writes eight documents alternately with pinned Go and Rust into a disposable index with the Temporal template and explicit custom field mappings. Six are regular workflows in the target namespace, one is in another division and one in another namespace. The Go suite and Rust Store consume a shared incoming token on each page, alternating which implementation produces the next token. They compare ordered records, memo data and encoding, attribute payload data, exact sort values and continuation times. Initial timestamps are independently sampled. The fixture also checks known expected run IDs.

This scope does not enable CHASM or admin listing, get, count, schema operations or production factory selection. The eval targets workflow Store records, without a Frontend or production credentials.

[Actions run 53040382888](https://github.com/auenkr/temporal-rs/actions/runs/53040382888) passed on a65229471 against Go 6f1263af4 and Elasticsearch 8.5.0. All 12 list scenarios and three invalid inputs matched. Default sizes 1 and 2 both returned cbaedf. Custom WorkflowType ties returned fedcba, and ascending custom integers above 2^53 returned abcdef. Filters covered status, missing close time, inclusive numeric bounds, aliases, prefix, membership, boolean combinations, division and NOW(). Invalid inputs covered GROUP BY, cursor width and a nonnumeric date cursor. The artifact includes list-go.log. Prior write and History checks passed. The follow-up applies runner formatting.

## Opt-in workflow Get and Count

The existing `with_workflow_list` attachment now enables `Store::get` and `Store::count` alongside listing. The default `WriteStore::start` still has no reader. The factory, History retry handling and schema administration are unchanged.

Go `GetWorkflowExecution` performs a real-time GET using the bounded workflow and run document ID. It does not add a namespace or division predicate. Callers must already have established access to the execution. The Rust Store argument order is namespace ID, run ID, workflow ID. Reverse the last two for `document_id`. Run 53041680229 showed that a real missing-document HTTP 404 reaches the pinned Go client error path and yields `Unavailable`. Only a successful response with `found=false` reaches the store’s `NotFound` branch. Decode successful reads through the same typed source conversion used for list hits.

Plain counts use `_count`. Grouped counts use a size-zero search with partial results disabled. The shared converter permits one group field and handles division selection. Grouping by `TemporalNamespaceDivision` suppresses the default division restriction and needs the empty-string missing bucket to include ordinary workflows. Keep Elasticsearch terms ordering and its default bucket limit, sum returned bucket counts and encode each group key with the search attribute type from the index.

[Focused Actions run 53042369539](https://github.com/auenkr/temporal-rs/actions/runs/53042369539) passed on bf982ed8f with Go 6f1263af4 and disposable Elasticsearch 8.5.0. Five full records and the missing-document error class and message matched. Eight valid count queries and invalid grouping by WorkflowId matched. Ordinary count was six, status grouping returned six in two buckets, and division grouping returned seven in two buckets including the hidden workflow. The filtered blue status aggregation returned three in two buckets. Empty results, ordered bucket payload data and metadata, list cursor handoff, History and bulk checks passed. See `list-go.log` in the workflow artifact.

## Explicit Elasticsearch visibility manager

`elasticsearch::new_workflow_manager` returns the service `VisibilityManager` trait object for one explicitly supplied index. Supply a bulk processor and HTTP reader for the same cluster. The constructor starts the processor and shares the manager's search attribute sources and metrics with the reader. Close the manager to stop its processor. The ordinary persistence factory remains unchanged. This entry point uses the existing single-store manager for rate limits, observations, workflow conversion and aliases. It does not configure dual-store routing or change Frontend retries.

The disposable node fixture replaces the original opaque test memo bytes with a serialized protobuf memo before indexing list records. Public workflow conversion decodes the memo, while store-only checks compared the blob. `manager.go.inc` runs in the pinned Go visibility package so it can construct the real Go manager over the same index. Rust uses the service trait and encodes the resulting public API messages with prost. Go decodes them and checks protobuf equality, preserving payload metadata and ignoring map serialization order. List pages alternate Go and Rust continuation tokens because each first page samples its own query time.

[Focused Actions run 53043474745](https://github.com/auenkr/temporal-rs/actions/runs/53043474745) passed on b9222fcd1 against Go 6f1263af4 and disposable Elasticsearch 8.5.0. Six public list and six public count cases passed, including invalid grouping for each operation. The default total was six, red alias three, absent run zero, status grouping six and division grouping seven. The artifact includes `manager-go.log`. Existing store, History and bulk comparisons also passed. This tests the manager boundary without starting a Frontend server.

## Frontend gRPC visibility fixture

`evals/visibility/frontend.sh` installs test wiring only in the Actions checkout. Rust serves the real WorkflowHandler with tonic and an explicit Elasticsearch workflow manager. Go registers its WorkflowHandler on a grpc-go server with the service error interceptor. The Go fixture exposes the package-private manager constructor only in that checkout. Both listeners use ephemeral loopback ports. Namespace fixtures resolve `test-namespace` to the same ID used by the disposable index. Unrelated dependencies use test doubles. This scope excludes production startup, authentication, routing and retry middleware.

The generated Go WorkflowService client sends each request to both servers. The fixture compares list protobufs after removing independently timed tokens, checks matching token presence and expected run order, and passes the original bytes alternately from Rust and Go into both servers. This exercises both handoff directions on default and explicit integer sorts. Count comparisons include complete aggregation payloads. Error checks compare public gRPC status codes.

[Focused Actions run 53044413801](https://github.com/auenkr/temporal-rs/actions/runs/53044413801) passed on 65e70283b with pinned Go 6f1263af4 and disposable Elasticsearch 8.5.0. The mixed lists returned `cbaedf` by default, `abcdef` by custom integer, `bdf` for red and no records for an absent run. Counts were six overall, zero absent, three red, six grouped by execution status and seven grouped by division. Both servers returned `InvalidArgument` for list grouping, a wrong-width cursor, malformed JSON and unsupported count grouping. The artifact includes `frontend-go.log` and `frontend-rust.log`. The follow-up applies runner formatting and preserves the original exit status for Docker failure logging during cleanup.

## History lifecycle through both Frontend servers

The focused workflow starts the Rust and Go Frontend handlers against the live Rust History index. The Go test starts the scoped Rust History queue test once. After each acknowledged start, upsert and close, History explicitly refreshes the disposable index and publishes a ready file containing the run ID. It waits for a verification file before advancing. The refresh isolates reader compatibility from Elasticsearch's asynchronous refresh schedule. No production refresh or workflow timing changes are involved.

The Frontend namespace fixtures point at the History host's local namespace ID. The index explicitly maps `Keyword01` as a keyword. Both readers use test type maps that include preallocated fields because the History translator stores `AliasForKeyword01` as `Keyword01`. The store and transport are Elasticsearch throughout. A separate peer workflow exercises partial failure handling, so every lifecycle query selects `WorkflowId = 'wf'`.

At each stage the generated gRPC client checks the same run ID, public workflow protobuf equality, expected running or completed status, close time presence, the aliased keyword payload and five Count responses. The subsequent pinned Go writer comparison still consumes the exact same History snapshots. This covers Rust History with in-memory shard persistence feeding both Frontends through Elasticsearch. It does not boot a Go History server or a production cluster.

[Focused Actions run 53045749044](https://github.com/auenkr/temporal-rs/actions/runs/53045749044) passed on 77bf75b5a including the cleanup change from 29cf46840. Both Frontends observed run `3bada536-a80b-4a67-984a-05ce77a6cf08` running without blue, running with blue, then completed with blue. All three List and fifteen Count comparisons passed. Only failed task 6291460 was retried. The peer succeeded once. See `history-frontend-go.log`, `history-frontend-rust.log`, `history-rust.log` and `history-go.log` in the artifact. The separate mixed cursor fixture also passed.

## PostgreSQL restart before visibility delivery

The lifecycle fixture now runs two separate Rust History test processes against disposable PostgreSQL 17.5 initialized from the pinned Go `schema/postgresql/v12/temporal/schema.sql`. Both shard and execution managers use `SqlFactory` before the shard starts. The surrounding test host supplies a controlled clock, namespace registry and engine notifications. Its unused fake store receives no shard, workflow or task reads or writes. Transfer tasks for workflow polling and visibility tasks for dispatch come from the acquired shard's persisted task API.

The seed process creates the workflow and its peer and exits before running a visibility processor. Between processes the runner records both pending SQL task IDs and the shard range, and checks the Elasticsearch index is empty. The second process acquires the shard with a fresh cache and recovers the workflow run ID from the serialized pending task. No workflow ID manifest or mutable-state snapshot is passed to the new process. The harness submits persisted tasks to the FIFO scheduler and calls the persistence completion API after ACK. It checks the durable visibility queue is empty after each batch. This exercises process restart and persisted task delivery with explicit dispatch and completion. Autonomous queue checkpointing and a full History daemon restart remain outside this fixture.

[Focused Actions run 53047155801](https://github.com/auenkr/temporal-rs/actions/runs/53047155801) passed on 3a5f24b4d. SQL range advanced from 1 to 2. Both processes observed tasks 1048580 and 1048586 for the workflow and peer. Only 1048580 retried after the injected NACK. Zero visibility tasks remained. Both Frontends agreed on all three List and fifteen Count comparisons for run `f2f3f740-388a-4ddf-b2ce-c5b14207b9fe`. The pinned Go writer matched versions 1048580, 2097161 and 2097171. See `pending.ids`, `history-seed.log`, `history-rust.log`, `recovery.log` and `history-frontend-go.log` in the artifact.

## Autonomous visibility queue and second restart

The PostgreSQL lifecycle fixture now attaches History's `QueueEngineFactory` for `Category::VISIBILITY` to the acquired shard. The test host has already sent its acquisition notification, so the fixture sends one empty category wake after attaching the engine. The production queue reader polls the shard, schedules tasks, tracks ACKs, performs range deletion and persists queue state. The fixture never submits or completes individual tasks. Only the fixture shortens checkpoint intervals and enables immediate shard-state persistence.

After each stage, read the shard record again through the PostgreSQL shard manager. Require the stored high watermark to reach the shard's current read boundary, `is_task_acked` to cover every expected task, and the persisted task table to be empty. A third process reacquires the same shard after close. Its initial queue watermark must match the previous process's final persisted checkpoint. Wait for a higher durable watermark before checking zero executor calls, zero bulk submissions, an empty task table and an unchanged Elasticsearch document. The comparison uses separate History test processes with the real queue and scheduler. Server startup and automatic queue registration remain outside the fixture.

[Focused Actions run 53048520308](https://github.com/auenkr/temporal-rs/actions/runs/53048520308) passed on a08ad43c6. Range 2 recovered tasks 1048580 and 1048586 from range 1, retried only 1048580, and drained both. The persisted visibility watermark reached 2097152 after start, 2097162 after upsert and 2097172 after close. Range 3 restored 2097172 and advanced to 3145728 with zero deliveries, no bulk writes, no pending rows and the same Elasticsearch close document. Both Frontends agreed at every stage for run `804faba2-5f52-42cd-9d62-eeab4e8897ba`. See `history-rust.log`, `history-settled.log`, `recovery.log` and `history-frontend-go.log` in the artifact.

## Opt-in History service startup

`services::history::build_with_elasticsearch` gives an embedding server an explicit single-index History startup path. Supply a bulk processor, a read transport for the same cluster, an ACK timeout and the search attribute sources for that index. The configured primary visibility store must be Elasticsearch. The builder rejects mixed and secondary stores. The default `build` continues to call the existing persistence factory, including its SQL routing. No environment flag or ordinary server configuration enables this alternate path.

The service already registers `Category::VISIBILITY` in its background queues. Reuse that registration, the ordinary workflow engine factory, membership and shard controller. The service's existing drain and stop order evicts membership, stops the controller and schedulers, and closes the visibility manager. The evaluation no longer constructs a queue engine or sends an artificial wake.

The seed test leaves PostgreSQL tasks pending. The server integration test then starts History through `startup::run_until` with an explicit target, one shard, loopback endpoints and a persisted local namespace. It shortens checkpoint intervals only in the test. Both workflow transitions use the service-owned workflow API. The Frontends still read through public gRPC. The second service instance uses the same PostgreSQL database and Elasticsearch index. The server test observes controller ownership, durable queue state and bulk delivery, and awaits service shutdown before checking the controller is empty and the shard is invalid.

[Elasticsearch evaluation 53051699152](https://github.com/auenkr/temporal-rs/actions/runs/53051699152) and [History readiness 53051699022](https://github.com/auenkr/temporal-rs/actions/runs/53051699022) passed on `c97e347fb`. The first service acquired range 2, drained both pending rows from range 1 and retried only version 1048580. Go and Rust Frontends agreed on start, upsert and completion. The next service acquired range 3, restored 2097172 and advanced to 3145728 without sending a bulk request. Both instances stopped with an empty controller and invalidated shard. The artifact contains `recovery.log`, `history-rust.log`, `history-settled.log` and `history-frontend-go.log`.

On isolated runners use a fixed loopback membership port below 32768 for both service starts. The pinned PostgreSQL `cluster_membership.rpc_port` is a signed SMALLINT and the SQLite startup helper can allocate higher ephemeral ports. Initialize logging explicitly when calling `run_until` so fatal startup errors reach the artifact.

## SQL primary with an injected Elasticsearch secondary

Pinned Go `6f1263af4e13f70502187053004d4680d582e043` rejects mixed SQL and Elasticsearch visibility datastore types in `common/config/persistence.go`. Rust retains the same restriction. The explicit History embedding API `build_with_elasticsearch_secondary` takes a separate Elasticsearch config and transports alongside a normal SQL primary. It rejects a configured second store or another nested secondary index. The injected attribute sources must work for both indexes. No YAML or CLI behavior changes.

Go's `common/persistence/visibility/manager_selector.go` selects primary for `off` (default), secondary for `on`, and both for `dual`. Namespace read selection is independent. `visibility_manager_dual.go` waits for both concurrent writes and joins errors. Rust reuses `DualManager` and its live dynamic properties. It waits for both, returns a lone failure unchanged and retains both typed errors in `PersistenceError::Joined` when both fail. There is no atomic cross-store transaction. A successful SQL write can be visible before the task is acknowledged. Replaying the same task version must be safe.

The focused runner uses separate History and visibility databases and the pinned PostgreSQL schemas. `dual.go.inc` checks Go's real manager with mock stores across a failed secondary write and replay. The Rust service uses real stores, stops the disposable Elasticsearch container during the first History ownership period, then starts that same container and acquires the shard in a new History process. The Go and Rust Frontend fixtures query the Elasticsearch index directly via their respective visibility managers. SQL is inspected separately. This does not exercise automatic Frontend failover, shadow reads or a Go server configured with mixed store types.

[Dual visibility run 53053467149](https://github.com/auenkr/temporal-rs/actions/runs/53053467149) and [History readiness 53053467213](https://github.com/auenkr/temporal-rs/actions/runs/53053467213) passed on `a16c6f856`. With Elasticsearch stopped, SQL committed versions 1048580 and 1048586. Both tasks were retried and stayed pending through shutdown of range 2. Range 3 recovered them, retried only 1048580 on the injected item rejection, and committed the upsert and close at 3145737 and 3145747. SQL retained two rows and the closed workflow matched the final task version, status and blue keyword. Both Frontends agreed on all three stages. Range 4 restored checkpoint 3145748 and advanced to 4194304 with zero deliveries. See `dual-go.log`, `primary.ids`, `pending.ids`, `history-outage.log`, `history-rust.log`, `history-frontend-go.log` and `history-settled.log`.

### Simultaneous write failures and partial recovery

[Focused run 53055075593](https://github.com/auenkr/temporal-rs/actions/runs/53055075593) passed on `5b57f4621`. Go's `dualWriteWrapper` indexes results by store before `errors.Join`. Rust preserves that order in `Joined { primary, secondary }` and separates messages with a newline. The typed causes are available at the persistence boundary. The subsequent History comparison below corrected conversion to a single service error. Callers needing both types must inspect the persistence error before conversion. Single failures retain their existing Rust type.

`dual-go.txt` and `dual-rust.txt` matched for all eight combinations of primary-first and secondary-first failures with `Unavailable` and `InvalidArgument` on either side. The manager tests verify both causes. This initial run exercised permanent errors at the manager boundary. The live History test covers retryable outages, with Elasticsearch stopped and a PostgreSQL trigger rejecting visibility inserts while the History database stays available. A sequence counts rejected inserts across rollbacks. Range 2 retained both task IDs through retry and shutdown with zero SQL rows. Restoring SQL alone in range 3 committed both versions and left both tasks pending. Restoring Elasticsearch in range 4 drained both tasks, with one additional injected item rejection. Range 5 restored checkpoint 4194324 and advanced to 5242880 with zero deliveries. See `history-both-down.log`, `history-outage.log`, `recovery.log` and `history-settled.log`.

### History queue decisions and joined service statuses

Keep the gRPC boundary separate from task classification. Pinned `serviceerror.ToStatus` selects the first typed service error in store order and retains the joined message. For example, `InvalidArgument` followed by `Unavailable` gives code 3, reversing the order gives 14. An untyped primary allows the secondary to supply the code. The earlier `Unknown` fallback lost this information. The RPC status alone cannot determine whether to acknowledge a task.

In `service/history/queues/executable.go`, Go checks nested `NotFound`, `ResourceExhausted` and `Internal` via `errors.As` in that order. Rust's History queue now inspects the joined causes before service conversion. A missing execution ends the task even if the primary was unavailable. Resource exhaustion retries without consuming the unexpected error budget. With internal-error handling enabled, `Internal` goes directly to the DLQ or is dropped if the DLQ is disabled. Go tests `DataLoss` by direct type assertion. A joined `DataLoss` does not by itself end the task, even when the RPC status is DataLoss.

The paired tests inject errors at the executor boundary of Go `NewExecutable` and Rust `QueuedTask` with start-visibility tasks. They exercise actual queue error handling and test DLQ writers. The comparison sets the unexpected failure threshold to two and enables internal-error handling only in the fixture. Two invalid arguments and both orders of mixed invalid/unavailable errors retry twice and recover on attempt three with the DLQ disabled. With the DLQ enabled the second failure schedules a DLQ write, and acknowledgement follows successful execution of that write. A neighboring Rust task completes on its first attempt. The disposable SQL/Elasticsearch integration separately exercises transport outages, durable ownership changes and recovery. It does not turn a real bulk rejection into `InvalidArgument`.

[Focused run 53057504570](https://github.com/auenkr/temporal-rs/actions/runs/53057504570) passed on `e4834a696`. The 49 lines in `queue-go.txt` and `queue-rust.txt` matched exactly across nine status cases and 40 queue decisions. `recovery.log` and `history-settled.log` show two pending tasks drained and range 5 restoring 4194324, advancing to 5242880 with zero deliveries. No runtime configuration or defaults changed.

### Real mapping rejection through History and both restart outcomes

[Focused run 53059557474](https://github.com/auenkr/temporal-rs/actions/runs/53059557474) passed on `67d7640e1`. Earlier runs deliberately changed `HistoryLength` in the transport. The current History fixture forwards the original bulk requests unchanged. A test-only `long` subfield of `WorkflowId` accepts `123` and rejects `wf`. Both IDs are valid SQL rows. `mapping-reject.log` captured Elasticsearch 8.5.0 returning item 400 `mapper_parsing_exception` and item 201 in one bulk response. History persisted the acknowledgement for 1048580, retained 1048586 alone in PostgreSQL and retried only that task. The real mapping failure is deterministic, but both adapters report `Unavailable` with `visibility task received NACK`. Classifying the item as a terminal InvalidArgument at the adapter would change Go behavior.

The runner cloned the disposable History database after shutdown. On the clone, the mapping remained incompatible and the test lowered the unexpected-error threshold to two. Two fresh failed submissions preceded one visibility DLQ message and removal of the pending task. A further restart kept exactly one message with zero deliveries. On the original database the runner enabled `ignore_malformed` on the numeric subfield before restarting. Only 1048586 replayed, the peer document stayed unchanged, and both Frontends agreed through upsert and completion. Range 6 restored 5242900 and advanced to 6291456 with no deliveries. See `mapping-dlq-recover.log`, `mapping-dlq-settled.log`, `history-rust.log` and `history-settled.log`.

Pinned Go wrote to a separately mapped real index, verified the healthy document and two rejections, and serialized its adapter status to `mapping-go.status`. `mapping-queue-go.log` exercises that status through fresh Go History executables with a test DLQ writer. Go ownership changes and the repaired success are simulated at the executor boundary. Rust runs real History processes with durable PostgreSQL checkpoints, SQL primary and Elasticsearch secondary. No production behavior or default changed.

### Live single-store Go and Rust History restarts

[Focused run 53061350427](https://github.com/auenkr/temporal-rs/actions/runs/53061350427) passed on `27a606cc8`. `evals/visibility/single_history.py` starts pinned Go `cmd/server --service history` with a config derived from `development-postgres-es.yaml` and Rust `startup::run_until` with `build_with_elasticsearch`. Both use one Elasticsearch visibility store and separate PostgreSQL copies of the same range-3 Rust seed. The single-store comparison does not rely on the mock Go executable test. A loopback HTTP recorder forwards bulk requests unchanged and logs the Elasticsearch item statuses. Each implementation starts five fresh processes, including separate exhaustion and repair branches cloned after rejection.

Both range-4 owners received 201 for `123` once, retried `wf` after 400 `mapper_parsing_exception`, and left exactly task 1048586 pending without a visibility DLQ row. On the exhaustion copy, range 5 used a test threshold of two, submitted exactly twice, then left zero pending and one visibility DLQ message. Range 6 retained one message with no submissions. On the repaired copy, range 5 replayed only 1048586 and received 201 at the original version. Range 6 sent nothing. The healthy document, including sequence metadata, remained unchanged. See `single-history.log` and `single-{go,rust}-{reject,dlq,dlq-settled,repair,settled}.log` in the artifact.

The comparison checks durable outcomes and per-document submissions. Concurrent item order and the number of retries before the initial shutdown can vary. Matching is absent in this History-only fixture, so transfer tasks can fail independently. Count only visibility queue names starting with `4_` when checking DLQ messages. This verifies restarts within each implementation from a shared seed, not bidirectional handoff of a live shard. No runtime change was needed.

### Sequential Go ↔ Rust History handoff and DLQ recovery

[Focused run 53065814608](https://github.com/auenkr/temporal-rs/actions/runs/53065814608) passed on `2466d391f`. `single_history.py` now also compares `handoff_go_rust` and `handoff_rust_go`. Each direction uses one PostgreSQL clone made before the first owner, one index and the same loopback ports. The harness waits for clean process exit before starting each replacement. Membership and queue state are preserved between owners. Both use Elasticsearch as the sole visibility store. The two-attempt exhaustion threshold is confined to the fixture.

In both directions the first service acquired range 4, acknowledged the healthy neighbor once and left task 1048586 pending. The other implementation acquired range 5, received two real mapping rejections and wrote one visibility DLQ message. The first implementation reacquired range 6 with no bulk submissions. After mapping repair it restarted at range 7, read the other implementation's DLQ payload through `GetDLQTasks`, verified its shard, type, workflow, run and original task ID, called `AddTasks` with the original blob, then removed message 0 via `DeleteDLQTasks` and verified an empty read. Exactly one successful write used a newer external version matching the visibility task key. Range 8 switched implementation again with no submissions. Both documents remained unchanged across that final restart. See `single-history.log` and `handoff_*-*.log` in the artifact.

`queue_messages` retains the final physical row even after a successful range deletion. Pinned Go `common/persistence/queue_v2_util.go` keeps it for subsequent message allocation. For this single-partition queue, decode `queues.metadata_payload` as `persistence.Queue` and compute depth as `last_message_id + 1 - partitions[0].min_message_id`. The original physical row count check failed even though History returned an empty page and Elasticsearch accepted the replay. The correction was in the eval only. This tests direct History RPC recovery after graceful replacements, without running the Admin merge workflow or overlapping owners.

### AdminService visibility merge fixture

The isolated Admin cases start pinned Frontend, Matching and Worker during recovery. The Go baseline and each replacement use a fresh clone and index, retained across graceful owner exits. Only the original two document IDs count toward delivery assertions because the merge workflow itself writes visibility records. The runner captures the complete bulk log. The Admin path reads the original History payload, submits one merge, checks the token's completed job and message boundaries, then reads the queue again. The direct RPC cases remain independent controls.

[Focused run 53068115152](https://github.com/auenkr/temporal-rs/actions/runs/53068115152) passed at `527257c36`. Go-only, Rust-produced/Go-merged and Go-produced/Rust-merged cases each advanced shard ranges 3 through 8. All three DescribeDLQJob traces showed running then completed with one message processed and both boundaries equal to message 0. Visibility depth stayed at one across the pre-merge restart and dropped to zero after merge (retained row 0, partition minimum 1). Each repaired `wf` once with a higher external version and matching VisibilityTaskKey, preserved the entire `123` response, and recorded no bulk items on final restart. Scanner and merge workflow writes appeared during recovery. This covers graceful single-shard History replacement with Go companion services and a single visibility message. It does not exercise abrupt failure, multi-batch merge or replacement of the companions. No runtime changes were needed.

### Bounded AdminService merges across History replacement

A separate three-workflow seed creates the local namespace before starting any owner. Run 53070652923 timed out waiting for an unrelated second offline bulk retry with three starts and a two-action processor. Keep outage coverage in the two-workflow control. The first owner exhausts two nonnumeric IDs and successfully indexes the numeric neighbor. Read message order from History because concurrent failures can arrive in either order. Keep the default merge batch size so the worker must filter the second message from its first read. Request inclusive ID 0, compare the remaining ID 1 protobuf before and after graceful replacement, then merge through ID 1. The recorder and real-time GETs check each document independently, including absence of the second document between merges.

[Focused run 53072419560](https://github.com/auenkr/temporal-rs/actions/runs/53072419560) passed at `dbb56a29e`. Go→Go, Go→Rust and Rust→Go each advanced shard ranges 1→2→3→4→5. The retained last ID was 1, logical depths were 2→1→0→0 and partition minima were 0→1→2→2. Each job completed with one processed message and the requested last ID. Both Go producers assigned `wf` first and the Rust producer assigned `other` first. Each second owner read the exact ID 1 protobuf saved before the first merge. Both repaired documents retained their new versions and task keys, the numeric neighbor stayed unchanged, and the final recorder arrays were empty. This covers two bounded one-message jobs on a single shard with graceful replacement between completed jobs. In-flight interruption and multi-batch jobs remain untested.

### Active multi-batch visibility merge

The active cases request a single batch-size-one job through inclusive ID 1. Frontend, Matching and Worker stay alive while the owners exit and reacquire the shard sequentially. A separate Actions-only companion binary waits immediately before the worker reads a nonempty continuation token. The gate honors activity cancellation and leaves the pinned retry policy, page token, History binaries and responses unchanged. Both owners must observe the saved token in RUNNING state with one processed message before release. Only the second owner releases the gate and waits for two processed messages on the same token. The independent bounded two-job controls use the original binary.

[Focused run 53075083699](https://github.com/auenkr/temporal-rs/actions/runs/53075083699) passed at `32e388bcb`. Each Go→Go, Go→Rust and Rust→Go case recorded RUNNING with max 1, last 0 and count 1 on both sides of the range 3→4 handoff, then COMPLETED with last 1 and count 2 using the original token. The ordered payload for ID 1 survived cutover. Depth moved 2→1→0→0 with retained last row 1 and partition minima 0→1→2→2. The first repair remained unchanged during the second, the neighbor stayed identical and all range 5 recorder arrays were empty. This proves graceful replacement before the second page read with live Go companions. It does not cover abrupt process loss or interruption between re-enqueue and deletion.

### Replacement after re-enqueue and before deletion

The disposable companion injects one retryable error on the first attempt to delete through ID 0, before issuing the RPC. The retry waits for the replacement owner. The workflow schedules this activity only after successful re-enqueue. Both owners must observe a running job with zero messages processed and both original DLQ payloads intact. The first repaired document must already exist. A transactional AFTER INSERT audit in each disposable clone records visibility task IDs by run independently of worker attempts and the Elasticsearch recorder. The gate does not change production timeouts or retry settings.

[Focused run 53077884059](https://github.com/auenkr/temporal-rs/actions/runs/53077884059) passed at `4b5efc081`. Go→Go, Go→Rust and Rust→Go each recorded delete activity attempts 1 and 2 for ID 0 and attempt 1 for ID 1. Both worker AddTasks calls succeeded on attempt 1. In each clone the audit captured exactly one insert at cutover (3145774) and one more after release (4194338), matching the two Elasticsearch external versions. These are observed IDs, not required constants. The first document was repaired while both payloads were still readable. Logical depth was 2→2→0→0 with partition minima 0→0→2→2. The healthy neighbor stayed identical and all final bulk traces were empty. This retry happens before a delete RPC, after a recorded successful re-enqueue. Lost AddTasks responses and crashes before activity completion remain separate cases.

### Lost AddTasks response

The disposable worker substitutes a retryable error for the first successful AddTasks result. It saves the submitted blob and blocks the matching retry before dispatch until the next sequential History owner verifies the original running job and both DLQ entries. The original owner must exit cleanly with a committed audit row and a real-time Elasticsearch hit before the gate opens. Count worker calls independently of committed rows, bulk creates and updates, distinct execution IDs and final restart writes. This models loss at the activity boundary after a successful RPC, without a network proxy or changes to production services.

Run 53080515896 stopped in the earlier Rust→Go control before response-loss coverage. The final Rust restart discovered stopped companion ports and timed out during membership bootstrap. Keep the same companion process alive through the final History restart in active-job cases. Leave membership rows, ownership checks and timeouts intact.

[Focused run 53082984381](https://github.com/auenkr/temporal-rs/actions/runs/53082984381) passed at `c50bef308` with an empty formatting patch. Go→Go, Go→Rust, Rust→Go and Rust→Rust each logged successful worker AddTasks calls on attempts 1, 2, 1 and one delete attempt per ID. The lost response caused a second committed task for the first execution. PostgreSQL recorded three inserts for two messages. Elasticsearch created two distinct repaired documents (201 twice) and updated the first at a higher external version (200 once). The Go control observed 3145774 then 4194304 for the first execution and 4194356 for the other. These IDs are observations. The audit checks them against actual document versions per case. The same job completed through ID 1 with count 2. Depth went 2→2→0→0 and the partition minimum went 0→0→2→2. The full neighbor response was unchanged, and all final range 5 traces were empty. Preserve this at-least-once behavior when comparing implementations. There was no Rust-specific gap in this window.

### Newer terminal state before lost-response replay

The second owner receives a real Frontend TerminateWorkflowExecution for the first persisted DLQ workflow and run while the matching AddTasks retry is still blocked. Save the real-time Elasticsearch hit with Terminated status before release. Compare the entire hit, including sequence number and version, after job completion and restart. Decode the transactional audit to distinguish the initial start, legitimate close and replayed start. Pinned Go `visibility_queue_task_executor.go` returns early on a start task when mutable state is no longer running.

Run 53085630036 encountered the same stale bootstrap peer problem in the older single-message Admin control (closed Frontend membership port 6933). Keep companions reachable through restart for every Admin comparison. Only active-job cases select the gated companion build. No membership edits or ownership timeout changes are required.

[Focused run 53087137785](https://github.com/auenkr/temporal-rs/actions/runs/53087137785) passed at `cc9a64edb` with an empty formatting patch. PostgreSQL recorded start, close and replayed start (types 19, 21, 19) for the affected execution, plus one start for the other repair. Observed task IDs in order were Go→Go 3145774 / 4194307 / 4194309, Go→Rust and Rust→Go 3145774 / 4194308 / 4194309, Rust→Rust 3145763 / 4194308 / 4194309. All four retained the middle version. The replay produced no Elasticsearch write for the terminated run. Its complete pre-release hit, including Terminated status, close time, history length, duration, task key and sequence number, survived completion and restart. The original job completed through ID 1 with count 2, logical depth went 2→2→0→0, the numeric neighbor was unchanged, and each final recorder was empty. No Rust divergence was observed. This covers a terminal update, leaving live-workflow field changes as a separate case.

### Live search-attribute upsert before lost-response replay

Use the first DLQ execution's persisted scheduled workflow-task ID and stamp to start and complete its task over History gRPC. The upsert command assigns two keywords to predefined TemporalChangeVersion, avoiding custom namespace mappings. Keep the retry gated until the running document and Frontend ListWorkflowExecutions expose both values. Repeat the positive and negative query checks after merge and restart. Correlate the start, upsert and replayed start with committed visibility rows and external versions. Keep the terminal-state comparison independent.

[Focused run 53090226410](https://github.com/auenkr/temporal-rs/actions/runs/53090226410) passed at `c69935410`. All four graceful pairings (Go→Go, Go→Rust, Rust→Go, Rust→Rust) recorded task types 19→20→19 and observed IDs 3145774→4194311→4194312. Each ID matched the corresponding Elasticsearch version. Replay rewrote the running document with the latest `TemporalChangeVersion` values `handoff-2` and `routing-7`. The pre-retry, post-merge and post-restart Frontend checks produced 12 exact single-run matches per updated keyword and 12 empty results for `handoff-1` across the matrix. Both DLQ payloads survived the cutover, the same job completed through ID 1 with count 2, logical depth went 2→2→0→0, the healthy document remained identical and no final restart submitted a bulk item. No Rust-specific divergence was observed. These are History replacement cases using pinned Go Frontend, Matching and Worker with a predefined keyword-list attribute.

### Live search-attribute removal before replay

A first workflow task sets TemporalScheduledById and the unrelated TemporalChangeVersion pair and requests another workflow task. A second upsert uses `payload.Encode(nil)` for only TemporalScheduledById, following pinned Go's advanced visibility test. At population, removal, replay and restart, query the same index and namespace ID through the pinned Go Frontend and the isolated Rust WorkflowService handler. Check the prior keyword, IS NULL scoped to the retained keyword, both retained values and a missing value. Compare the committed start/upsert/upsert/start IDs to the corresponding Elasticsearch versions.

[Focused run 53092637115](https://github.com/auenkr/temporal-rs/actions/runs/53092637115) passed at `8af7b61e7`. Go→Go observed versions 3145774 / 4194312 / 4194321 / 4194322. Go→Rust, Rust→Go and Rust→Rust observed 3145774 / 4194313 / 4194321 / 4194322. The audit matched all four versions to task types 19 / 20 / 20 / 19. The removed field was absent in the removal and replay sources, with both retained keywords and Running status intact. Across four stages and four owner pairings each Frontend passed 80 list checks, including the transition from matching `previous-schedule` to matching IS NULL. The Rust handler used the fixture namespace name `test-namespace` and the same namespace ID as Go `local`. The original two-message job drained, the healthy neighbor and final documents remained unchanged on restart and all final bulk traces were empty. This covers predefined keyword removal via nil payload. No production fix was indicated.

### Full Rust Frontend removal queries

The previous Rust gRPC handler injected a visibility manager. The normal Frontend builder called the generic factory, whose Elasticsearch branch returns Unimplemented. Wire the single configured endpoint into the existing workflow manager using the service namespace registry and search metadata. Keep SQL and other store paths unchanged. The runner starts the actual Rust server on a separate loopback port with the same database, index and `local` namespace as pinned Go. Wait for WorkflowService health and pair every removal list query with CountWorkflowExecutions.

Run 53094874758 started the production Rust Frontend and observed both public membership addresses. Both services passed the populated list/count checks. The next Go query burst hit `ResourceExhausted` from the namespace quota. Pace the fixture at one list/count pair per 300 ms, retaining default rate limits.

[Focused run 53097332075](https://github.com/auenkr/temporal-rs/actions/runs/53097332075) passed at `79d4743b5`. The production Rust binary and pinned Go Frontend served the same `local` namespace on ports 17233 and 7233. Each passed 80 public list and 80 public count assertions (five filters, four stages, four graceful History pairings). All four Rust Frontends stopped cleanly. The removed keyword stayed absent after replay and restart, both unrelated keywords remained queryable, and status stayed Running. Each PostgreSQL removal ID 4194321 and replay ID 4194322 matched its Elasticsearch version. Depth went 2→2→0→0, the neighbor remained identical and range 5 recorded no submissions. The tested path is a single HTTP endpoint and index. The Frontend rejects dual Elasticsearch stores, endpoint lists, explicit TLS configuration, AWS signing, sniffing and health checks. This evidence covers workflow list/count only. It does not establish AdminService or OperatorService parity.

### Multiple Elasticsearch endpoints on batch 11

The Go client selects nonempty urls ahead of url. Test both full Frontends with two private loopback proxies each and a deliberately unused single URL. Both proxies forward to the same disposable Elasticsearch index. After restart disconnect one route during the first List or Count and leave it unavailable. [Run 53145600353](https://github.com/auenkr/temporal-rs/actions/runs/53145600353) passed the public results and failover checks at `ad7f5096303ea93cd66219d4beb1933284899061`. Its traces showed Go advances the rotation for every attempt. Advance Rust's shared cursor on retries too and compare the complete serial operation, endpoint and status sequences.

[Focused run 53148507646](https://github.com/auenkr/temporal-rs/actions/runs/53148507646) passed at `6dfe419bd64e87629d07dbd865d375d447c2ab23` with an empty formatting patch. Base `52050a59d6000f02494306739e541dd0c78eb695` plus scoped visibility carry `f0e66d745d3518da04693c2a78b8a7530a410ec0`. Across Go→Go, Go→Rust, Rust→Go and Rust→Rust, both configured endpoints handled successful requests before the fault. The first disconnected search or count was retried on the other endpoint with HTTP 200. Go and Rust matched on the full serial per-operation, endpoint and outcome sequence. Both full services passed list/count for all five filters across population, removal, replay and restart. This demonstrates transport failover through two routes to one node. It does not test independent replicas, concurrent selection order, all endpoints down or status-code retries. Explicit TLS settings, AWS signing, sniffing, health checks and dual indices remain outside this Frontend path.

### Standard Elasticsearch factory and explicit CA verification

Pinned Go constructs an Elasticsearch store from visibility configuration and builds its TLS client in client.NewEsHTTPClient. Rust previously bypassed the generic factory in Frontend and relied on injected History transport in the removal test. The shared manager factory now selects the workflow Elasticsearch manager, using service dynamic settings or the existing defaults. The runner generates private CA material outside artifacts and terminates TLS on isolated loopback proxies in front of Elasticsearch. The removal handoffs start the regular History binary for the replacement phase. Both Frontends query trusted endpoints, fail over on disconnect, then receive an unrelated self-signed identity with the correct IP SAN. Check rejected handshakes and absence of HTTP requests as well as public errors.

[Run 53151575144](https://github.com/auenkr/temporal-rs/actions/runs/53151575144) exposed that certificate generation ran too late. [Run 53153724322](https://github.com/auenkr/temporal-rs/actions/runs/53153724322) passed at `55a65802a658b3e8b089ff31696fb2a169bb23bf` after moving generation and OpenSSL verification ahead of the fixture. Formatting patch was empty. Both full Frontends passed 80 List and 80 Count calls each over verified TLS. All four History pairings matched serial two-endpoint failover traces, preserved the removed field's absence and drained the DLQ without restart writes. Standard Rust History startup handled replacement writes in Go→Rust and Rust→Rust. Both Frontends returned Unavailable on all 16 untrusted calls combined. The TLS listeners recorded handshake failures with no search/count HTTP events. The proxies terminate TLS and forward over loopback HTTP to one disposable ES node.

Matching uses the same factory and compiled, but the active companion was pinned Go Matching. The CA-file path was exercised. Inline base64 CA input and alternate deployment topologies were not exercised. Host verification remains enabled. Client certificates, differing TLS server-name overrides, dual Elasticsearch indices, AWS signing, sniffing and active health checks remain unsupported by this factory.

### Mutual TLS and Matching ownership

The standard Matching comparison uses the same visibility config with a separate private queue per clone. After each health check submit AddWorkflowTask, stop the owner gracefully and inspect PostgreSQL. The second owner must acquire a higher range and retain both run IDs. The TLS listeners require the exact generated client certificate. The trusted certificate has only a DNS SAN for visibility.test. The override pins that name to the configured loopback address while preserving each port. Negative controls include a missing key, a trusted wrong-name certificate and a self-signed certificate.

[Run 53156587505](https://github.com/auenkr/temporal-rs/actions/runs/53156587505) passed at `17fcd148259a479b6ab8a1335028cccdbf672f8f`. Go→Go, Go→Rust, Rust→Go and Rust→Rust standard Matching processes each advanced the queue range from 1 to 2 and retained both synthetic AddWorkflowTask run IDs after clean exits. Both implementations rejected the missing-key configuration. Both full Frontends passed the trusted list/count matrix (320 calls combined) and matching serial failover traces. All 32 negative calls returned Unavailable and the listeners saw TLS errors with no HTTP requests. The wrong-name certificate was signed by the trusted CA. Verified client and server identities used PEM files generated in RUNNER_TEMP.

Matching exercised startup and durable enqueue without a poller. The independent active merge used pinned Go Matching. Frontend reads and History writes exercised the actual mutual TLS routes. The DNS override uses reqwest resolution pinned to one literal IP with distinct ports, preserves hostname verification and disables proxy routing for that override. Distinct target IPs with a shared override and DNS-to-DNS overrides are unsupported. Inline identity data was not exercised. The fixture uses TLS termination on private loopback proxies backed by one disposable Elasticsearch node.

### Independent node routing and Matching polls

The shared visibility transport pairs each endpoint with its own reqwest client. Each IP therefore retains its own resolution and connection pool even when all endpoints verify the same DNS name. The removal tests use inline base64 CA, certificate and key values in runner-temporary configs. Two independent single-node clusters have different cluster UUIDs. The fixture mirrors recovery bulk requests and refreshes both nodes. Reads select a single node through distinct loopback IPs. This is a transport comparison, not cluster replication.

After the second Matching owner acquires the durable queue and both submitted payloads are present, start one pinned Go History service for task-start RPCs. One poller must receive each workflow/run exactly once with a nonempty token and a started event.

Dual-index inventory: pinned Go visibility/factory.go builds both managers and selects reads, shadow reads and writes via dynamic settings. Rust configuration can derive a secondary index from secondary_visibility or name a second datastore. The standard factory still rejects both Elasticsearch dual layouts. Existing injected mixed-store tests do not cover normal dual-index startup, per-index mappings, dynamic read cutover, shadow reads or independent write failures.

[Focused run 53159968633](https://github.com/auenkr/temporal-rs/actions/runs/53159968633) passed at `12ff5ed9fca4cb8795e5bbc68ec5fe44a64303d5`. The two cluster UUIDs differed. The 127.0.0.1 and 127.0.0.2 TLS routes used the same verified DNS name and inline identities. Both full Frontends matched on 320 combined trusted List and Count calls and all eight route traces across four History pairings. All 32 negative calls returned Unavailable. Go→Go, Go→Rust, Rust→Go and Rust→Rust Matching handoffs moved from range 1 to 2. Each replacement delivered both expected run IDs with nonempty tokens and started event ID 3. Polls were serial and stopped after the two deliveries. Completion, subsequent timeout redelivery, DNS-to-DNS overrides and independent cluster replication are not covered.

### Standard Elasticsearch dual stores

Pinned Go `6f1263af4e13f70502187053004d4680d582e043` builds each configured visibility manager before applying the dynamic selector. Rust now uses the existing secondary datastore expansion for both a named secondary and inline `indices.secondary_visibility`. Each manager receives its own index, processor and verified transport. Store-level type lookups use that index. The namespace mapper retains the primary fallback for legacy aliases. The comparison varies physical Elasticsearch mappings, leaving divergent custom attribute registrations untested.

Use separate single-node clusters for explicit stores with one mutual TLS route each and no bulk mirroring. Inline indexes share one node. A numeric WorkflowId subfield rejects wf on one index while both accept 123. The pending row survives shutdown. After mapping repair the next History owner sees one create and one external-version conflict. The third owner must advance the range without further writes. The read fixture clones metadata into a separate membership ring while retaining both original Elasticsearch indexes. A stopped History heartbeat prevented Go Frontend bootstrap in [run 53163602622](https://github.com/auenkr/temporal-rs/actions/runs/53163602622).

[Run 53166152406](https://github.com/auenkr/temporal-rs/actions/runs/53166152406) at `53f0843093ea17d6a2bcaea2de1c5c9ed0ac3188` passed both mixed replacements, Rust inline recovery, live List and Count cutover and shadow selection in both directions. Each of four sequential Matching pairs delivered two tokens to a single poller. Pinned Go History completed the workflows with those tokens and both documents reached Completed. A subsequent lost-response regression observed an extra delete activity retry when the worker reported “Not enough hosts to serve the request”. The exact retry assertion remains in place.

[Focused run 53168879891](https://github.com/auenkr/temporal-rs/actions/runs/53168879891) passed at `ca92a11fa62813da83f083e2887aa7f50dd20001` with an empty formatting patch. Explicit Go→Rust→Go and Rust→Go→Rust plus inline Go and Rust controls all ended at range 6 with zero pending tasks, zero DLQ depth and no settled writes. Each recovery returned exactly one 201 and one 409. Both Frontends served four List/Count pairs each with the expected index paths and results, including shadow reads against divergent data. All eight Matching deliveries completed and indexed. The unchanged single-store, TLS and lost-response checks passed. Dual writes were configured at startup. Live write-mode switching, shadow failure deadlines and Rust History completion of polled tokens remain outside this comparison.

### Live writing modes, divergent attributes and shadow deadlines

Both languages evaluate `system.secondaryVisibilityWritingMode`, `system.enableReadFromSecondaryVisibility` and `system.visibilityEnableShadowReadMode` on every call, so a running owner follows the dynamic config file. An unknown mode means `off`. A switch does not backfill: a store misses whatever was written while its mode excluded it, until a later write of the same execution.

A shadow read outlives its request but keeps the request's deadline. Without a deadline only `Close` ends it. Rust had a fixed 30 s limit instead. `headers::scope` now carries the deadline, from the Frontend call or the `grpc-timeout` header. `spawn` keeps it and `background` clears it.

Search attribute types belong to an index. The namespace mapper and the History upsert validation use the primary index, so a name can pass validation and still be unknown or of another type in the secondary:

- Unregistered in the secondary: the value is written with the type in its payload. The index template is not dynamic, so the field is stored but cannot be searched, and a query for it returns InvalidArgument.
- Registered with a conflicting type: the secondary write fails with Internal "unable to decode search attributes". The primary write succeeds. The task stays pending across an owner replacement, outside the DLQ while `history.TaskDLQInternalErrors` is false, and drains once the mode excludes the secondary. Rust returned another error class here before.

Go History also maps the preallocated attributes (`Keyword01` and so on) in each index after startup. Rust did not, so these attributes could not be searched on an index created from the template alone. `services/history/preallocated_search_attributes.rs` now does this per store.

Fixture notes: `partial_seed` has no `cluster_metadata_info` row until a server has started on the database, so `live_case` starts Go Matching once before it edits the registrations. [Run 53176099313](https://github.com/auenkr/temporal-rs/actions/runs/53176099313) failed on that missing row. Allow 7 s after replacing the dynamic config file, because the poll interval is 5 s.

[Run 53180210938](https://github.com/auenkr/temporal-rs/actions/runs/53180210938) passed at `de1e8fa1fc0805cfe3c32943ec053f58663037df` with an empty formatting patch, including the older TLS, single-store and lost-response checks. On two independent nodes, Go→Rust and Rust→Go owners each went through off, dual, an invalid mode, on and dual with equal traces, retained conflicts and resulting mappings. Go and Rust Frontends gave the same rows, types, counts, codes and messages for five queries against each store. A shadow read with a 3 s deadline was cancelled at 2.99 s in both, and one without a deadline was still open after 33 s. Go and Rust History each completed eight polled tokens across the four Matching pairings, with equal status, HistoryLength 5 and StateTransitionCount 3. Repeating a completed token returned NotFound.

Not covered: shadow deadlines through a proxying Frontend, multi-node clusters, and AWS request signing. The next sections cover what else was missing here.

### Changes under pending writes, registrations and the DLQ

`evals/visibility/transitions.py` runs Go→Go, Go→Rust, Rust→Go and Rust→Rust on the same rows, one owner after the other, and requires equal traces. Where a language differs on purpose, the case asserts the behavior of each one and leaves it out of the trace. Its groups are `inflight`, `registration`, `public`, `bootstrap`, `closed`, `connections`, `tombstone`, `reuse`, `bounded`, `unseen`, `partial`, `refused-400`, `refused-413`, `count` and `bytes`, one job each.

A write reads `system.secondaryVisibilityWritingMode` once, when it starts:

- A held bulk write that succeeds reaches the stores selected at its start, whatever the mode is by then.
- A rejected one leaves the task pending, outside the DLQ. The retry reads the mode again. From `dual` to `off` after a rejection by the secondary, the secondary never gets this update. From `dual` to `on` after a rejection by the primary, the primary does not.
- The next owner of a retained task uses the mode that holds then.

Conflicting types of one attribute, where the secondary cannot decode the value:

- By default the task stays pending. Repairing the registration is enough, and it drains.
- With `history.TaskDLQInternalErrors` the primary is written and the task moves to the DLQ. Repairing the registration does not repair the secondary.

#### When an explicit backfill is required

| Situation | Is it repaired without help? | Repair |
|---|---|---|
| Mode changed back to `dual` after `off` or `on` | No | Refresh the workflow tasks (History `RefreshWorkflowTasks`, as `tdbg workflow refresh-tasks`) while in `dual`, or wait for a later write of the workflow |
| Write rejected, and the mode then excludes that store | No | The same |
| Workflow closed while a store was excluded | No | The same refresh. It also works for closed workflows, as long as retention has not removed them |
| Workflow deleted while a store was excluded | No. The record stays in that store and public queries still find it there | Admin `DeleteWorkflowExecution` (`tdbg workflow delete`) while in `dual`. A refresh returns NotFound |
| Connection lost, and the mode then excludes that store | Yes, while the same History process runs and the store comes back | The refresh above if the process stopped first |
| Write refused with 400 or 413 on its own, and the mode then excludes that store | Not in Rust. In Go once the store takes the bulk, in the same process | The refresh above |
| Task never taken by a full bulk worker, and the mode then excludes that store | No | The refresh above |
| Record that the store never had, and its write is kept when the mode then excludes that store | Yes, by the kept write, in the same process. In Rust only while History keeps the shard | The refresh above, if the process stopped or the shard moved or was loaded again |
| Deleted record recreated by a kept write (Go only) | No | Admin `DeleteWorkflowExecution` while in `dual`. A refresh returns NotFound |
| Conflicting type, task still pending | Yes, once the registration is repaired | None |
| Conflicting type, task in the DLQ | No | Repair the registration, then merge the DLQ. A later write of the workflow also repairs its document |

Refreshing made both documents of three running workflows equal, including their versions. Closed ones became equal too, and so did public list and count answers from both stores. Merging DLQ tasks did not change a record that was closed later, and did not bring back a deleted workflow. A DLQ task that is enqueued after a newer write does not replace the newer values.

#### Lost bulk connections

Go's bulk client keeps a bulk that failed as a whole. The task gets a NACK after the retries of the call (up to about 20 s) and retries with the current mode. The kept bulk goes out again with the next one or the next flush, to the store selected first. Rust dropped it. So after an outage during `dual` to `off`, the secondary stayed stale forever in Rust but not in Go. [Run 53196866885](https://github.com/auenkr/temporal-rs/actions/runs/53196866885) shows it. `elasticsearch/processor.rs` now keeps undelivered bulks.

- A kept write is only in memory. It is lost when the process stops, in both languages.
- Without responses, repeated writes and deletions change nothing, thanks to external versions.
- A write kept for a workflow that was deleted in `off` leaves a record in the secondary, in both languages. This is the orphan of the table above.
- Elasticsearch forgets a deletion after `index.gc_deletes` (60 s). See the next section.

Rust deliberately differs in two ways here, and in a third one in the next section:

- Go also keeps a bulk refused with 400 or 413. Each later bulk of that worker contains it and is refused too, so valid writes wait until the store takes the bulk or the process restarts. A restart does not help if the same writes are batched again. Rust does not repeat a refused bulk. It sends the halves, down to single writes, and drops only a write that is refused on its own. The task of that write retries.
- A Rust worker keeps a retried task once. It takes no more writes when it holds 1,000 undelivered ones (or `worker.ESProcessorBulkActions` if larger), or `worker.ESProcessorBulkSize` bytes, and tries again every 5 s. Go waits for an active connection after a lost one, but takes up to one more write per failed bulk during 503 answers.

`evals/visibility/outage.go.inc` compares both processors on lost connections, 503, 400 and 413.

#### Kept writes that outlive a deletion

This concerns visibility records only. The workflow and its history are deleted in both languages, and neither brings them back.

Elasticsearch remembers the version of a deleted document for `index.gc_deletes`, 60 s by default. An older write that arrives later creates the document again. In Go, a bulk worker can keep a write for as long as its bulks fail, while another worker delivers the deletion. Changing the mode is not needed: the task of the kept write ends as soon as the workflow is gone. A later bulk then recreates the record with its old version, and public queries find it.

Rust (`elasticsearch/processor.rs`) prevents that, with no new setting:

- A write counts as confirmed when History submits it, because History has just read the workflow. A later attempt of the same task confirms it again. A deletion can only follow, and Elasticsearch still remembers it when the write arrives.
- A deletion supersedes the kept writes of the same document at once, in all workers of the process. They are dropped with the warning `Dropped delayed visibility writes of records that were deleted since`, and their tasks succeed, as with the version conflict of Elasticsearch.
- A write confirmed more than 30 s ago goes out only with new evidence. First, its document still exists: `_mget` looks it up by document ID, which contains the run ID, so another run of the same workflow ID does not count. Second, if there is no document, the workflow still exists: see the next list. Either confirms the write again.
- Without evidence the write is dropped with the warning `Dropped delayed visibility writes that have no record in Elasticsearch`, and its task, if there still is one, reads the workflow and submits it again.
- A bulk is abandoned 45 s after the oldest confirmation in it. Go has no such limit for a request that hangs.
- If the lookup fails with a connection error, 408, 429 or 5xx, the writes stay. With any other error they are dropped, because creating a wrong record is worse than a retry.
- Deletions are never dropped.

A missing document alone does not tell a deleted run from one that was never recorded. History settles that by reading only (`services/history/executions.rs`). All of this must hold:

1. No newer deletion of the document went through this process since the write was submitted.
2. The mutable state of exactly that run is in the database.
3. The shard has stayed with this process since the write was submitted. Each time a shard is loaded, its owner has a new name, so the name must be the same. After the read in step 2, `assert_ownership` checks the range ID in the database. So no other owner can have deleted the record through its own bulk workers in the meantime.

If the database does not answer, the write waits, its task gets a NACK, and other writes go on. Each round has 15 s and at most 8 reads at a time, as a preemptable caller. A kept write costs about two reads per minute, and only if it has no document. Frontend, Matching and Worker have no such evidence and use the document alone; they do not write workflow records.

With a `worker.ESProcessorFlushInterval` above 25 s, both limits grow with it (interval plus 5 s, and 15 s more), so that new writes are not dropped for waiting. Raise `index.gc_deletes` above that sum.

What the groups show on Elasticsearch 8.5.0, for all four pairs:

| Case | Go | Rust |
|---|---|---|
| Kept write released right after the deletion | Record stays away | Record stays away |
| Released after 75 s, three workers, after a mode change (`tombstone`) | Record comes back | Record stays away |
| Released after 75 s, the two default workers, with and without a mode change, and another run of the same workflow ID (`reuse`) | Old record comes back, the new run is right | Old record stays away, the new run is right |
| `index.gc_deletes` 100 s, released after 80 s (`bounded`) | Record stays away | Record stays away |
| `index.gc_deletes` 100 s, released after 115 s (`bounded`) | Record comes back | Record stays away |
| Run that the store never had, still there, released after 75 s (`unseen`) | Record is created | Record is created |
| The same, but the run was deleted, and another run has its workflow ID (`unseen`) | Old record comes back, the new run is right | Old record stays away, the new run is right |
| The same two with the second owner, `index.gc_deletes` 5 s, released after 25 s (`unseen`) | As above | As above |
| Record deleted, but the deletion of the workflow state is stuck (`partial`) | Record comes back and outlives the workflow | Record stays away |
| Shard had another owner in the meantime, run never recorded (`partial`) | Record is created | Record is missing until a refresh |
| Owner replaced while it keeps the write of a deleted workflow | Record stays away | Record stays away |
| Owner replaced with an undelivered write of a workflow that exists | The next owner delivers it | The next owner delivers it |

The cost in Rust: some reads during an outage, and a refresh where the evidence is missing. With `dual` to `off` during an outage of the `count` group, 5 or 6 of 1,006 new workflows needed a refresh afterwards, and 6 or 7 of 41 in `bytes`. These are the writes that the full worker had not taken. With the document as the only evidence, all 1,006 did. Go needed none there, but its tasks stay blocked and its History does not stop.

Limits of the Rust safeguard:

- Once the shard moved or was loaded again, only the document counts. Runs that the store never had then need a refresh. The same holds for kept writes whose task had ended when the process stopped.
- `index.gc_deletes` below 45 s: a bulk that is under way, or hangs, while another worker delivers the deletion can still arrive too late. Writes that wait in Rust are safe, as `unseen` shows with 5 s.
- It cannot recall a request that a proxy or the network holds after Rust gave it up.
- A lookup on a replica that missed the deletion could confirm a stale write. Only single-node clusters are tested.
- While the deletion of the workflow state is stuck, a retried task that has no kept write still finds the workflow and may write the record again, as in Go. This follows from the sources and is not tested.
- If the mode excludes the store during the deletion, and the workflow state is still there, a kept write may leave an orphan. Repair it as in the table above.
- A kept start write of a run that closed in another mode creates a record that says Running until a refresh, as in Go.
- It does not remove records that Go has already brought back.

##### While a Go History can still run

1. Before or early in an outage, set `index.gc_deletes` of the visibility indexes above the longest time for which bulks may fail, for example `PUT /<index>/_settings {"index":{"gc_deletes":"1h"}}`. It applies at once, without a restart. This protects up to that time only, and Elasticsearch keeps the deletions in memory for as long.
2. If the outage lasts longer, replace each Go History before the store takes bulks again. Kept writes end with the process, and pending tasks are in the database. Never run two owners at once.
3. Wait until the bulk errors have ended for longer than that time, and then set `gc_deletes` back to `null`.
4. If deletions took place without this protection, compare the records with the workflows in `dual`. Where a refresh returns NotFound, remove the record with admin `DeleteWorkflowExecution` for that exact run. Refresh the others.

#### Full bulk workers in a live server

The groups `count` (`worker.ESProcessorBulkActions` 1,000) and `bytes` (`worker.ESProcessorBulkSize` 20,000) use one bulk worker and a secondary that answers 503.

- Rust stops at exactly 1,000 writes, or with the write that crosses the byte limit. Go goes on.
- With the default 500 actions, a worker reaches 500 quickly and then takes about one write per failed bulk in both languages, so 1,000 takes hours.
- After `dual` to `off`, Rust tasks used to wait for the full worker without a limit. `elasticsearch/store.rs` now ends that wait after `worker.ESProcessorAckTimeout`, and the retry uses the new mode.
- In Go they remain blocked: retries from before the change all queue for the worker. In one `bytes` owner the failed bulk grew from 34 to 55 writes for 41 workflows, so it held duplicates. History did not stop within 45 s either, because `Add` holds the lock that `Stop` needs. It has to be killed. Rust gives up after 5 s and stops.
- Pending tasks are in the database. The next owner delivered all of them, also after a killed Go owner.

#### Search attribute registration

Rust's OperatorService stored every custom attribute as a namespace alias. Go does so only for SQL stores, or with `frontend.enableElasticsearchNamespaceSearchAttributeAliases`. For an Elasticsearch store it extends the index mapping and the cluster metadata, and this needs a cluster-level role. `operator/search_attributes.rs` now follows Go for each store.

- Removal only unregisters. The field stays in the mappings. In a dual setup Go changes the registration of the primary index only, and the secondary keeps its entry. Rust does the same.
- Servers cache registrations for 60 s. Until then History rejects a new attribute with `BadSearchAttributes`. [Run 53185629425](https://github.com/auenkr/temporal-rs/actions/runs/53185629425) shows it for both languages. `system.forceSearchAttributesCacheRefreshOnRead` avoids the wait, for tests.
- A cache ignores a metadata row whose version is not higher than its own.

#### Polled tokens through the public Frontend

Go and Rust Frontend with Matching, each with all four History pairs: two polled tokens completed their workflows, and repeating one returned NotFound. The third timed out while History was replaced. The next owner delivered it as attempt 2, rejected the old token with NotFound and accepted the new one. Events, close status, HistoryLength and StateTransitionCount were equal.

### Concurrent first start of several services

Services that start together on an empty database all find no row in `cluster_metadata_info`. Each makes up a cluster ID and writes version 0. One write wins. In pinned Go (`initCurrentClusterMetadataRecord` in `go/temporal/fx.go`) the retry of the others then finds another cluster ID, an immutable field, and the server exits with "failed to initialize current cluster metadata". A restart succeeds. This is not a fixture problem: any deployment with one process per service can hit it, and the Rust server did in runs 53185629425 and [53187957106](https://github.com/auenkr/temporal-rs/actions/runs/53187957106).

Rust deliberately differs from Go here. After a failed creation, `startup/cluster.rs` reads the row again and continues as if it had started later, with the same warnings for settings that differ and the persisted values. Without a row, the original error is returned. A rejected update of an existing row is still an error, as in Go, so servers that start together with a changed configuration can still collide and need a restart.

The `bootstrap` group forces the order without History: an `EXCLUSIVE` table lock lets both services read but not write, and the second is stopped with SIGSTOP until the first has committed. The sequential owner cases still wait for the row before they start History, because Go needs that.

#### Evidence

- [Run 53188154553](https://github.com/auenkr/temporal-rs/actions/runs/53188154553) passed every job at `302cd125014d2b2e35b004a955dfeb4a4b0a61cf`, before the startup fix: in-flight writes, registrations with the DLQ, the public Frontend, and the older single-store, TLS, dual-store and lost-response comparison.
- [Run 53189668825](https://github.com/auenkr/temporal-rs/actions/runs/53189668825) passed every job at `309f88fc200a97d278fa19fa6777171c5f7746fa`, with the startup fix (`3228c4511`) and the `bootstrap` group. As the second server, Go exited in both pairs and joined after a restart. Rust went on in both pairs. The row of the first server was unchanged, and the other shard count was reported each time.

- [Run 53196087376](https://github.com/auenkr/temporal-rs/actions/runs/53196087376) passed all 10 jobs at `54f49950be7fb847d2c3f190661640dd6250cf3a`, formatting only.
- [Run 53196866885](https://github.com/auenkr/temporal-rs/actions/runs/53196866885) at `46c1a25663a5ee8e9a6601a765e1aedbc4a967a5`, before the processor fix: `closed` passed for all four pairs. `connections` failed for Go→Rust and Rust→Go because of the dropped bulk. Rust→Rust exited at startup, when two processes updated the existing metadata row at once. The other 10 jobs passed.
- [Run 53200136345](https://github.com/auenkr/temporal-rs/actions/runs/53200136345) at `35c00f49bb47f1a59a53408822f5e7f6af180b2b`, with the fix: `connections` passed for all four pairs, and so did the outage comparison in `compare`. `closed` failed for Rust→Go only, because the fixture sent a request before the Frontend knew the new History host.
- [Run 53207301754](https://github.com/auenkr/temporal-rs/actions/runs/53207301754) passed all 12 jobs at `6991db43e668a905417ab274e0026ec0c5398b71`. Both `closed` and `connections` passed for all four pairs, and the formatting patch was empty.
- Runs 53196934594, 53199484426 and 53200093509 were cancelled before any job started, and prove nothing.
- [Run 53212519663](https://github.com/auenkr/temporal-rs/actions/runs/53212519663) at `21cf2dfb3a420a637a3580c67346515ea083cd07`, before the last two fixes: 12 of 17 jobs passed, `tombstone` among them. In `refused-400` and `refused-413`, Rust held back valid writes for 90 s. In `count` and `bytes`, Rust tasks were still pending 400 s after `off`. The Go owners failed there on an expectation that pinned Go does not meet. `public` failed for Rust→Go behind a Rust Frontend, because the fixture completed a task before the Frontend knew the new History host.
- [Run 53212552590](https://github.com/auenkr/temporal-rs/actions/runs/53212552590) at `0cdb15ccbd441cb8cb740a433ceb99d0aa380422`, with both fixes: 15 of 17 passed. `count` and `bytes` failed only for a first owner in Go, on that expectation.
- [Run 53218417647](https://github.com/auenkr/temporal-rs/actions/runs/53218417647) passed all 17 jobs at `c95571b204db46a74ca1cf36d65fc423fe533626`, with an empty formatting patch.
- [Run 53225307276](https://github.com/auenkr/temporal-rs/actions/runs/53225307276) at `e8cd2bdd391ed396bc2edc9d8d2611a3cac89eb5`, with the safeguard against recreated records: 18 of 19 jobs passed, `tombstone` and `bounded` among them. `reuse` failed for the three pairs with Rust without reaching its check. Rust takes its two workers in turn, and the deletion always joined the kept write.
- [Run 53230765502](https://github.com/auenkr/temporal-rs/actions/runs/53230765502) passed all 19 jobs at `ed6289ae6049c5da893e94a1076b3952e6083a06`, with an empty formatting patch. In `reuse`, every deletion went through the other worker by the second attempt. Run 53218417647 above shows Rust without the safeguard: it recreated the record as Go does.
- Delayed writes of runs that the store never had, with the workflow state as evidence:
  - [Run 53244329773](https://github.com/auenkr/temporal-rs/actions/runs/53244329773) at `d17fa4c63ee892965320ea7a7a2efbe6ee6a479b`: 17 of 21 jobs passed. `startup` and `clippy` failed on a missing test feature and a lint. `unseen` and `partial` failed in the fixture.
  - [Run 53250359114](https://github.com/auenkr/temporal-rs/actions/runs/53250359114) at `99750c1c48aebebf6e079fef7475477ea164e104`: 20 of 21 passed. `unseen` failed in two Go rounds, because the record of the reused workflow ID joined a blocked worker.
  - [Run 53255967930](https://github.com/auenkr/temporal-rs/actions/runs/53255967930) at `a03cd1ac7db762fd7428eebd4bc9ca13380712d7`: 20 of 21 passed. `unseen` failed for Rust→Rust only, because the fixture waited for a retry of a write that Rust had dropped.
  - [Run 53259358676](https://github.com/auenkr/temporal-rs/actions/runs/53259358676) passed all 21 jobs at `be4ad93e6f19de4d5d91f9736d472908a35338cd`, with an empty formatting patch.
  - [Run 53250359198](https://github.com/auenkr/temporal-rs/actions/runs/53250359198), the History readiness lifecycle, passed at `99750c1c4`. Later commits change only formatting and the comparison.

For fixtures: Go flushes its bulk workers one after the other and waits for the retries of each, up to about 20 s. The next request goes to the worker after the one that retries. A task that gets a NACK puts another copy of its write into another worker. The range ID of a shard is in its column and in the shard info. An owner loads the second one, so change both.

The 400, 413 and 503 answers come from the loopback proxy in front of the real nodes. Its 413 refuses any bulk with more than one action.

Not covered: a 413 from the size limit of Elasticsearch itself, the limits with several bulk workers, a concurrent first start on Cassandra or MySQL, servers that update an existing metadata row at the same time, multi-node clusters, and AWS request signing.
