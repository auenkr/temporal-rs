# Elasticsearch visibility keys

Go pin 6f1263af4e13f70502187053004d4680d582e043 uses GetDocID for index, get and delete. At 511 run bytes it drops the workflow and separator. Below that threshold it keeps the separator even when the first workflow rune cannot fit. Bulk index acknowledgements use the decimal shard and task key, while deletes correlate by document ID. Both writes use TaskID as the version.

The key comparison step compiles the two Go functions, delimiter and TruncateUTF8 directly from the checkout, removing the util package qualifier. It compares 6,204 UTF-8 document cases and 16 signed integer pairs against the standalone Rust module. No cluster is involved.


## Workflow writes at the bulk processor boundary

The Rust visibility crate now builds BulkRequest from store::Record, optional store::Closed, or DeleteWorkflowExecutionRequest. Supply the NameTypeMap for the destination index. Starts and upserts share a builder. A present document means index, an absent one means delete. The v7 client must set version_type to external for both operations. The acknowledgement key is processor metadata, separate from the document ID.

GenerateESDoc omits CreateTime, includes parent IDs independently even when present but empty, and includes both Memo and MemoEncoding only for nonempty memo bytes. The JSON memo is standard padded base64. Attribute decoding permits lists and metadata fallback. An invalid string or date drops the entire attribute, including a list containing one bad item. The inclusive limits are 32,766 UTF-8 bytes per string and Unix nanoseconds 0 through i64::MAX per date. Decode failures still fail the write. Closed fields are applied last and ExecutionDuration is signed nanoseconds.

The focused workflow copies the Go eval into the pinned Elasticsearch test suite and captures Processor.Add calls with successful mock acknowledgements. Rust uses the real visibility crate in a temporary example. Compare parsed JSON with integer precision preserved. The artifacts contain both sets of requests and the runner formatting patch.

Remaining dependencies include the index type provider lookup and error/metric handling, configuring the production client, wiring the processor to the History retry path, read/query support, and Store/factory integration. The factory continues to reject Elasticsearch. These comparisons do not establish live cluster compatibility.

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
