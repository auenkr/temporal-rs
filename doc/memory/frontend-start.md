# Frontend start request identity

Pinned Go defaults request IDs in `prepareStartWorkflowRequest` and `ValidateSignalWithStartRequest`. Rust Frontend's `Typed::local` clones the admission message on every handler attempt. Defaulting empty IDs only in validation would generate a different UUID on each attempt. Assign once after authorization, before redirection and handler retries. Leave supplied IDs unchanged. Separate client RPCs with empty IDs are independent. Retrying clients must provide their own stable IDs.

The Rust chain test `start_ids_survive_handler_retries` injects `Unavailable` on the first attempt of each start and signal-with-start call. It checks generated ID shape, separation between calls, identical IDs within a retry pair, and preservation of caller IDs. This is a handler test. It does not simulate a transport failure after a History commit.

Run the `frontend_start` selector in Evals. The harness uses port 7233, an unpolled queue, and the existing callback loopback allowlist. It compares all Go against Rust Frontend with Go History, Matching and Worker. Raw requests avoid SDK request-ID generation. SDK history reads count starts and signals after explicit replay, a fresh ID and two calls without IDs. The callback checks cover invalid conflict options, unknown variant, missing internal token, oversized URL and headers, absent host, unsupported scheme, header normalization and repeated attachment to an existing run. These workflows stay open on the disposable cluster, so callback delivery is outside this comparison.

Actions 51992445066 at `ce075c9bb` passed formatting, the Rust retry test and both live deployments. All nine validation errors matched by code and exact message. Both deployments reported one workflow start and four signals after five signal-with-start calls. Replaying the attachment left two normalized callback registrations. No History changes were needed.

## Lost successful History response

Actions 51995077511 at `08dc30400` passed `frontend_start` and `frontend_start_lost` with both all-Go and Rust Frontend alone. Use selector `frontend_start` for both. The workflow builds the pinned Go server with `evals/scripts/frontend-start-overlay.py`. A separate Go harness overlay can trace Frontend calls independently. The server overlay acts only when `EVALS_FRONTEND_REPLY_LOG` is configured and the workflow ID begins with `evals-lost-`. It runs outside History's server interceptor after successful execution, records the response and substitutes gRPC Unavailable for the first success per workflow and method. Each deployment writes `history-start-replies.log` under its own logs directory.

Each side withheld six successes covering generated and caller-supplied IDs for start with a callback, signal on that running execution and signal creating a new execution. Every pair had one withheld success and one successful replay with identical request ID, run ID and Started flag. The four runs each had one start and one signal. Both callback-bearing starts had one standby callback with matching persisted request ID and aggregate count and size, checked directly in PostgreSQL. No additional Frontend discrepancy surfaced.

This models losing a committed result through a retryable status. It does not sever a TCP connection or identify which client or handler retry layer performed the replay. The separate Rust chain test forces the handler layer. The callback assertion covers registration, not delivery.

## Update IDs after a lost committed reply

Pinned Go `6f1263af4` reuses the same request in the retry interceptor.
prepareUpdateWorkflowRequest assigns a UUID to an empty Meta.UpdateId.
For ExecuteMultiOperation, prepareStartWorkflowRequest also fills the
nested StartWorkflow request ID. Rust cloned the initial empty fields
for each handler attempt. A retry after a successful History response
could execute a second update.

[Baseline 53041215380](https://github.com/auenkr/temporal-rs/actions/runs/53041215380)
ran `b3c2de5b2` with driver `3aef9d434` and pinned Go History. Each
Frontend received three public calls with client retries disabled.
The Actions overlay in evals/scripts/frontend-update-retry.py records
IDs after a successful History reply and substitutes Unavailable on
the first success of each armed call. The workflow adds one per update.
Go returned 1, 2, 3. Rust returned 2, 4, 5 and recorded five acceptance
and completion pairs. Under USE_EXISTING the nested start and update
IDs both changed on retry. The standalone generated update ID also
changed. The explicit ID remained stable on both Frontends.

Rust now generates the nested start ID once after authorization. A
per-RPC extension holds the generated update UUID across handler attempts.
The handler consumes it only after checking the caller-supplied ID length
and serialization context. Absent metadata remains invalid. Direct
handler calls without the chain retain the local UUID fallback.

For replay, enable EVALS_MIXED_HELD_UPDATE and EVALS_UPDATE_RETRY_IDS,
apply the Actions-only overlay before building both servers and run
namespace-smoke. The two listeners run sequential cases in a disposable
cluster. The harness arms the file only during one call, checks two
successful History attempts, disarms and replays the resulting ID through
the opposite Frontend. Require equal public update responses, linked
acceptances and completions, workflow result 3 and a single completed
execution with the initial generated start ID. This isolates local
Frontend handler retries after History success. It does not simulate
a network partition or make separate empty-ID client RPCs idempotent.
Clients retrying across RPCs must still provide stable IDs.

[Fixed run 53042012744](https://github.com/auenkr/temporal-rs/actions/runs/53042012744)
passed candidate `374ad7063` using driver `06814f9c6` on
`wip/dec31-check-update-fixed` with only terminal_business_ids enabled.
Go and Rust History each served both Frontends. All 12 induced losses
kept stable IDs. Each workflow returned 1, 2, 3 and closed with exactly
three accepted and completed updates. The opposite listener replayed
every update successfully. All 14 focused Rust tests passed after
removing the Rust overlay. The runner reported two rustfmt line wraps,
applied with these notes. No History or persistence changes were needed.
