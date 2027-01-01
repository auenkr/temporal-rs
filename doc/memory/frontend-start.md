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

## Signal IDs after a lost Frontend handler reply

[Focused run 53043471690](https://github.com/auenkr/temporal-rs/actions/runs/53043471690)
passed candidate `51176a34d` with driver `3eadecfa0` on
`wip/dec31-check-signal-retry` using only terminal_business_ids. Jobs
164248312603 and 164248313000 used Go and Rust History respectively.
Each kept both Frontends alive. Count the 32 attempt pairs once since
the driver's grep repeats summary lines. Success includes an explicitly
checked behavioral difference with pinned Go `6f1263af4`.

Enable EVALS_MIXED_HELD_UPDATE and EVALS_SIGNAL_RETRY_IDS and apply
evals/scripts/frontend-signal-retry.py before building in Actions.
The raw clients disable retries. Inside each public Frontend handler,
record the ID after History success and return Unavailable on the first
armed success. Require two attempts, a link identifying the final ID and
run, and matching full histories from both listeners. The workflows use
unpolled queues. Counts measure recorded signals, not worker processing.

* All 16 supplied IDs, including non-UUID caller prefixes, survived both
  attempts unchanged and had one event each.
* Both Frontends forward an empty ordinary SignalWorkflowExecution ID
  unchanged. History only deduplicates nonempty IDs. Each of the four
  calls recorded two signals. Clients requiring deduplication must set IDs.
* With no indexed fields, SignalWithStart generated a stable ID for each
  create and existing-run call. All eight had one signal apiece.
* With TemporalChangeVersion set on the existing run and an omitted ID,
  Go clones the request before ValidateSignalWithStartRequest generates a
  UUID. The handler retry clones the original again and records a second
  signal with a new UUID. Rust generates once after authorization, so one
  signal is recorded. Both History owners reproduced the same difference.
  Keep Rust's existing duplicate protection. Matching this Go behavior
  would introduce duplicate delivery. Supply a stable ID for equivalent
  behavior across Frontends. This experiment does not cover independent
  client retries, transport disconnects or indexed creation.

## Separate signal retries after Frontend replacement

Enable EVALS_MIXED_HELD_UPDATE and EVALS_SIGNAL_REPLACEMENT in the
isolated Actions cluster. This uses unmodified service binaries. A client
interceptor captures each decoded success, clears the response and returns
Unavailable to the caller. Disable gRPC retries. For each initiating
Frontend, use two unpolled workflows, one with TemporalChangeVersion and
one without. Send SignalWithStart to create, SignalWithStart to signal the
existing run and an ordinary SignalWorkflowExecution to its workflow ID.
Each logical operation has a distinct nonempty caller request ID.

Before killing the initiating Frontend, read each current run through the
other listener. Require one workflow start and one matching event per
request ID. Reap the process, restart the same implementation and verify
its PID changed while History stayed up. Replay the original requests
on fresh connections through the opposite implementation first and
through the restarted listener second. Compare the full responses,
including run, chain, Started and signal links, with the withheld
successes. Compare the full current histories with their pre-crash copies.

Generate and retain an ID before the first attempt, reuse that ID and
request on ambiguous failure and choose a new ID for each intended signal.
An ordinary signal can target a specific run if the caller already knows
it. This fixture uses workflow ID alone and keeps that run open. It does
not establish deduplication across a new run, after closure or after
History replacement. It measures recorded events, not application side
effects. The loss is injected after decoding, not by a broken network.

[Focused Actions 53044557028](https://github.com/auenkr/temporal-rs/actions/runs/53044557028)
passed candidate `144149a3a` with driver `ec6b767d9` on
`wip/dec31-check-signal-replace` using only terminal_business_ids.
Job 164251906119 retained Go History PID 18805. Job 164251906561 retained
Rust History PID 19036. Each job replaced both Frontends in turn. Across
four replacements, 24 withheld replies and 48 separate retries left eight
runs with 24 signals and zero duplicates. All response comparisons passed.
The driver echoes result markers with grep. No production fix was required.

## Cancellation and reset after Frontend replacement

Enable EVALS_MIXED_HELD_UPDATE and EVALS_RESET_REPLACEMENT in the
Actions-only mixed fixture. Complete the first workflow task at event 4
on a fresh open run for each case. Exercise RequestCancelWorkflowExecution
and ResetWorkflowExecution with an explicit base run and with only the
workflow ID. The observer withholds the decoded success and returns
Unavailable. Reap and restart the initiating Frontend. Send independent
requests with the original caller IDs through the opposite listener and
then the restarted listener. Keep History up throughout.

A successful cancellation response alone cannot prove ID preservation.
Pinned Go checks the run's cancel-requested flag and treats repeated
requests as no-ops. Check one cancellation event, one execution and the
persisted CancelRequestId before and after each retry. For reset, check
the successor's CreateRequestId, the base and new run IDs in the reset
failure event, exactly two executions and the same current run. Compare
full current histories and public replies for both operations.

Reuse the same nonempty ID for each retry and a fresh ID for a new
operation. Pin the target run if the intended operation is run-specific.
These checks keep the current run unchanged between attempts except for
the intended reset. They do not cover a subsequent independent reset,
worker completion of cancellation, or disabling the default
history.enableResetWorkflowRequestIdDeduplication setting. In rollback
mode a successor can inherit the original start ID instead of the reset
ID, so the default deduplication guarantee does not apply.

[Focused Actions 53045820190](https://github.com/auenkr/temporal-rs/actions/runs/53045820190)
passed candidate `6d8575eb8` with driver `c541ae2a7` on
`wip/dec31-check-reset-replace` using only terminal_business_ids. Jobs
164256067225 and 164256067638 kept Go and Rust History respectively.
Four Frontend replacements, 16 withheld successes and 32 separate retries
produced exactly eight cancellation-request events and eight successor
runs. No request ID, response or current history changed on replay.
No production difference was observed against pinned Go `6f1263af4`.

## Reset deduplication during mixed History rollout

The reset setting controls the ID stored by a **new** successor. The
initial duplicate check compares the current run's creation ID with the
incoming reset request ID even when the replacement has deduplication
disabled. Pinned Go implements these separately in
service/history/api/resetworkflow/api.go. Rust mirrors them in
rust/crates/temporal-history/src/engine/reset.rs. Both default to enabled.

Use EVALS_MIXED_HELD_UPDATE and EVALS_RESET_CONFIG_SWAP in the isolated
Actions fixture with DYNAMIC_CONFIG=config/reset-retry-disabled.yaml.
Only the replacement History process receives the selected configuration
file on each swap. The enabled file is the empty server-default config.
Keep both Frontends running. Complete one workflow task and reset at event
4. Repeat the same request through the opposite listener and then the
original listener after replacing History. Exercise both explicit base and
current-run targets. Verify the actual current pointer, serialized creation
ID, event 1 request entry, execution count, reset parent and successor.
Require unchanged history for duplicates and a termination event on each
superseded reset run. These are independent public calls after a process
swap, not a dynamic reload or a transport fault.

[Focused Actions run 53046938392](https://github.com/auenkr/temporal-rs/actions/runs/53046938392)
passed both directions on candidate `1f2297e02` with driver `a0156b50d`.
Six History replacements covered 24 workflows and 48 retries. Each row
covers eight workflows. Successor counts include the initial reset and
exclude the original workflow run.

| Initial History | Replacement History | Successors per workflow | Retry behavior |
| --- | --- | ---: | --- |
| Enabled | Disabled | 1 | Both retries reused the stored reset ID. |
| Disabled | Enabled | 2 | The first retry created a successor with the reset ID. The second reused it. |
| Disabled | Disabled | 3 | Each retry terminated the prior successor and created another. |

Go and Rust agreed for both target forms. Keep deduplication enabled on
all History hosts. A stable nonempty request ID alone cannot prevent a
second reset when the first successor inherited the start ID. Enabling
deduplication does not rewrite that successor. If a reply was lost during
a rollout, check the current run and reset lineage before retrying to avoid
terminating a successful reset. The [default-on Frontend control](https://github.com/auenkr/temporal-rs/actions/runs/53045820190)
covered listener replacements separately. No production change was needed.
