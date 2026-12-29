# Concurrent activities in one paginated SDK workflow

The [pinned Cadence case](https://github.com/cadence-workflow/cadence/blob/1942827eba428917911824b8b701d0ff9861fb73/canary/concurrentExec.go)
schedules 25 activities initially and replenishes one slot after each
completion up to 250 total. This fills the gap between the existing
multi-workflow soak and the separate long-history pagination probe.
The [manual workflow](../../.github/workflows/temporal-sdk-window.yml)
runs the same Go SDK application on homogeneous Go and Rust stacks,
each with a new PostgreSQL database pair and namespace.

The [SDK workflow](../../evals/cmd/sdk-canary/window.go) uses a selector
and one distinct activity ID per input. Eager dispatch is disabled.
The worker blocks the first 25 callbacks until all have entered, then
permits one completion per 100 ms tick to encourage a long history.
It rejects repeated indices, retries and mismatched IDs. Each callback
returns its index plus one. The client must receive 1 through 250 in
index order, independent of completion order.

The [checker](../../evals/scripts/check-sdk-window.py) requires more
than 1,000 contiguous events, a maximum of 25 outstanding schedules,
one linked start and completion per index and no unhandled event types.
It checks every activity input and output and the decoded workflow
result. At requested page sizes 31 and 127, each request must use the
preceding token and the correct namespace and execution. Both complete
traversals must exactly match the SDK iterator history. The Go SDK
replays that history. The stopped SQL reader compares all event batches,
branch, execution, current pointer and closed visibility. Controls
corrupt a completion link, each traversal's second request token and
the current pointer.

Workflow task grouping may vary. The comparison requires identical
ordered results and validates each stack against its own recorded
history. This is a correctness probe with paced activity completion.
It does not measure throughput, mixed-service handoffs or retry behavior.

[Actions 52530420321, job 162522130257](https://github.com/auenkr/temporal-rs/actions/runs/52530420321/job/162522130257)
passed at `5e8434654` on 2026-12-29 with [artifact 18148569371](https://github.com/auenkr/temporal-rs/actions/runs/52530420321/artifacts/18148569371).
Both arms overlapped the first 25 callbacks, returned the same ordered
250 results and passed SDK replay, SQL validation and four negative
controls each. The final workflow has manual dispatch only.

| Stack | Run | Events | Pages at 31 | Pages at 127 |
|---|---|---:|---:|---:|
| Go | `01a2c200-7758-77b7-abd3-48542051b419` | 1505 | 25 | 6 |
| Rust | `fd5ae36c-ea9e-49a6-b70d-4419f7cf837d` | 1505 | 25 | 6 |

Page sizes are request values. The server can return complete event
batches. The checker compares the entire concatenated history and
does not assume a fixed number of events per response.

## Live History replacement with all initial callbacks held

The [handoff workflow](../../.github/workflows/temporal-sdk-window-history.yml)
runs gggg → grgg and grgg → gggg with the same application worker,
Go Frontend, Matching and system Worker. It replaces History gracefully
once per arm. The SDK holds all first 25 callbacks before any can return.
The barrier uses callback arrivals and committed schedules. It does not
infer readiness from elapsed time.

The open history consists of four workflow events and 25 schedules,
with next event ID 30. The one-attempt retry policy means the started
events are transient until completion. The SQL reader decodes all 25
ActivityInfo rows before and after replacement, binds each to its SDK
callback and schedule, and compares request ID, attempt, transient start
ID, timestamp, queue and identity. It verifies the running execution,
current pointer, branch and visibility and rejects five corruptions at
each snapshot. The SDK fetches the same prefix through the new owner
before releasing the callbacks.

At close, each schedule must have one start and one completion with the
right indexed payload. The final history must retain the held prefix
and match both cursor traversals and every SQL event. The original
branch must have zero outstanding activity rows. The worker checks
for repeated callback indices and the SDK replays the closed history.
This checks successful completion of in-flight callbacks on a stable
application worker. It does not inject worker loss or retry attempts.

[Actions 52532273593, job 162528515829](https://github.com/auenkr/temporal-rs/actions/runs/52532273593/job/162528515829)
passed on `247fb481f` with [artifact 18149214061](https://github.com/auenkr/temporal-rs/actions/runs/52532273593/artifacts/18149214061).
Both directions retained 25 starts and next event ID 30, then returned
all 250 indexed results once, with zero pending rows. Both replayed
1,505 events. Each traversal used 25 pages at size 31 and six pages at
size 127. Each arm rejected ten open SQL mutations, one stale pointer,
two corrupt activity links, a broken event sequence and two cursor
mutations. The final workflow is manual only.

| History | Run | Branch |
|---|---|---|
| Go → Rust | `01a2c20c-a0e2-736a-a793-3e19cef8aa1b` | `01a2c20c-a0e2-73de-ba84-56a4ba59e210` |
| Rust → Go | `967b499e-ab0b-43d2-856c-1e10ca66c83c` | `dd8d0a6d-27fe-4900-be11-ebef48b2ed25` |

## Abrupt History loss while 25 callbacks are held

Choose `crash_history` on the manual handoff workflow. The default retains
graceful replacement. The crash option requires the dedicated window
handoff mode and uses separate artifact name `sdk-window-crash`.

The launcher waits for the original 25 callbacks, reads open SQL and
kills only the original History process. It requires a reaped SIGKILL
exit with the original PID. While History is absent it takes a third
snapshot stage named `reaped` and compares it to the pre-kill state.
Recovery verifies the new executable and the checker compares manifests
to ensure all other service processes stayed in place. The last open
SQL snapshot precedes callback release. All three must contain identical
activity starts and the same branch, run and 29-event history.

The workflow still permits one attempt per activity. The callback log
records index, attempt, run, worker PID and a task-token fingerprint.
No raw token is saved. The gRPC interceptor separately records completion
responses by fingerprint. Only transient Unavailable, DeadlineExceeded
or ResourceExhausted observations followed by success are permitted.
The checker inserts one synthetic transient response as a positive
control and rejects a changed death PID, a second attempt, a repeated
callback and a duplicate durable completion. Retries below the interceptor
are unobserved. This probe holds callbacks until the new owner is ready,
so it does not test loss of an in-flight completion response.

[Crash comparison 52534517891](https://github.com/auenkr/temporal-rs/actions/runs/52534517891/job/162536219923)
passed at `e70b29b75` with [artifact 18148689663](https://github.com/auenkr/temporal-rs/actions/runs/52534517891/artifacts/18148689663).
Each direction had 250 callback entries, 250 durable completions, zero
observed completion RPC retries and zero pending rows at close. SDK
replay, both cursor traversals and all SQL checks passed. The original
25 pending starts were identical before SIGKILL, after reaping and
after recovery. The synthetic retry is a checker control only.

| History | Run | Old → new PID | Events | Pages at 31 / 127 |
|---|---|---|---:|---|
| Go → Rust | `01a2c215-e3fa-7048-9f09-91ba3253da62` | 24572 → 24754 | 1472 | 24 / 6 |
| Rust → Go | `3a52071e-3e1b-4b82-824c-6730bb742ae5` | 25234 → 25405 | 1499 | 25 / 6 |

[Retained check 52535956922](https://github.com/auenkr/temporal-rs/actions/runs/52535956922/job/162541191921)
verified the three producer identities and digests, reran the public
checker on static, graceful and abrupt pairs and confirmed identical
ordered results across graceful and abrupt cases. The 27-event difference
is nine workflow task triplets. Go → Rust had 240 scheduled, started
and completed workflow tasks, Rust → Go had 249 of each. Both had 250
activity schedules, starts and completions with no other event count
differences. Take the net change from `187f7a704` for manual-only use.

## Submit completion payloads before restarting History

The manual `submit_offline` option implies `crash_history`. It leaves the
graceful and crash-with-held-callbacks cases available. The workflow
checks the original [crash artifact 18148689663](https://github.com/auenkr/temporal-rs/actions/runs/52534517891/artifacts/18148689663)
against its producer revision, run, name, digest and Go pin. The paired
comparison depends on availability of that seven-day artifact.

Once SIGKILL is confirmed and the second snapshot is saved, the launcher
releases the first 25 callbacks while History is absent. A client-side
gRPC stats handler records OutPayload for RespondActivityTaskCompleted
and publishes one file per distinct token fingerprint. The launcher
requires all 25 fingerprints before starting a third read-only SQL
check. At that point History must still be absent, all 25 starts must
still match the earlier snapshots and the next ID must still be 30.
Only then may the replacement start. The original SDK history must be
an exact prefix of the completed history.

The checker counts distinct callback indices, outbound gRPC payloads,
completion interceptor statuses and persisted completion events
separately. Every held token must have a send between the release and
the end of the submitted SQL check. Successful responses must come
later. Two controls reject an invalid submission window and an early
success. Repeated payloads can be transport retries. One callback and
one durable completion per index remain mandatory. An outbound payload
is client evidence and cannot by itself establish server receipt.

[Actions 52536479368](https://github.com/auenkr/temporal-rs/actions/runs/52536479368/job/162542938005)
passed at `bb040719d` with [artifact 18149954421](https://github.com/auenkr/temporal-rs/actions/runs/52536479368/artifacts/18149954421).
The submitted snapshot still had 25 pending starts, 29 events and
next ID 30. All first 25 tokens were sent again after that snapshot.
Both workflows returned exactly the same 250 indexed results as the
retained crash baseline. Each had 250 callback entries, 250 durable
completions, no pending rows at close and successful SDK replay.
The retained crash baseline recorded zero completion RPC retries.

| History | Run | Payloads by submitted snapshot | Total sends | Completion RPC retries | History events |
|---|---|---:|---:|---:|---:|
| Go → Rust | `01a2c222-a9ec-7f39-b2ad-c4da853bfdac` | 51 | 330 | 80 | 1451 |
| Rust → Go | `063aa73a-bf43-4825-af24-31d794eeae8f` | 50 | 334 | 84 | 1460 |

[Per-token inspection 52538468502](https://github.com/auenkr/temporal-rs/actions/runs/52538468502)
checked alternating send and response records for every callback. All
164 transient responses were Unavailable on the first 25 tokens in
each direction. Go → Rust had 20 tokens with four sends and five with
five sends. Rust → Go had 16 with four sends and nine with five sends.
Each ended with one OK. All subsequent 225 tokens per arm succeeded
on the first send. The nine-event difference came from 233 versus 236
completed workflow task triplets. These are observations for this run,
not fixed retry counts. Integrate the net change from `caf31a3a8`.

## Lost successful completion response after commit

[Earlier eager evidence](history-eager-completion-loss.md) uses a raw
client and explicit replays. The manual `lose_reply` option here exercises
a non-eager public SDK activity and lets the SDK decide when to retry.
It implies crash and excludes `submit_offline`. This models response
loss at the SDK interceptor boundary. No server or network fault hook
changes the actual completion.

Only echo-000 may return after the first 25 callbacks enter. The
interceptor waits for real success from RespondActivityTaskCompleted,
records the token fingerprint and withholds that success. The workflow
receives the activity result and schedules echo-025, which fills the
vacated slot. The client holds indices 1 through 25. The first SQL check
must show the completed activity linked to schedule 5 and start 30,
completion 31, refill schedule 35 and next ID 36 with 25 pending starts.

The launcher kills History and reads SQL while it is down and again
after the replacement joins. Only then does the interceptor deliver
synthetic Unavailable instead of the prior OK. The fixture issues no
manual retry. It requires one additional outbound payload for the same
token and NotFound on that automatic retry. A fourth SQL snapshot must
match the first three before any held callback can return. The checker
also requires the same SDK prefix and no extra completion or application
attempt. A negative control substitutes a successful retry response.

[Actions 52539114751](https://github.com/auenkr/temporal-rs/actions/runs/52539114751/job/162551983937)
passed at `c5a4421f2` with [artifact 18151758337](https://github.com/auenkr/temporal-rs/actions/runs/52539114751/artifacts/18151758337).
In each arm the SDK retried exactly once, received NotFound, and
continued without a second callback or durable result. All four SQL
snapshots preserved next ID 36 and the 25 remaining starts. Each run
had 250 callbacks, 250 durable completions, zero remaining pending
activities, two matching page traversals and successful SDK replay.

| History | Run | Old → new PID | Events | Pages at 31 / 127 |
|---|---|---|---:|---|
| Go → Rust | `01a2c22d-3dc5-77cc-82f6-c631b74708b3` | 24340 → 24518 | 1469 | 24 / 6 |
| Rust → Go | `b42f1c2c-51ec-4f23-9cda-c57ac13e7039` | 25004 → 25183 | 1502 | 25 / 6 |

[Retained verification 52540704428](https://github.com/auenkr/temporal-rs/actions/runs/52540704428/job/162557461038)
checked the five artifact digests and producer revisions, reran the
window checker on all ten arms and matched the ordered loss outcomes
to the crash baseline. The difference of 33 events is 11 workflow task
triplets, with 239 and 250 completed tasks. The earlier manual eager
comparison remains independent. Integrate the net change from
`e47be710a` and exclude the temporary verification workflows.
