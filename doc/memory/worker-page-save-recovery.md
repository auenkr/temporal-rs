# Recovering a cancellation page save

The optional Rust journal now waits for each page to finish before preparing
the next. This trades inter-page overlap for a known completed prefix on a
save error. Within-page concurrency and the default unjournaled pipeline are
unchanged. The [operator fence](worker-planned-handoff.md) still has to exclude
other pollers, control admission and settle in-flight operations. The example
and Worker cannot enforce that fence. Keep the same journal and an enabled
Rust Worker throughout recovery. Stock Go ignores the extra checkpoint field.

On a transient selection insert failure, the Worker sends the normal progress
fields plus `PendingSelection` in the activity heartbeat. This carries the job,
run, namespace, selector, page number, both cursors and ordered workflow/run
pairs. The activity fails with retryable `BatchJournalUnavailable` before it
submits any target from that page. The Worker flushes held heartbeat details
on failure. Restrict access to History and the journal because these details
include the selected IDs and query. The Worker rejects a checkpoint whose serialized protobuf `Payloads`
exceeds 1 MiB (1,048,576 bytes). This includes metadata and framing within
the heartbeat details, excluding the outer RPC. Pinned Go checks
`request.GetDetails().Size()` in `go/service/frontend/workflow_handler.go`.
A deployment can impose a lower heartbeat limit.

On resume the Worker checks the checkpoint identity and cursor against the
activity. A matching committed row must agree on members and outgoing cursor.
If the insert rolled back, the Worker inserts the recorded selection before
dispatch. A mismatched existing row cannot be overwritten. A missing resumed
page without the failed-save checkpoint still fails closed. Both paths use the
usual per-run intent and History ownership checks and continue at the saved
outgoing cursor. Only the interrupted page is captured. Future pages still
come from visibility. This does not guarantee recovery from an arbitrary
crash before the checkpoint reaches History, journal corruption or loss of
the entire database.

## Isolated eval

The `page` cases of `worker-transient-journal.yml` use the same pinned peers
as [target recovery](worker-transient-journal.md). One fenced Rust Worker
serves eleven selected runs and two excluded controls. An isolated PostgreSQL
relay interrupts the third selection insert. The before-commit case kills the
session inside a sleeping trigger. The lost-reply case withholds the insert
response through ReadyForQuery. An independent database connection checks
for two or three committed pages respectively and four confirmed intents.
The journal stays unavailable through the second activity attempt. The SDK
must observe both scheduled retries before the relay restores access.

The competing-client variants cancel the first run of the interrupted page
while the journal is offline. This changes the set visible to a fresh open
query. The original page must survive, the foreign winner must be denied,
and the Worker must create no intent and issue no cancellation for that run.
The checker compares each Worker dispatch ID, History source and count,
selection order and cursor chain, original checkpoint and page provenance.
The dispatch trace counts Worker operations. It cannot see transport retries.

## Verification

All seven live jobs in [run 53081058630](https://github.com/auenkr/temporal-rs/actions/runs/53081058630)
passed at `a805e61d2c592f55a209efd51c338ed48f7af885`. The first two pages
had four confirmed runs. Both retries reported 4 complete, 0 failed and 11
total. PostgreSQL refused a reconnect on attempt two. Attempt three restored
or replayed page two (zero-based), then saved pages three, four and five.
The two cursor copies in the heartbeat matched the durable selection.

| Cut | Committed pages at cut | Worker dispatches | Successes | Failures |
| --- | ---: | ---: | ---: | ---: |
| Before commit | 2 | 11 | 11 | 0 |
| Lost acknowledgement | 3 | 11 | 11 | 0 |
| Before commit with competitor | 2 | 10 | 10 | 1 |
| Lost acknowledgement with competitor | 3 | 10 | 10 | 1 |

All four cases had exactly eleven cancellation effects and two exclusions.
The original page row was marked replayed only in lost-acknowledgement cases.
Every credited run had one Worker dispatch. Neither competitor run had one.
The extended target confirmation regression and both stable planned handoff
sequences reached 11/11. The batcher filter passed 19 tests with one ignored.

The live run's quality job flagged an unnecessary reference in the cursor
comparison. After removing it, the [quality-only recheck](https://github.com/auenkr/temporal-rs/actions/runs/53082663588)
passed Worker formatting and locked all-target Clippy with warnings denied
at `f1632e174`. The retained workflow is manual-only.

## Failed-save heartbeat boundary

[Run 53083343922](https://github.com/auenkr/temporal-rs/actions/runs/53083343922)
passed all six isolated cases and the quality job at
`3bdf61b99384c4ecc154c8786f0fca258794e140`. Each row below ran with both
rollback and lost acknowledgement against Go `6f1263af4e13f70502187053004d4680d582e043`.

| JSON bytes | Serialized details bytes | Result for each cut |
| ---: | ---: | --- |
| 1,048,543 | 1,048,575 | Recovered, 11/11 |
| 1,048,544 | 1,048,576 | Recovered, 11/11 |
| 1,048,545 | 1,048,577 | Non-retryable failure on attempt one |

The old JSON-only guard would have accepted all three. The uninstrumented
Rust test serialized 1,000-member selections. The disposable live build
added trailing JSON whitespace to reach each exact size with two members
and logged visibility page indices. The probe leaves the guard, membership
and cursors intact. The workflow archives the patch and restores source.
Worker formatting and locked all-target Clippy passed. The batcher filter
passed 20 tests with one ignored.

For accepted sizes the Go client reserialized the stored heartbeat on
attempts two and three and measured the exact requested length both times.
Progress stayed at 4/11 with zero failures until recovery. Each page was
listed once, with eleven dispatches, eleven effects and two exclusions.

Above the limit, History recorded non-retryable `BatchJournalError` with
`batch page save checkpoint is 1048577 bytes, limit is 1048576 bytes`.
The Worker listed only pages zero through two, once each, and dispatched
only the four confirmed prefix cancellations. This held even when the
third selection had committed. Go Describe reported FAILED with 0/0 and
zero failures. These terminal counters do not undo earlier effects. History
and journal checks found four singly canceled runs and nine open runs
including both controls. Keep the external fence in place when reconciling
partial effects. The manual matrix retains all earlier scenarios.

## Reconciling a terminal oversized save

`DescribeBatchOperation` alone cannot distinguish zero effects from partial
work. Completed jobs read memo statistics. For this failed job there is no
pending activity heartbeat to supply counts. The reason field describes
the requested cancellation. Read the job run's activity failure in History
for the checkpoint diagnostic and non-retryable flag.

1. Keep the [external fence](worker-planned-handoff.md) in place. Preserve
   the namespace, job run ID, original target run IDs, journal and histories.
   Do not restart the job or rerun its open-workflow query to infer membership.
2. Read selection rows in page order for that job run. Check both cursors
   and ordered workflow/run pairs. A committed selection alone proves no
   dispatch. The interrupted page can be present after a lost acknowledgement.
3. Match each confirmed intent to its selected run, request ID and winning
   ID. Cross-check the exact target run's cancellation event, source, reason
   and terminal status. A cancellation alone cannot establish ownership.
   Leave missing or conflicting evidence unresolved. Never redispatch as a
   diagnostic step.
4. Report confirmed effects separately from remaining known runs. This
   fixture knows all original IDs from setup. In production, unsaved future
   pages cannot be reconstructed from the journal. A current visibility
   result cannot prove which runs belonged to an earlier query.

The manual `compare_frontends` switch defaults off. When enabled, the two
oversized cases run a second SDK process with only Describe and History
reads after replacing Go Frontend with Rust. The checker compares decoded
protobuf JSON for the full batch response and all fourteen histories, checks
service PIDs, and joins the final journal snapshot with the Worker trace and
target histories. `gggr/reconciliation.json` records the job run, confirmed
run-to-request mapping, open targets and controls. Restrict these artifacts
like the journal itself.

[Focused run 53084167417](https://github.com/auenkr/temporal-rs/actions/runs/53084167417)
passed both cuts at `eb3f4db4e8f40cad2f18abd16e8990f15bea0f7e`. Go and Rust
returned identical FAILED responses (zero complete, total and failed) and
all fourteen histories matched, including the non-retryable size diagnostic.
Two saved pages after rollback and three after lost acknowledgement both
reconciled to four confirmed effects, seven open targets and two untouched
controls. No additional page listing or Worker dispatch occurred. No Rust
parity change was warranted. The focused trigger was removed after the run.

## Ambiguous evidence and workflow ID reuse

The opt-in `ambiguous_evidence` input selects both Frontends for the two
oversized cases and takes precedence over `compare_frontends`. All other
scenarios retain their defaults. This is a synthetic read-only audit, not
an admission or recovery controller. Keep the external fence throughout.

After the original failure snapshot, fixture setup cancels one previously
open target through a competing client and starts a fresh run under the
workflow ID of one of the four confirmed cancellations. Both mutations
finish before the independent reader processes start. The competitor is
external to the failed job and makes no claim about concurrent dispatch.
Each reader allows only SDK system information, batch Describe and History
reads with explicit run IDs. An SDK interceptor returns UNAVAILABLE for the
original run while its replacement remains readable. It then restores access
and reads the exact original run. No service-side History outage is required.

The report covers the eleven original targets. The two controls and the new
run are excluded. Treat an unavailable original as unknown even with a
confirmed journal row. Never substitute a new run or count an unavailable
run as remaining. A matching cancellation source without its corresponding
confirmed winning intent is also insufficient. In this fixture the external
request has a distinct identity and cause and no Worker intent. Remaining
means a verified open original with no cancellation or intent. It grants no
authority to retry. The checker rejects invalid journal provenance before
classification and compares both readers' histories and reports. Preserve
both `go-status/reconciliation.json` and `rust-status/reconciliation.json`
under `gggr` along with the original run inventory and journal evidence.

[Focused run 53085159291](https://github.com/auenkr/temporal-rs/actions/runs/53085159291)
passed rollback and lost acknowledgement at `829f9ffe5b2586df713def9d8855d4e7c19818c4`.
Both Frontends agreed on all fifteen histories after restoration. Each cut
produced the following counts on both readers, with four Worker dispatches
over the full scenario and no additional dispatch during reconciliation.

| Original run evidence | Confirmed | Unknown | Remaining | External |
| --- | ---: | ---: | ---: | ---: |
| History unavailable | 3 | 1 | 6 | 1 |
| History restored | 4 | 0 | 6 | 1 |

The unchanged FAILED 0/0 response could not resolve the missing run.
Only the exact run's restored History together with its winning intent
moved it from unknown to confirmed. No production change was needed.

## Interrupted original-run History pagination

The manual `paged_history` input defaults off. Enabling it includes the
ambiguous evidence setup and both readers for the oversized cases. Each
reader requests all event types for the exact original workflow and run ID
with a maximum page size of one. A server can return an event batch or an
empty final page, so use the continuation token to determine completeness.
The reader saves the first page, injects UNAVAILABLE on the first continuation
through its SDK interceptor, then retries the same request after restoring
access. Each Frontend supplies its own opaque tokens. The fixture neither
persists tokens in reports nor tests transferring one across Frontends.

Keep a partial history unknown even if the prefix appears open or a winning
intent is already available. The checker also excludes a partial prefix
without an intent from remaining work. It requires cancellation after the
first page, contiguous event IDs, token exhaustion, and exact equality with
the original pre-reuse snapshot. The SDK read allowlist, unchanged journal
ownership checks and Worker trace still apply. `partial.json` and `ends.json`
under each reader directory record the interrupted prefix and cumulative
event counts. The fault is injected on the client before forwarding the
continuation. It does not simulate a service crash or a lost response.

[Focused run 53086401743](https://github.com/auenkr/temporal-rs/actions/runs/53086401743)
passed both cuts at `dfc475f50e5ab0114b2f3cc7c6964d8e49eb27c3`. All four
reads returned cumulative counts `[2, 3, 4, 6, 7, 9, 9]`. Page two was
interrupted after two events. Cancellation request event five appeared on
page four. Page seven was empty and exhausted the token. In both rollback
and lost-acknowledgement cases, both Frontends yielded three confirmed and
one unknown before restoration, then four confirmed and zero unknown. Six
remaining and one external stayed fixed. All fifteen histories agreed, with
no reader mutation or additional Worker dispatch. No runtime fix was needed.

## Cross-Frontend History continuations

`cross_frontend_history` defaults off and implies the paged and ambiguous
fixtures for both oversized cases. This mode uses three successive Frontend
processes with unchanged Worker, History and Matching PIDs. The initial Go
reader saves only the interrupted prefix and token for the original target.
The Rust reader obtains its own interrupted prefix and resumes Go's token.
A fresh Go Frontend then serves the remainder of Rust's read. Readers use
identical namespace, workflow ID, original run ID, filter and page size.
There is no fallback to an initial read or the newer run.

Each source directory holds the prefix and the assembled history for the
read it initiated. `issued.json` and `consumed.json` record a digest of the
opaque token and the latter identifies the destination. The synthetic client
passes each token in a temporary mode-0600 file and removes it on import.
Never infer cross-Frontend support by comparing independently issued tokens.
Validate the actual continuation, contiguous events and exhausted token
against the complete pre-reuse snapshot. These checks concern a closed run
with stable Go History and the same external fence. They do not cover an
active run, History replacement or token lifetime across upgrades.

[Run 53087934965](https://github.com/auenkr/temporal-rs/actions/runs/53087934965)
passed at `3e3b678106bb692d9af822d9692a4b47decfeffa`. For rollback and lost
acknowledgement, Rust consumed Go's token and Go consumed Rust's token.
All four reads resumed after event two and ended at `[2, 3, 4, 6, 7, 9, 9]`
with cancellation event five on page four. Each interrupted report kept one
unknown and three confirmed. Recovery yielded four confirmed, zero unknown,
six remaining and one external. All fifteen histories matched, including
the original and replacement as separate runs. The read allowlist and four
Worker dispatches held. No Rust compatibility change was warranted.

## Stable Rust History control

[Run 53088909254](https://github.com/auenkr/temporal-rs/actions/runs/53088909254)
passed all four jobs at `62715e9880001b98a8d621531c8225ba79432c0f`.
Each job ran Go → Rust and Rust → Go Frontend continuations. Rollback and
lost acknowledgement each ran on stable Rust History (`grgr`) and pinned
Go History (`gggr`). The launcher verified process executables and the
checker required unchanged History, Matching and Worker PIDs across swaps.
Matching stayed Go. The History service never changed within a job.

All eight continuations had page ends `[2, 3, 4, 6, 7, 9, 9]` and cancellation
event five. Both engines preserved three confirmed and one unknown until
restoration, then four confirmed and zero unknown. Six remaining and one
external were unchanged. Exact comparison used each job's own closed run
and pre-reuse snapshot because independent jobs have distinct run IDs and
timestamps. Both readers agreed on fifteen histories within each job.
The replacement earned no credit, and read-only reconciliation added no
Worker dispatch or mutating API call. No runtime change was needed.

For the manual workflow, `rust_history` defaults off. Enable it to select
Rust History and both token directions for the two oversized cases. For
the Go control enable only `cross_frontend_history`. Other scenarios keep
their original topology. The synthetic outage and external fence described
above still apply. This does not exercise History replacement mid-read.

## Graceful History replacement during continuation handoff

The manual `swap_history` input defaults off and selects the interrupted
cross-Frontend fixture for both oversized cuts. With `rust_history` off,
History starts on Go, moves to Rust and returns to Go. With `rust_history`
on, it starts on Rust, moves to Go and returns to Rust. Frontend always
runs Go → Rust → Go. This covers both History directions with each token
source. Leave `swap_history` off for stable History controls.

For each transition, the source reader exits with a nonempty pending cursor.
The launcher checks for that cursor before sending SIGTERM to History. The
pinned cluster helper waits for exit code zero and fails on timeout or forced
kill. The launcher verifies the old PID has disappeared from `/proc` before
calling `StartStoppedHistory`, which waits for membership removal before
starting the replacement. `go-takeover.json` and `rust-takeover.json` record
the replacement History with the original Frontend still present. Only then
does the launcher swap Frontend and resume. Three distinct PIDs per replaced
service, expected executables and stable Worker and Matching are required.
The same journal, databases, external fence and client read allowlist apply.
This covers sequential graceful replacement on a closed original run. It
does not cover overlapping owners, a crash or replacement during an RPC.

[Focused run 53090119817](https://github.com/auenkr/temporal-rs/actions/runs/53090119817)
passed four jobs at `56a23682c51ca9f9fef069d2470a2a96b0532fc9`. Both rollback
and lost acknowledgement exercised all four combinations of History and
Frontend direction. Eight clean prior exits were recorded before launch.
Every read resumed from event two with page ends `[2, 3, 4, 6, 7, 9, 9]`
and cancellation event five. Each prefix yielded three confirmed and one
unknown. Complete evidence restored four confirmed and zero unknown, with
six remaining and one external throughout. All fifteen histories matched
within each job, including the separately identified replacement run.
No mutating reader calls or additional Worker dispatches occurred. No Rust
change was needed. The temporary push trigger was removed after verification.

## Lost successful History response

The manual `lost_history_page` input defaults off. It implies graceful
History replacement and both Frontend handoffs on the oversized cuts.
Select `rust_history` to begin with Rust, or leave it off to begin with Go.
The journal cut and History response loss are independent faults. A lost
journal acknowledgement concerns page selection. The later read fault
concerns the original canceled target after workflow ID reuse.

The synthetic SDK interceptor invokes the real fourth History page RPC into
a private response object. Only a successful read sets the fault marker.
It writes the returned events, original run ID, input token digest and
presence of a further continuation to `lost.json` for offline comparison.
The application gets UNAVAILABLE and no page. Automatic retries are blocked
until the initiating reader exits. The replacement reader receives the
three-page prefix and its input continuation. It never loads the lost page
or its output token. This exercises loss after a successful RPC at the SDK
boundary, without a network partition or service patch.

The checker requires the lost page to contain the single cancellation
request. It matches the lost input digest to the exported and imported
token, the lost events to the corresponding original snapshot slice, and
the entire reconstructed history to that snapshot. Contiguous IDs, exact
page boundaries around the replay, token exhaustion and separate identities
for original and replacement prevent skipped or double-counted evidence.
The partial report uses only the prefix and stays unknown until recovery.

[Focused run 53091491821](https://github.com/auenkr/temporal-rs/actions/runs/53091491821)
passed four jobs at `738757d704854b469e8861d6c9c9b73f3a493121`. Both journal
cuts covered both History directions with both Frontend directions. Each
of eight lost responses contained events five and six, including the sole
cancellation request at five. All retries reproduced those events exactly,
with page ends `[2, 3, 4, 6, 7, 9, 9]`. Each interrupted report had three
confirmed and one unknown. Recovery had four confirmed and zero unknown.
Six remaining and one external stayed fixed. All fifteen histories matched
within each job. No replacement run earned credit, no reader mutation or
additional dispatch occurred, and no Rust parity fix was necessary.

## Running target growth and bounded final reads

The manual `growing_history` input defaults off and implies the lost-page
and graceful swap controls. Run with `rust_history` off and on for both
starting engines. Each direction gets an additional isolated `BatchTarget`
with its own queue outside the failed job's selection. The existing closed
original, reused ID, four dispatches and ambiguous controls remain intact.
Only dedicated setup and growth processes start workflows, run application
workers and request the external cancellation. The prefix, control and
resume processes use the read-only SDK allowlist. The external fence still
applies to the batch job.

1. Capture the four settled events of the exact running run. Request all
   events with page size one and no long poll. Save events one and two and
   the input token for page two. Withhold the successful response containing
   event three before SDK delivery.
2. The fixture writer cancels this run, waits for closure, then starts a new
   run with the same workflow ID. Replay the saved token on the original
   services. Replace History and then Frontend as above and replay that same
   token again. Both readers separately start new reads without tokens using
   the explicit original and replacement run IDs.
3. Compare each traversal against the exact event prefix of the fresh read.
   Never concatenate the fresh read with events already counted. The missing
   response, request digest, boundaries and fresh histories are recorded in
   `growing-go` and `growing-rust`, named for the issuing Frontend.

The [initial run](https://github.com/auenkr/temporal-rs/actions/runs/53092880889)
at `6764001e4` rejected the initial four-event snapshot assumption in all
four jobs. Pinned Go `6f1263af4e13f70502187053004d4680d582e043` refreshes
mutable state at persistence exhaustion. `fetchGapEvents` in
`go/service/history/api/getworkflowexecutionhistory/api.go` appends one full
page of later events. Go returned `[2, 3, 4, 6]`. Rust drained the entire
new range and returned `[2, 3, 4, 9]`. The boundary followed the History
implementation serving the final page, including after a swap.

Rust `append_latest_events` now limits that refresh to one full page when a
non-long-poll continuation issued on a running workflow observes closure.
The other paths still drain the new range. A token can be exhausted with
only a cancellation request at event five and a scheduled workflow task at
six. This evidence is **unknown** for terminal attribution. A fresh read of
the original run is required to see the final cancellation at event nine.
The fixture treats it as one external effect with zero batch credit. Never
substitute the current run for the original when making this fresh read.

[Verification run 53094034305](https://github.com/auenkr/temporal-rs/actions/runs/53094034305)
passed all four jobs at `1fd9c502bd4475802d49b1cb38e854f9ca507204`.
Both cuts and starting engines exercised eight handoffs. All eight source
controls and eight destination replays ended at `[2, 3, 4, 6]`. All fresh
original reads returned nine contiguous events with exactly one request.
Both readers agreed on the replacement and left it uncredited. The fifteen
closed-fixture histories per job also matched, with no reader writes or
redispatch. The run built the locked service and checked History formatting.
This tests a settled cancellation at page size one on PostgreSQL. It does
not establish a fixed event count for other page sizes or cover growth
racing the final read, still-running appends or long polling.
