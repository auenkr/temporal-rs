# Planned cancellation handoff across multiple completed pages

The opt-in `temporal-worker` example `planned_handoff` is a supervisor
check for a dedicated, fenced cancellation job. The server never invokes it.
`worker-planned-handoff.yml` runs it between the source process reap and
replacement startup. The existing manual [crash controls](worker-mixed-journal.md)
and all server defaults remain unchanged.

## Trust and scope

The operator must control all pollers, exclude other dispatchers, prevent
new runs or membership changes, and resolve any in-flight RPCs before
approval. Use a private journal database and trusted local observations.
A PID in JSON does not enforce a fence. The launcher starts a single system
Worker in an isolated cluster and reaps it before opening the check. The SDK
captures one fixed `WorkflowId IN` selection, two excluded controls, the
first and post-stop pending activity, public running counts, individual
histories, an unfiltered-by-status membership scan and an open scan starting
at the real saved cursor. The adapter supplies those observations on stdin.
The operator needs access to the routed History endpoint (`HISTORY_ADDRESS`)
and journal database (`TEMPORAL_WORKER_BATCH_JOURNAL_URL`). This example
assumes a trusted isolated network and one History instance.

The original runs used 0.55 requested operations per second with one processor and a two-row
cap. A 2.5 second heartbeat can land between operations two and three.
Stock Go cannot be instructed to pause at a page, consume Rust intents,
or acknowledge a drain. Rate limiting creates an opportunity to stop.
The supervisor rejects a missed window. SIGKILL and reap prevent further
submissions by that process but cannot revoke an RPC already sent to another
service. This experiment cannot guarantee safety after arbitrary crashes,
with competing pollers, changing queries or delayed external writers.

The initial check requires a completed prefix on attempt one. It compares the durable
History heartbeat and owner against both observations, validates the exact
partition of selected runs and checks persisted deterministic cancellation
request IDs for the completed set and absence of requests for the rest.
Rust sources also require the journal page boundary and confirmed intents.
For an initial Go source, an empty journal is required. The operator transaction
stores only the actual next SDK page and its tokens for Rust attempt two.
No intent or count is synthesized. The Worker still rejects missing first
pages under its normal journal rules. On timeout or uncertain commit keep
pollers stopped and reconcile the journal before any further action.

## Initial single-cutover evidence

[Run 53065297608 at ce5807366](https://github.com/auenkr/temporal-rs/actions/runs/53065297608)
used stock Go 6f1263af4e13f70502187053004d4680d582e043 and the real Rust
server with `worker-batch`. Both directions passed. Public running counts
were 2/11 with zero failures and the stopped ledger contained those two
runs. Attempt two completed the other nine. Public completion was 11/11
with zero failures. Each selected history had one cancellation. Both
controls stayed open until SDK cleanup. Each SQL check verified 14
executions, current rows, histories and visibility rows, 11 canceled and
three completed. Go to Rust consumed the sealed page with nine confirmed
Rust intents. Rust to Go retained just the two confirmed source intents.

Before authorization, both jobs rejected duplicate membership, a missing
reap and conflicting progress. The Go-source test also supplied a false
cursor consistently across observations and saw durable History reject it.
The Rust-source test temporarily cleared confirmation in the isolated
journal and verified refusal before restoring the two confirmed records.
The launcher bounds the guard subprocess at eight seconds. A separate
post-run lock contention test in each job forced the four-second Rust
timeout against a seven-second SQL lock, with a six-second shell watchdog.
[The initial run](https://github.com/auenkr/temporal-rs/actions/runs/53064420614)
passed the scheduled SDK checks but contacted the stopped History service
before the timeout probe reached the database. The check now acquires the
journal lock first. The table locks cover the journal schema's three tables
and can delay unrelated writers. Use a dedicated database for this check.

## Repeated handoffs in one batch

[Run 53066401990 at deaa71c08](https://github.com/auenkr/temporal-rs/actions/runs/53066401990)
passed both repeated sequences with the same pinned Go server. The earlier manual
workflow used `repeated_handoff.py`. Each direction has a private
namespace, a single batch run and three sequential Worker processes. At each
cut the launcher verifies the source child was killed and reaped, the SDK
reads all thirteen target and exclusion histories, and the supervisor checks
the durable activity and cancellation IDs before starting the next process.

* [Rust → Go → Rust](https://github.com/auenkr/temporal-rs/actions/runs/53066401990/job/164323345707)
  recorded two Rust intents before Go processed the next two. The returning
  Rust Worker consumed the verified continuation at page index two. The
  final journal covered exactly the nine Rust-owned targets.
* [Go → Rust → Go](https://github.com/auenkr/temporal-rs/actions/runs/53066401990/job/164323345994)
  sealed the continuation after two Go cancellations. Rust replayed the
  sealed selection and confirmed exactly two additional targets. The last
  Go process consumed the second heartbeat and completed seven targets.

Both public running snapshots matched the outage ledgers at 2/11 and 4/11
with zero failures. Both third attempts reported 11/11. The SDK verified
one cancellation per selected run and neither exclusion was canceled.
Each SQL check verified 14 executions, current rows, histories and visibility
rows with 11 canceled and three completed after cleanup.

The second plan embeds the trusted first plan as `previous`. Its outgoing
cursor must match the next durable incoming cursor. Its listed continuation
must account for the exact additional completed runs. The guard checks the
journal cursor chain, including prefetched pages. It reuses matching saved
pages and inserts a missing next selection only on a verified Go handoff.
Both jobs refused the first cursor substituted into all second observations,
duplicate membership, missing process evidence and inconsistent progress.
The Rust-source check at each applicable cut also refused unconfirmed
intents. Both later plans hit the four-second timeout under lock contention.

That run covered two consecutive cuts with one full page per attempt, under the
same external fencing assumptions above. A third cut,
concurrent pollers and arbitrary crash recovery remain outside this check.
The supervisor retains the first plan in its trusted workspace. It must keep
the source fenced if any guard or process deadline fails.

## Multiple completed pages between observations

[Run 53067595646 at 6cc275a93](https://github.com/auenkr/temporal-rs/actions/runs/53067595646)
passed both sequences against the same pinned Go. The manual workflow now
uses `multipage_handoff.py` with 1.34 operations per second and a two-row
page cap. The SDK waits for four additional visible cancellations before
reading the pending activity. It consumes no heartbeat for pages one or
three. Both jobs observed page two at 4/11, page four at 8/11, zero failures
and exact agreement between persisted progress, public running counts and
all outage histories. Attempt three processed the last three targets.

* [Rust → Go → Rust](https://github.com/auenkr/temporal-rs/actions/runs/53067595646/job/164327282472)
  confirmed four Rust-owned targets, four Go-owned targets and three more
  Rust-owned targets. Rust replayed the verified continuation at index four.
* [Go → Rust → Go](https://github.com/auenkr/temporal-rs/actions/runs/53067595646/job/164327282902)
  confirmed four Go-owned targets, four Rust-owned targets and three more
  Go-owned targets. Rust consumed the sealed continuation at index two.

Each job reported 11/11 and verified one cancellation per selected run,
two untouched exclusions and SQL totals of 14 executions, current rows,
histories and visibility rows, with 11 canceled and three completed.

The trusted plan now requires `layout`, the complete ordered preflight
pages, and `scan`, every remaining SDK page from the durable cursor to
exhaustion. Older plans missing these fields fail closed. The guard verifies
each page's exact run set, the completed prefix and the remaining partition.
For the second stop it checks that the preceding scan contains every skipped
page, ends the advanced prefix at the new durable cursor and has the same
remaining suffix as the new scan. It checks available Rust journal pages
against these observations and verifies persisted cancellation IDs across
both implementations. Stock Go supplies no intermediate journal. The first
Go stop relies on fixed preflight membership, exact durable effects and a
complete verified suffix. It cannot establish an unobserved heartbeat time.

The negative probes refused missing layout and prior scan pages, a broken
intermediate link, stale earlier cursor, duplicate membership, absent reap,
conflicting visible count and unconfirmed Rust intents. Both later plans
hit the four-second timeout under lock contention. Keep the original
process fence and stable selection throughout. This covers two planned
cutovers and does not authorize an arbitrary crash or a third cut.

## Membership changes after preflight

The guard now requires `snapshot` in every plan, including the retained
previous plan. The trusted SDK scans the original query from the beginning
without an open-status filter and supplies workflow ID, run ID and status.
Rust rejects missing, additional or duplicate pairs and requires exactly
the requested runs to be canceled and all other selected runs to be running.
This check precedes journal admission. A scan from the saved cursor alone
can miss a newer run of an already canceled workflow. A matching count or
unchanged suffix cannot establish stable membership.

`membership_change.py` runs the changes after the first system Worker has
been killed and reaped. The SDK application Worker stays active. The same
Rust operator check gates both sources. Stock Go has no built-in guard.
The launcher requires the specific refusal reason and exits before starting
any replacement. The SDK captures histories again after refusal. The batch
is deliberately left incomplete in the disposable cluster. Operators must
still prevent changes after the snapshot and resolve in-flight dispatches.
The two scans and History reads do not constitute an atomic visibility lock.

The [Go stable control](https://github.com/auenkr/temporal-rs/actions/runs/53068761154/job/164331068429)
and [Rust stable control](https://github.com/auenkr/temporal-rs/actions/runs/53068761154/job/164331068454)
passed the full two-cut sequence with 4/11 and 8/11 checkpoints, 11/11
terminal counts and both exclusions. The changed arms initially exposed a
five-value expectation for six checkpoint fields and a Go nil slice on an
empty terminal page after independent completion. The adapter now represents
that empty page as an empty list and the checker includes the total estimate.

[Focused run 53069682854](https://github.com/auenkr/temporal-rs/actions/runs/53069682854)
passed all four changed cases. Both sources had four saved and four visible
cancellations at page two. Independently signaling target 1 to finish left
11 query rows and six pending in the suffix. The guard refused the changed
status. Starting a fresh run of canceled target 11 left 12 query rows and
seven pending in the suffix, identical to the stable suffix. The guard
refused the unexpected run. All four jobs verified zero replacements,
exactly four original cancellation histories before and after refusal, two
untouched exclusions and no dispatch to the new run. Go sources left the
journal empty. Rust sources retained four confirmed intents without replay.

## Same open workflow IDs with a different run

The `replace` case reaps the first source at page two and captures the
original full query and its cursor suffix. The SDK then signals the still
pending target 1 to complete independently, awaits its result, and starts a
new run under the same workflow ID. It scans both queries from the beginning
again. The old cursor suffix and the fresh open query each contain seven
matching workflow IDs, including target 1. Exactly one workflow/run pair
changes. The full query includes closed executions, so its row count rises
from 11 to 12. Only the open membership count is unchanged.

Two probes address different observations. Substituting the fresh open set
while retaining the original page evidence isolates the run-ID comparison.
Replaying the complete, internally consistent earlier observations models a
stale visibility read. The guard now checks the persisted execution status
of each exact remaining run via History. A completed run with an empty
cancellation request ID must still be refused. Missing History state or an
RPC error also stops admission. The fixture controls the age of observations
and does not measure natural visibility index delay.

The full scan, cursor scan and per-run History reads happen at different
times. Another actor can close or replace a run after its History read, or
introduce a new matching run outside the checked set while visibility lags.
The journal lock protects only the journal. Worker process fencing prevents
new submissions by the reaped process but cannot serialize other clients or
revoke requests already sent. Maintain an external admission fence through
replacement startup and leave the replacement stopped on uncertain evidence.

[Focused run 53070698769 at 0b0ab13de](https://github.com/auenkr/temporal-rs/actions/runs/53070698769)
passed both source implementations and both stable controls. The changed
cases each refused `page membership mismatch` and `remaining run no longer
running` before replacement. Both had four saved and four visible successes,
zero replacements and no further cancellation events. The new run and two
exclusions stayed open. The stable controls passed 4/11 and 8/11 checkpoints,
11/11 on attempt three, and SQL checks for 11 canceled and three completed.

## Delayed indexing and independent admission control

The `lag-*` cases use PostgreSQL's transaction-scoped `SHARE` table lock on
`executions_visibility` in the private Actions visibility database. This
fixture delays the real index writer while allowing normal visibility reads.
It neither changes Temporal rows nor patches either server. The launcher
reaps the source before acquiring the lock, waits for the database to confirm
acquisition, then releases the SDK to start the change. Lock acquisition,
idle transaction and subprocess limits are two, fifteen and eighteen seconds.
The stable case takes the same lock at both stops without changing membership.

For changed membership the SDK confirms the new execution is running via
Describe before collecting the stopped observations. The launcher requires
an actual blocked database session behind its lock before rollback. The SDK
then polls for twelve indexed query rows and checks both full and open
membership from the beginning. The reported commit marker is the SDK's
post-Describe host timestamp. The release marker follows rollback and the
catch-up marker is the first successful count poll. These measurements
include client and scheduling overhead and describe the imposed test delay.

`admission_fenced` is a trusted operator assertion, defaulting to false on
missing input. Both receipts must carry it for a repeated cutover. The
private stable supervisor owns the only admitting SDK client. The changing
fixtures explicitly lack this guarantee. The guard checks admission after
reading the selected runs and durable job, before committing any continuation.
A real supervisor must exclude starts, restarts, retries, continue-as-new
and other changes that can admit matching runs or replace selected ones,
resolve in-flight changes, and maintain that control from the trusted plan
through replacement startup. It must also retain exclusive Worker control.
A JSON field cannot enforce those conditions. If the deployment cannot
establish or retain them, leave the replacement stopped. Waiting for a fixed
interval or repeating an identical scan cannot prove every write was indexed.

[Focused run 53072004796 at 299301bad](https://github.com/auenkr/temporal-rs/actions/runs/53072004796)
passed all six jobs. Both stable controls completed 11/11 on attempt three
with two exclusions and SQL totals of 11 canceled and three completed.

| Source and change | Blocked sessions | Describe to release (ms) | Release to count 12 (ms) |
| --- | ---: | ---: | ---: |
| Go same-ID replacement | 3 | 3704 | 23 |
| Rust same-ID replacement | 3 | 3709 | 15 |
| Go new matching ID | 2 | 3753 | 50 |
| Rust new matching ID | 2 | 3672 | 35 |

All changed cases still saw 11 full-query rows and seven remaining runs
while blocked. Both same-ID replacements failed on the original run's
persisted closure. In both new-ID cases the query included target 12 from
the beginning, but it started only after the source was reaped. All eleven
original run checks and the durable batch checkpoint passed. The independent
admission requirement alone refused the handoff. After release the new ID
appeared as an eighth open run. All four cases retained exactly four
cancellations, zero replacements and both exclusions. No new run was
canceled. These observations provide no atomic snapshot guarantee.

## Go-source lag-replace checkpoint follow-up

The [original miss](https://github.com/auenkr/temporal-rs/actions/runs/53075812815/job/164353811680)
recorded page two with four saved and four visible in `partial.json`. After
reap the running batch still reported four successes but five cancellations
were visible. The outer SDK poll retried the irreversible step until its
next count check timed out, obscuring the original disagreement. The evidence
cannot distinguish an already submitted RPC from a fifth submission before
process exit.

Only the disposable `gggg` / `lag-replace` SDK request now asks for 0.085
operations per second instead of 1.34. With one processor the nominal gap
between operations grows from 0.75 to 11.76 seconds, leaving time for the
periodic heartbeat, indexing and process stop. The fourth operation costs
roughly 33 extra seconds to reach. The SDK cancels the outer observation
poll when it requests the kill. Nested waits and service calls retain their
original context. A failed stop or fence check now ends that trial with its
original error. No membership mutation is retried by the outer loop.

[Focused run 53078414613](https://github.com/auenkr/temporal-rs/actions/runs/53078414613)
at `4759350f98cc492446f3b7127553b49bcf32bdde` passed **5/5 independent jobs
on attempt one**. The temporary matrix repeated the planned handoff workflow
with `go-source`, `lag-replace`, `batch-journal` and `ecs-loopback-eval`
for both the Rust server and supervisor example. Go remained pinned at
`6f1263af4e13f70502187053004d4680d582e043`. Every trial verified attempt one,
page two, 4 saved, 4 visible, 0 errors, 11 selected, 7 remaining, 2 exclusions,
confirmed source reap and zero replacement Workers. Three visibility writers
blocked in each trial. The guard refused the closed original run despite stale
visibility. After release the index showed 12 rows within 43–64 ms.

This is a paced refusal test. Stock Go has no atomic pause at page completion.
Scheduling stalls, delayed visibility or in-flight requests can still miss the
window. Keep the exact checks and external fence. For integration take the
final net diff above `15377347e`, excluding the temporary repeat workflow.
The retained manual workflow and runtime defaults are unchanged.
