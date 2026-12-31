# Closed workflow update recovery

Dispatch `history-state-backfill.yml` with `cancellation=update-closed`.
The active History service admits an update before the first worker poll.
Task completion 4, update acceptance 5, update completion 6 and workflow
completion 7 share a batch. The update can succeed or return an application
failure while the workflow itself completes successfully.

Pinned Go `6f1263af4e13f70502187053004d4680d582e043` keys acceptance by
protocol instance ID and replaces it with a completion pointer at event 6,
batch 4. The count stays one. The outcome lives in history, not in that
pointer. Validate the request and result IDs, sequencing and acceptance
links, rebuild the map before publication, and compare it on replay.

[Initial comparison](https://github.com/auenkr/temporal-rs/actions/runs/52921459077)
found that both Go receivers could poll after replication while Rust
returned namespace-not-active despite storing the correct pointer. Go's
`service/history/api/pollupdate/api.go` obtains a read lease. Rust now uses
the same local read path as DescribeMutableState for polling. Update
admission still requires the active namespace.

[Focused run 52922321786](https://github.com/auenkr/temporal-rs/actions/runs/52922321786)
at `29a6591a9` passed 27 Rust tests and all eight Go/Rust comparisons.
Two snapshot deliveries retained current ownership, exact history, branch,
pointer and outcome with one successful fetch. Unknown IDs returned
NotFound. Rust rejected corrupt counts, keys and pointers before publication,
changed pointers on replay, and standby update writes.

## Acceptance and completion in different tasks

Dispatch `history-state-backfill.yml` with `cancellation=update-split`.
The first task records acceptance 5 in batch 4 and schedules task 6. The
source database already holds one acceptance pointer before the next poll.
The worker starts task 7 without receiving the request again. Task completion
8, update completion 9 and workflow completion 10 share the second batch.
Pinned Go links completion to acceptance 5, but the stored completion pointer
is **event 9, batch 8**, not batch 4. Rust checks both task chains and the
original request identity before comparing the reconstructed update map.

[Focused run 52923472584](https://github.com/auenkr/temporal-rs/actions/runs/52923472584)
at `ad993658e` passed 27 Rust tests and all eight Go/Rust comparisons.
Standby polling returned the exact success or application failure after
both deliveries. Owner, branch and history were preserved with one fetch.
Rust rejected the stale acceptance batch before publication and on replay,
and kept writes active-only. Unknown update IDs returned NotFound.

## Accepted update interrupted by workflow completion

Dispatch `history-state-backfill.yml` with `cancellation=update-interrupted`.
Pinned Go keeps the acceptance pointer at event 5 when the workflow closes
in the accepting task (event 6, batch 4) or the next task (event 9, batch 8).
Neither history contains an update completion. Go's workflow update registry
aborts the accepted update when rebuilding a closed workflow. Polling reports
COMPLETED with the non-retryable Server failure `AcceptedUpdateCompletedWorkflow`.
Keep that synthesized outcome separate from the persisted acceptance.

[Focused run 52924887973](https://github.com/auenkr/temporal-rs/actions/runs/52924887973)
at `2c7485d8c` passed 27 Rust tests and all eight Go/Rust comparisons.
The source and standby agreed on the failure. Duplicate delivery preserved
ownership, branch, history and acceptance with one fetch. Rust rejected
fabricated completion pointers before publication and on replay. Standby
writes remained blocked and unknown IDs returned NotFound.

## Two updates with one interrupted by closure

Dispatch `history-state-backfill.yml` with `cancellation=update-mixed`.
The worker matches requests by protocol instance ID regardless of delivery
order. Batch 4 accepts two distinct IDs at events 5 and 6. Event 7 completes
the first with success or an application failure. Workflow completion 8
interrupts the second. Pinned Go retains count two and only replaces the
first pointer. Polling the second returns `AcceptedUpdateCompletedWorkflow`.
Rust matches the completion to an outstanding acceptance by event ID and
checks the full request metadata before comparing the rebuilt pointer map.

[Focused run 52926236048](https://github.com/auenkr/temporal-rs/actions/runs/52926236048)
at `f4f84d6c9` passed 27 Rust tests and all eight sender/receiver cases.
Active and standby polls matched per ID. Replay preserved history, owner,
branch and both pointers with one fetch. Rust rejected swapped pointers
before publication and on replay and kept standby writes blocked.

## Three and four updates with reverse-order completions

Dispatch `history-state-backfill.yml` with `cancellation=update-batch`.
Pinned Go accepts IDs at events 5 through 7 or 8 in batch 4. The third
request fails first, then the first succeeds. Their completion pointers
are respectively 8 and 9 for three IDs or 9 and 10 for four IDs. The
second and optional fourth keep acceptance pointers 6 and 8 and poll
as interrupted. Completion order cannot determine the owning ID.

Rust limits this single-task recovery path to four IDs. This is a scoped
recovery bound, not a Go service limit. For N IDs, the close event must
fall between 5 + N and 5 + 2N. Each completion consumes its acceptance
once and must match its
metadata. The full reconstructed map must match before publication.

[Focused run 52931866133](https://github.com/auenkr/temporal-rs/actions/runs/52931866133)
at `af3fc9491` passed 27 Rust tests and all eight Go/Rust comparisons.
Both deliveries preserved per-ID polling, pointers, ownership, history and
branch with one successful fetch. Rust rejected a fifth entry before fetch,
swapped completions before publication and on replay, and standby writes.

## Multiple acceptances followed by a second workflow task

Dispatch `history-state-backfill.yml` with `cancellation=update-batch-split`.
All N acceptances persist in batch 4 before the worker polls again. The
next task is scheduled at 5 + N, started at 6 + N and completed at 7 + N.
Neither sender redelivers the accepted requests. The third ID fails before
the first succeeds. Pinned Go stores completion events 11 and 12 in batch
10 for three IDs, or 12 and 13 in batch 11 for four. The second and optional
fourth ID keep acceptance events 6 and 8 and poll as interrupted.

The split path permits at most four IDs and one additional task. Its close
range overlaps the single-task range. Validate the schedule, start and
completion links and consume the first batch's acceptances by ID when
checking the final responses. Close event number alone cannot select a path.

[Focused run 52933562266](https://github.com/auenkr/temporal-rs/actions/runs/52933562266)
at `b7da341ad` passed 27 Rust tests and all eight Go/Rust comparisons.
Each poll matched the expected ID and outcome. Duplicate delivery preserved
the owner, branch, full history and pointer map with one successful fetch.
Rust rejected stale batch 4 pointers before publication, swapped completions
before publication and on replay, a fifth ID before fetch and standby writes.

## Acceptances distributed across two tasks

Dispatch `history-state-backfill.yml` with `cancellation=update-distributed`.
Pinned Go's update registry sequences each message at the task's started
event ID minus one. The first task accepts one or two requests, then the
source admits two more before the next poll. Only those new requests arrive.

| IDs | Acceptance events by task | Sequencing IDs | Failure then success | Completion batch |
| --- | --- | --- | --- | --- |
| 3 | 5 then 9, 10 | 2 then 6 | 11, 12 | 8 |
| 4 | 5, 6 then 10, 11 | 2 then 7 | 12, 13 | 9 |

The third ID fails and the first succeeds. Interrupted IDs retain their own
acceptance pointers even when both polls return identical failures. Derive
the second task's position from the first batch's acceptance count. The
total count bounds the close range and stays capped at four over two tasks.

[Focused run 52934493497](https://github.com/auenkr/temporal-rs/actions/runs/52934493497)
at `6b8f99619` passed 27 Rust tests and all eight Go/Rust comparisons.
Per-ID polling, owner, history, branch and pointers survived duplicate
delivery with one successful fetch. Rust rejected swapped acceptances across
tasks, stale completion batches and swapped completions. Replay rejected
changed completion pointers and standby writes remained blocked.

## Completions distributed across two tasks

Dispatch `history-state-backfill.yml` with `cancellation=update-completions`.
The first task accepts all IDs and completes the third with an application
failure. Both senders persist that completion before the second poll. The
second task completes the first ID successfully and closes the workflow.
Pinned Go retains a separate event and batch pointer for each completion.

| IDs | Failure event / batch | Success event / batch | Interrupted acceptance events |
| --- | --- | --- | --- |
| 3 | 8 / 4 | 12 / 11 | 6 |
| 4 | 9 / 4 | 13 / 12 | 6, 8 |

Count both acceptances and completions when locating the second task.
Validate both batches in history order against one set of pending acceptance
IDs. A completion consumes its matching acceptance exactly once. The bound
remains four distinct IDs, two tasks and at most two update events per ID.

[Focused run 52935671812](https://github.com/auenkr/temporal-rs/actions/runs/52935671812)
at `91305f471` passed 27 Rust tests and all eight Go/Rust comparisons.
Active and standby polls matched per ID. Duplicate delivery preserved
ownership, branch, history and pointers with one successful fetch. Rust
rejected incorrect batch references in both directions, swapped completion
pointers before publication and on replay, a fifth ID and standby writes.

## Continue-As-New with updates on the original run

Dispatch `history-state-backfill.yml` with `cancellation=update-chain`.
Pinned Go's `respondworkflowtaskcompleted` aborts unfinished accepted
updates on closure even when the workflow continues. The poll API looks
up the requested run's registry. The original run accepts three IDs at
events 5–7, fails the third at 8, succeeds the first at 9 and continues at
10. The second keeps acceptance 6 and returns the interrupted failure.
The successor receives no update messages and completes with an empty
update map. Explicit successor polls for all three IDs return NotFound.

[Focused run 52937606772](https://github.com/auenkr/temporal-rs/actions/runs/52937606772)
at `5df859f97` passed 27 Rust tests and eight Go/Rust comparisons across
both delivery orders. Each run required one successful fetch. Duplicate
delivery and late predecessor replay preserved both histories, the original
pointer map and successor ownership. Rust rejected forged successor links
and swapped completion pointers before publication and on replay.

The original run uses bypass-current creation. Validate its closing event
against the successor UUID and task completion. If the successor already
exists, verify its first run, continuation source and workflow initiator.
The existing predecessor check covers the opposite delivery order.

## Direct Continue-As-New successor with independent updates

Dispatch `history-state-backfill.yml` with `cancellation=update-successor`.
The original run's interrupted ID retains acceptance 6. The successor
admits that same ID with a new request, accepts it at 5 and succeeds at
7 in batch 4. A successor-only ID retains acceptance 6 and polls as
interrupted. Explicit polls for IDs unique to the other run return NotFound.

[Initial comparison](https://github.com/auenkr/temporal-rs/actions/runs/52939009055)
passed on Go receivers. Rust failed at the second history batch. Pinned
Go's workflow task state machine flushes the schedule and start together
when committing a speculative task. For a delayed direct successor, Rust
now validates schedule 2 and start 3 in sequence and keeps their shared
batch intact. The successor must be a completed workflow-initiated run
whose predecessor is the first run. The four-ID limit applies per run.

[Focused run 52941484471](https://github.com/auenkr/temporal-rs/actions/runs/52941484471)
at `d8b13864d` passed 27 Rust tests and eight Go/Rust comparisons in
both delivery orders. Active and standby outcomes agreed. Duplicate
delivery and late predecessor replay preserved both histories, pointer
maps and successor ownership. Rust rejected a copied predecessor pointer
and forged first-run identity before publication and on replay.

## Three-run Continue-As-New chains

Dispatch `history-state-backfill.yml` with `cancellation=update-three-runs`.
Number the runs 0 (original), 1 (middle) and 2 (terminal). Pinned Go scopes
the same update ID separately to each run. It retains acceptance 6 on run
0, succeeds at event 7 in batch 4 on run 1 and fails at event 6 in batch
4 on run 2. Only run 2 takes current ownership.

When run 2 arrives before run 1, Rust reads the missing middle history
from the source without installing it. The proof requires a stable single
version, a matching history tree, contiguous events, a workflow-initiated
start from run 0 and a continuation to run 2. The read is limited to 16
events and 17 pages including a possible empty last page. If the middle
is already stored, validate its start and persisted successor locally.
The existing four-ID and two-task bounds apply separately to each snapshot.
Terminal-first recovery requires access to the middle history or redelivery
after the middle run arrives locally.

[Focused run 52943597658](https://github.com/auenkr/temporal-rs/actions/runs/52943597658)
at `67ddbfeeb` passed 27 Rust tests and 12 Go/Rust comparisons. Delivery
orders 012, 120 and 210 were followed by replay 102. Each step checked all
stored histories, per-ID pointers, poll results and current ownership.
Replays did not refetch history. Rust rejected cross-run pointers and a
forged middle start before publishing the terminal-first fixture.

## Terminal-first recovery during a middle-history outage

Dispatch `history-state-backfill.yml` with `cancellation=update-deferred`.
Pinned Go fetches only the incoming run and installs the terminal snapshot
immediately. Rust also checks the missing middle link before publication.
The initial RPC status differs during an outage. A NotFound from that
specific remote read becomes retryable Unavailable. A transport Unavailable
on a later page propagates unchanged. Malformed ancestry still fails validation.

[Focused run 52945017908](https://github.com/auenkr/temporal-rs/actions/runs/52945017908)
at `b4f0feaeb` passed 27 Rust tests and eight Go/Rust comparisons. Each
Rust receiver encountered the injected failure once. Go receivers made
zero proof reads. SQL and History reads showed no partial execution, owner,
tree or node on Rust after deferral.

- `update-three-runs-retry` hides the first proof page, restores access
  and delivers 210. Rust checks the complete source history on redelivery.
- `update-three-runs-local` fails a subsequent proof page and delivers 120.
  The bounded middle snapshot arrives while the open-ended read remains
  blocked. Rust checks the stored predecessor on terminal redelivery.

Both paths converged on the same per-run outcomes and terminal owner.
Replay 102 preserved SQL row identities and fetched no additional history.
The direct RPC fixture explicitly redelivers the snapshot. It does not
exercise automatic queue retry scheduling or persist a deferred snapshot.

## Automatic LOW queue retry and receiver restart

Dispatch `history-state-backfill.yml` with `cancellation=update-queue`.
The isolated fixture uses a pinned Go sender and compares Go and Rust
standby History. With no persisted reader, Go's `catchupBeginWatermark`
starts at the current queue end. [The first setup](https://github.com/auenkr/temporal-rs/actions/runs/52946449015)
generated the task too early. Open both tiered lanes before generating
one forced terminal snapshot. Advance HIGH past ordinary history while
leaving LOW at the snapshot task. Release the standby stream once. The
fixture never calls ReplicateWorkflowState or resends the task itself.

[Focused run 52947594527](https://github.com/auenkr/temporal-rs/actions/runs/52947594527)
at `7e93a9e0c` passed 27 Rust tests and both receiver comparisons.
For task 1048659 the initial overall, HIGH and LOW positions were 1048659,
1048660 and 1048659. Rust received the same task on two streams while
the middle history returned NotFound. No execution, owner or history rows
appeared and the durable checkpoint stayed at the task. Restoring source
access alone let the third stream commit and acknowledge it. The existing
receiver reconnect loop sufficed. No production retry change was needed.

**Remaining Go divergence.** Go skips the middle proof read and committed
on delivery one. Rust requires that proof and leaves LOW pending during
the outage. An indefinitely missing middle can therefore delay Rust
progress. Both receivers retained the terminal owner, exact history,
update pointer and failure after restarting standby History. A fresh
stream acknowledged past the task without another delivery, history
fetch or change to SQL row identities. Restart was after durable progress.
Rust senders were outside this comparison.

## Receiver restart while LOW is pending

Dispatch `history-state-backfill.yml` with `cancellation=update-queue-outage`.
[Focused run 52948720277](https://github.com/auenkr/temporal-rs/actions/runs/52948720277)
at `ef96863ad` passed 27 Rust tests and both receivers with pinned Go as
sender. The fixture generated one LOW task and never manually redelivered it.

Rust failed the middle-history read twice on task 1048659. The fixture
stopped standby History with SIGTERM and restarted the same binary while
the outage remained active. The replacement received the same task on
stream 3 and failed the read again. The durable checkpoint stayed at
1048659 with no acknowledgment past it, no execution or history rows and
zero committed publications. Restoring source access alone allowed stream
4 to commit and advance the checkpoint. A second restart acknowledged
progress on stream 5 without another delivery or history fetch.

Go skipped the middle proof and committed on stream 1, so it had no
pending retry to restart. Its post-commit restart acknowledged on stream 2.
For both receivers, workflow-filtered PostgreSQL triggers counted exactly
one committed terminal execution insert and one owner insert. Row identities,
history and the terminal update result survived the post-commit restart.
This covers orderly process replacement. Production ancestry and retry
behavior are unchanged.

## Hard crash during the middle-history read

Dispatch `history-state-backfill.yml` with `cancellation=update-queue-crash`.
[Focused run 52949805236](https://github.com/auenkr/temporal-rs/actions/runs/52949805236)
at `5a6c86131` passed 27 Rust tests and both receiver comparisons with
pinned Go as sender. The relay held the second middle-history request open.
The fixture confirmed SIGKILL and request cancellation, then checked the
durable checkpoint and empty standby tables while Rust History was offline.

The replacement retried LOW task 1048659 on stream 3 while the outage
remained active. The checkpoint still held at 1048659 with zero publications.
Restoring history alone let stream 4 commit and acknowledge the task.
After another SIGKILL, stream 5 acknowledged past it without another
delivery, history fetch or SQL rewrite. No manual redelivery was used.

Go bypassed the proof read and committed on stream 1. It had no pending
read to interrupt. Its post-commit SIGKILL and restart passed on stream 2.
Both receivers retained the terminal history, owner and update failure.
The insert audit recorded one execution and one owner for the terminal
run with a single PostgreSQL transaction ID. Sender crashes and a crash
between commit and acknowledgment remain outside this test.

## Remaining recovery priorities

1. These comparisons use explicit run IDs. Omitted-run lookup, chains
   beyond three runs, retry chains and cron remain unverified.
2. Reset admissions, callbacks and Nexus context. Go can omit the accepted
   request after an admission event. Require that durable evidence before
   accepting a missing request or restoring callback state.
3. Other guarded snapshot families include pending external cancellation
   requests, multiple or nested children and mixed pending work with updates.
   Keep buffered events, forks and transition-based recovery separate from
   this standalone single-branch case.
