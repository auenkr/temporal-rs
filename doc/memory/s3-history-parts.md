# S3 history blob handoff

At 84a657bb9 Rust had an S3 history reader but the archive writer resolved
only filestore. History now passes the namespace name into the blob header.
The configured S3 path writes numbered JSON HistoryBlob objects under
`<path>/<namespace ID>/history/<workflow ID>/<run ID>/<version>/<index>`.
Like pinned Go 6f1263af4 it accumulates whole history batches until their
estimated protobuf JSON size reaches 2 MiB. A final short blob carries
IsLast. Each part is an independent object, not an AWS multipart upload.

[History archival cross-read 53046735847](https://github.com/auenkr/temporal-rs/actions/runs/53046735847)
passed at 30a3768c6. Go uses the real history iterator with a mock persistence
reader. Rust uses in-memory SQLite with one batch per persistence page.
The loopback fixture supplies five batches grouped 2, 2, 1 and rejects the
first PUT for index 1. Go then Rust, and Rust then Go, both issued exactly
0, 1 (failed), 1, 2. The server rejects duplicate uploads of committed parts.
Go compared each complete header and body against its own iterator. Each
reader used the other's cursor after part 0 to retrieve events 3 through 5
with no remaining token. Reads supplied the close version explicitly.

## Exact JSON size boundaries and safe resume

[Run 53047743601](https://github.com/auenkr/temporal-rs/actions/runs/53047743601)
used pinned Go's NewJSONSizeEstimator to size marker batches at 2 MiB
minus one byte, exactly 2 MiB, plus one byte, and 4 MiB. The first needs
a small following batch to cross the target. The others each stand alone.
A short terminal batch gives a layout of 2, 1, 1, 1, 1. Both writer orders
attempted PUTs 0, 1, 2, 3, 4 (injected failure), 4 (retry). Go compared
all headers and bodies with its iterator and both readers checked the tail.

[Run 53048451765](https://github.com/auenkr/temporal-rs/actions/runs/53048451765)
reproduced a lost event by seeding part 0 with Go's iterator target reduced
by one byte. This deliberately models a size-estimate difference. The
ordinary pinned Go and Rust encoders agreed for the measured examples.
Previously Rust skipped the key but advanced by two batches when the
stored part contained only one.

[Run 53048908316](https://github.com/auenkr/temporal-rs/actions/runs/53048908316)
passed at e344597ba. Rust now follows each successful HEAD with GET and
checks the decoded header and body against the corresponding source
batches. A conflicting event stops the retry without another PUT. A valid
shorter part advances by its actual batch count. This adds read traffic
and requires object read access. Rust still loads source history in memory.
No checkpoint work was included. The shifted case exercises Rust resuming
Go, since pinned Go's existing-key logic remains unchanged. No live S3
bucket or concurrent mutation was tested.

## Persisted S3 iterator handoff

`HistoryProvider::archive_with_progress` accepts an optional `HistoryProgress`
scoped by the caller to a single upload, like Go's `ArchiveFeatureCatalog`.
The existing `archive` call supplies no manager. The fixture persists JSON
in temporary files between processes. Production heartbeat transport and
persistence remain the caller's responsibility. No extra S3 key is created.

`BatchIdx` is the next zero-based object index. `IteratorState` is standard
padded base64 of JSON containing `NextEventID` and `FinishedIteration`.
Go sets the terminal event cursor to zero. This differs from the reader's
pagination token. The fixture checks byte equality at interruption, then
uses the Go iterator to resume Rust and checks that Go reads no source
pages after completion.

A checkpoint has no source identity or content hash. Rust loads the full
source once per attempt and directly GETs the indicated prefix, checking
all headers and batches. It resumes HEAD checks beyond that prefix. A
missing key resets the hint and goes through normal part construction.
Malformed state falls back to ordinary discovery. A stale four-part hint
on a single short part causes GETs for 0 and 1, then reconstruction from
the actual first boundary. Changing TaskId in the first part still fails
before another PUT. This safety check is specific to the Rust writer.

| Layout | Rust source batches on retry | Rust prefix GETs | Rust remaining HEADs | Go retry MinEventID calls including EOF |
| --- | ---: | ---: | ---: | --- |
| 2,2,1 | 5 | 1 | 2 | 3,5,6 |
| 2,1,1,1,1 | 6 | 4 | 1 | 6,7 |

The Go mock returns the remaining suffix for each successful call, so it
can return the same batch more than once. Rust saves one or four HEADs
respectively and saves no source reads. A completed Rust retry checks all
three or five objects again with GET and zero HEADs. No live storage,
concurrent mutation, or real activity heartbeat service was exercised.

[Focused run 53051825457](https://github.com/auenkr/temporal-rs/actions/runs/53051825457)
passed at 771d52f42 with both handoff directions and completed retries.

## Activity heartbeat recovery across worker replacement

[Focused run 53053921859](https://github.com/auenkr/temporal-rs/actions/runs/53053921859)
passed at 48e431565. `temporal_worker::archival::ArchiveHeartbeat(&ctx)`
implements `HistoryProgress` for one upload per remote activity. Pass it
as `Some(&progress)` to `archive_with_progress`. It reads the first
`json/plain` payload and passes the serialized bytes directly to the
worker heartbeat channel. Delivery is asynchronous and may be throttled.
Go uses `archiver.GetHeartbeatArchiveOption()` in the corresponding activity.

The missing production dependency is a scheduled remote archival activity
with its own activity task token, retry policy, heartbeat timeout and a
registered handler supplied with the archive request and execution manager.
Pinned Go `service/history/archival/archiver.go` calls Archive directly
without a heartbeat option, and Rust `ArchivePlan::write` in
`temporal-history/src/engine/delete/archival.rs` calls `HistoryProvider::archive`
from History without an ActivityContext. Neither default path gets heartbeat
persistence. A local activity has no heartbeat sender. The example registers
only the eval activity and leaves all production queues and defaults alone.

`evals/s3heartbeat` starts an ephemeral pinned Go Temporal server with a
random namespace, a separate workflow driver queue and one activity queue
per direction. The source is a Go mock or Rust in-memory SQLite. S3 runs
on loopback. The driver observes the exact server heartbeat (BatchIdx 1,
NextEventID 2, unfinished) and a committed PUT 1 with its response held.
It kills and reaps the first process before starting the replacement.
No shared poller or checkpoint file participates. The second attempt gets
the earlier heartbeat after a six-second heartbeat timeout. Both directions
began with `HEAD0 PUT0 HEAD1 PUT1`. The remaining calls were

- Go to Rust `GET0 HEAD1 GET1 HEAD2 PUT2` in 8.21 seconds for the case.
- Rust to Go `HEAD1 HEAD2 PUT2` in 8.21 seconds for the case.

Rust validated both stored blobs against source. Go's first resumed source
read started at event 2. A separate Go verification compared all three
objects with its iterator using protobuf equality. The fake rejects duplicate
PUTs and strips SDK operation queries before indexing objects. An earlier
fixture incorrectly treated `?x-id=PutObject` as part of the key and missed
the interruption. This test covers lost upload acknowledgement and heartbeat
recovery on a live ephemeral server, not a restart of History or the server.

## Direct History retry after S3 commits a part

[Focused run 53054886415](https://github.com/auenkr/temporal-rs/actions/runs/53054886415)
passed at 9a7fabf61 from 675d8e78d. `evals/s3direct/restart_test.go` exercises
real History services without an activity worker for archival, a progress
manager, or a heartbeat. The existing Rust History registration of
`HistoryProvider` and `ArchivePlan::write` worked without changes. The
fixture runs the three pairs sequentially with separate disposable PostgreSQL
database pairs and Go Frontend, Matching and system Worker peers. S3 is a
loopback HTTP fake. Only History is killed and replaced.

Four 830000-byte signals produce a seven-event closed history in three
objects. All cases began `HEAD0 PUT0 HEAD1 PUT1`. The fake committed part
1 and held its response. History was killed and reaped before starting the
replacement. While down, the same category 5 task ID still joined the live
execution and current execution, and a run-specific timer insert probe had
recorded zero retention attempts. A transaction barrier then rejected
retention until the test saw a replacement attempt, checked the task again,
decoded the three stored blobs and compared all events with the pre-crash
live read. Releasing the barrier allowed deletion. The test required SQL
absence, SkipArchival NotFound and a paginated archived Go Frontend read
matching the original protobuf history.

| History pair | Task ID within its database | First retry through final upload | Case duration |
| --- | ---: | --- | ---: |
| Go to Go | 1048605 | HEAD0 HEAD1 HEAD2 PUT2 | 18.47 s |
| Go to Rust | 1048594 | HEAD0 GET0 HEAD1 GET1 HEAD2 PUT2 | 18.91 s |
| Rust to Go | 1048605 | HEAD0 HEAD1 HEAD2 PUT2 | 18.46 s |

Every pair attempted exactly PUTs 0, 1, 2 across the crash and all subsequent
retention retries. The fake rejects duplicate PUTs and the trace counts
attempts, including failures. Rust reads each previously committed object to
validate it. Go only checks existence. Extra validation passes while the SQL
barrier is active vary with scheduling. These timings include the configured
retention delay and process startup. This does not cover concurrent writers,
live S3 or a Rust Frontend reader.

## Frontend cursor swaps after direct S3 recovery

[Focused run 53055894516](https://github.com/auenkr/temporal-rs/actions/runs/53055894516)
passed at e7b96e3b4. The previous Go-only reader limitation is closed for
all three History pairs above. After SQL deletion the test traverses the
archive on Go Frontend, stops it, starts Rust Frontend, then replaces Rust
with a fresh Go Frontend. Each replacement checks a changed PID, creates a
new gRPC connection and requires SkipArchival to return NotFound.

With MaximumPageSize 1 both independent readers returned whole objects
containing 4, 2 and 1 events. Every page had Archived true and matched its
decoded object by protobuf equality. Concatenated object events matched all
seven live events captured before retention. Both readers produced identical
`{"CloseFailoverVersion":0,"BatchIdx":1}` and
`{"CloseFailoverVersion":0,"BatchIdx":2}` bytes and an empty final cursor.
The test forwards the original bytes without parsing or rebuilding them.
Each replacement resumes both boundaries independently through the final
page and checks every returned cursor against the original traversal.

Go to Go, Go to Rust and Rust to Go History pairs each passed four cursor
transfers (two boundaries in each Frontend direction), for 12 total. Each
case still attempted only PUTs 0, 1 and 2. No Rust change was required.
Coverage is limited to this version-zero history on disposable PostgreSQL
and fake S3, with sequential replacement and no concurrent readers.

## Nonzero versions and cursor pinning after retention

[Focused run 53056767204](https://github.com/auenkr/temporal-rs/actions/runs/53056767204)
passed at 718acf495 from 550f4b467. The direct History restart matrix still
checks the original version-zero archive before adding fixtures. After SQL
deletion the test uses pinned Go's JSONPB encoder to add immutable sibling
prefixes in fake S3. Each copy changes the event versions and matching
first and last failover versions in the part headers. The expected pages
are separate clones of the seven verified events with only Version changed.
This covers reader selection and handoff. It does not produce a live
namespace failover or test nonzero-version publication by History.

| Close version | Event versions by part | Cursor handoff |
| --- | --- | --- |
| 9 | 9, 9, 9 | Go to Rust after 10 appears |
| 10 | 7, 10, 10 | Go to Rust, then Rust to Go after 101 appears |
| 101 | 7, 10, 101 | Rust to Go with all four prefixes present |

Both Frontends selected 10 over 9 and then 101 over 10 on fresh requests.
The first cursor for version 101 carries CloseFailoverVersion 101 even
though the first four events have version 7. Both cursors keep that close
version at BatchIdx 1 and 2. Original bytes resumed the right suffix even
when a higher version was available. Every page matched the expected events
by protobuf equality, had Archived true and ended at the same boundary.

Across Go to Go, Go to Rust and Rust to Go History replacement, all 24
nonzero cursor transfers passed (four handoffs times two boundaries times
three pairs). Each original archive still had exactly three PUT attempts.
No Rust reader change was needed. Prefix discovery used a single listing
page and all generations were complete before reads began.

## Direct publication with a global namespace

[Run 53057563929](https://github.com/auenkr/temporal-rs/actions/runs/53057563929)
passed at b4dc02183. The disposable config enables global namespaces with
one active cluster (initial version 1, increment 10) and a one-second minimum
global retention. The test registers a global namespace through Go Frontend,
checks DescribeNamespace and uses 12-second workflow retention. All seven
live events, all three object key versions, both failover fields on every
header, and both Frontend cursors carried version 1. The global branch never
seeds or encodes archive objects. All objects came from History PUTs.

| First History | Replacement | Task ID in isolated database | Case time |
| --- | --- | ---: | ---: |
| Go | Go | 1048594 | 21.70 s |
| Go | Rust | 1048603 | 21.27 s |
| Rust | Go | 1048594 | 20.82 s |
| Rust | Rust | 1048594 | 22.45 s |

All four retained the original task and execution across lost acknowledgement
of part 1, with no retention attempt at that point. The transaction barrier
held deletion until exact stored content was verified. Each observed PUTs
0, 1, 2 once each. After deletion Go and Rust both read the complete history
and resumed both cursor boundaries in both directions, 16 transfers total.
The three original local namespace controls passed too. No production change
was needed. This matrix alone does not move namespace ownership.

## Real failover and failback before publication

[Focused failback run 53060890476](https://github.com/auenkr/temporal-rs/actions/runs/53060890476)
passed at 661485f86. [Combined run 53061579372](https://github.com/auenkr/temporal-rs/actions/runs/53061579372)
passed at 63a549465 with exact namespace ID key lookup and namespace header
checks in all eight cases. These include four single-cluster global cases,
three local controls and one two-cluster Go to Rust History replacement.

The second cluster runs loopback Go services on separate ports, membership
and PostgreSQL databases. The eval registers each peer through Operator
and waits for replicated namespace registration and fresh replication
acknowledgements in both directions across all four shards. Registration
alone proved insufficient. In run 53059947075 the source emitted its two
signals before the source stream sender started and standby GetMutableState
still returned NotFound after 100 seconds. Use `waitForReplicationAcks`
before creating the workflow. Run the existing standby launcher from evals.

The first cluster wrote events 1–4 at version 1. Before changing ownership
through UpdateNamespace the test verified the peer's next event ID and
last version-history item. Both clusters reported standby at version 2.
Standby wrote events 5–6. After verifying replication back, the original
cluster became active at version 11 and terminated the workflow at event 7.
All writes were sequential. No archive object was pre-encoded or seeded.

Go History committed parts 0 and 1 and was killed before receiving the
second response. Rust History recovered the same durable SQL task, validated
both objects and uploaded part 2. The three keys used close version 11.
The three parts contained 4, 2 and 1 events at versions 1, 2 and 11, with
matching first and last header versions. SQL retention was gated until the
archive matched all live events. Both Frontends read all pages after deletion
and accepted the other reader's exact cursors at indexes 1 and 2 with close
version 11. PUT attempts were exactly 0, 1, 2. The combined failback case
took 31.44 seconds. This tests Go replication and ownership moves before
Rust takes over archival. It does not test Rust as a replication peer during
the moves or Rust-first publication of the mixed-version history.

## Rust-first publication after real failback

[Run 53063951168](https://github.com/auenkr/temporal-rs/actions/runs/53063951168)
passed all ten cases at e3243f7f5. The two new cases use separate disposable
active and standby database pairs. Both History replication peers run Go
through the version 1 to 2 to 11 ownership changes. The active Go History
process stops after failback and before termination. Rust then closes the
run at version 11, creates the archival task and uploads parts 0 and 1.
No object is seeded. The fake commits PUT 1 and withholds the response.

| Active Go peer PID | Rust publisher PID | Recovery process | First retry | Case time |
| ---: | ---: | --- | --- | ---: |
| 16911 | 17239 | Go 17340 | HEAD0 HEAD1 HEAD2 PUT2 | 37.43 s |
| 17731 | 18065 | Rust 18166 | HEAD0 GET0 HEAD1 GET1 HEAD2 PUT2 | 36.46 s |

While the publisher was dead, each case checked both full protobuf headers
and events 1–4 at version 1 and 5–6 at version 2. The same SQL task and
execution survived with no retention attempt. Recovery left both original
objects byte-identical. The test verified part 2 with terminal event 7 at
version 11 and all three headers before releasing the retention transaction.
Only PUTs 0, 1, 2 occurred. After deletion both Frontends returned the exact
4, 2, 1 pages and resumed both cursor boundaries in both directions with
close version 11. No Rust service change was needed. This covers Rust as
the closer and first archive writer, not as the peer during ownership moves.

Run 53062721025 reached six events but failed the version gate in the last
case before Rust started. DescribeNamespace alone can precede local History
ownership convergence. Disable cross-cluster forwarding on fixture writes.
After each ownership move, signal a nonexistent run on the same workflow
shard and require NamespaceNotActive on the old owner and NotFound on the
new one before continuing. Check the replicated version as well as event ID.

## Lost acknowledgement for the final history object

[Focused Actions run 53065212455](https://github.com/auenkr/temporal-rs/actions/runs/53065212455)
passed all 13 sequential cases at `619fd0793592499865f3711923046519f2040c94`.
The three `final` cases used pinned Go → Go as the control for Go → Rust
and Rust → Go. Go peers handled replication and ownership moves through
versions 1 → 2 → 11. Rust entered as the first writer or recovery process
only after failback. Each case used disposable databases and fake S3.

The fake stored part 2 and withheld its HTTP response until the writer was
killed. The original task and live execution survived with no retention
attempt. All three objects matched the live history before restart. With
retention timer creation blocked, the fixture checked unchanged bytes,
part versions [1, 2, 11] and close version 11 before allowing cleanup.
Go repeated HEAD for each part. Rust paired each HEAD with GET. Each case
recorded exactly PUTs [0, 1, 2] and zero recovery PUTs, including retries.

After SQL deletion and a SkipArchival miss, both Frontends returned all
seven archived events in pages of 4, 2 and 1. Each resumed the other's
version 11 cursors at both boundaries, for 12 transfers across the three
cases. No service fix or default change was needed. This exercises a fully
stored final object with a lost response, not a truncated object.

## Graceful handoff with final object verification unavailable

[Focused Actions run 53066937544](https://github.com/auenkr/temporal-rs/actions/runs/53066937544)
passed 16 sequential cases at `cb22a95f8`. In the three `outage` cases,
part 2 was stored with the PUT response withheld. StopService required a
clean SIGTERM exit before the replacement started. Both replication peers
were Go during ownership moves. Only final object reads on fake S3 returned
503. The pinned Go → Go control saw 10 failed HEADs, Go → Rust saw 33 and
Rust → Go saw 5. Counts depend on timing. Require repeated failures and
allow either an SDK retry of HEAD2 or a fresh verification from part 0.

During the outage SkipArchival returned all seven original events, the same
SQL task joined both execution rows, and the retention trigger recorded no
attempt. After restoration Go completed HEAD2 and Rust completed HEAD2 GET2.
With retention still gated, all three objects matched their original bytes
and live history at versions 1, 2 and 11. No replacement attempted a PUT.
After deletion both Frontends returned pages of 4, 2 and 1 events and each
resumed both version 11 cursors from the other reader. No service or default
change was needed. The outage targets verification of an existing final
object and does not cover a bucket-wide outage or an isolated GET failure.

## Matched final HEAD retry pacing

The earlier 10, 33 and 5 counts included variable RPC and SQL wait times.
Start a 30-second monotonic outage at the first replacement HEAD2, sample
SkipArchival halfway through, and check the task and retention sequence again
at 29 seconds. Group HEAD2 requests by HEAD0 boundaries to separate SDK retries
from queue resubmissions. Go checks HEAD0 HEAD1 HEAD2. Rust additionally
GETs the existing parts after each successful HEAD for content validation.
All injected 503s were HEAD2. Both queues use a 10-attempt direct resubmission
threshold and normal backoff starting at 1s with coefficient 1.1 and cap 3m.

[Baseline](https://github.com/auenkr/temporal-rs/actions/runs/53068741576)
at be1584267 showed both Rust replacements exhausting the first three probes
in 55–72ms. Go took 1.616–4.200s. Both allowed three attempts per pass.
Pinned Go 6f1263af4 (aws-sdk-go-v2 1.43.4) uses full jitter with windows of
2s then 4s. Smithy 1.10.1 RetrySpec v2.1 uses a 50ms non-throttling base.
[General initial_backoff alone](https://github.com/auenkr/temporal-rs/actions/runs/53070588506)
left Rust at 54 failures each because the merged spec supplies that base.
Override only the History HEAD non-throttling base to 2s. RetrySpec is an
SDK-internal public type. Recheck its merge semantics on dependency upgrades.
The eval requires at least six within-pass gaps and two over 250ms to catch
sustained fast retries while allowing individual near-zero jitter draws.

[Verified run](https://github.com/auenkr/temporal-rs/actions/runs/53072404713)
at ea6b59c20 passed all 17 sequential cases. Counts vary with jitter.

| First → replacement | Baseline 503s | Fixed 503s | First HEAD2 success after restoration |
| --- | ---: | ---: | ---: |
| Go → Go | 32 | 32 | 1.490s |
| Go → Rust | 54 | 33 | 2.237s |
| Rust → Go | 23 | 28 | 0.677s |
| Rust → Rust | 54 | 31 | 1.116s |

All four kept the same task and live events without a retention attempt,
preserved all three objects with zero recovery PUTs, and returned seven
archived events after deletion. Both Frontends resumed both version 11
cursors in each case. This covers loopback fake S3 and graceful sequential
History replacements after Go replication. It does not characterize other
operations, throttling responses or live cloud behavior.

## Operation-scoped retry regression and transient PUT / archived GET

[Baseline 539da02be](https://github.com/auenkr/temporal-rs/actions/runs/53074391710)
and [verification 668a98e23](https://github.com/auenkr/temporal-rs/actions/runs/53076450626)
used the same pinned Go and loopback S3. The latter passed the exact Rust
unit test and all 19 sequential cases. The two transient cases reject two
PUTs per part before storing the third, checking equal request bodies. Only
after SQL cleanup, reject two archived GETs per page during the selected
Frontend traversal. Each method saw six 503s and three successes per case.
All three stored parts survived replacement with zero recovery PUTs. Both
readers returned seven events and resumed both version 11 cursors.

| Six retry intervals per method | Baseline range | Verified range |
| --- | --- | --- |
| Go PUT | 287–3872 ms | 255–2301 ms |
| Rust PUT | 16–112 ms | 596–3432 ms |
| Go archived GET | 674–3609 ms | 314–3793 ms |
| Rust archived GET | 15–46 ms | 121–1760 ms |

History HEAD, upload PUT and archived page GET now share an operation
override. Writer verification GET, visibility, listing and shared client
defaults stay unchanged. The transient cases cover pre-commit errors and
HTTP response failures, not mid-stream interruption or throttling.

On SDK upgrades run the focused direct S3 workflow. Require exactly one
`archival::s3::history_retry_is_operation_scoped` test to run. It constructs
a client without network calls and checks no shared retry override before
or after building a HEAD request, three attempts, a v2.1 spec with 2s
non-throttling base, and unchanged standard throttling base. Check Smithy's
internal RetrySpec merge behavior, attempt numbering and Go's pinned jitter
windows again. Inspect actual HEAD, PUT and GET traces too. A passing config
test alone cannot establish effective SDK behavior. The wire check flags
six consecutive gaps at or below 250ms per PUT or GET series. Its jittered
samples are observations, not a deterministic schedule.

## Writer verification GET exhaustion

[Focused run 53078667957](https://github.com/auenkr/temporal-rs/actions/runs/53078667957)
at a609c0fd7 passed the deterministic shared-client isolation test and all
23 sequential cases. The four `verify` cases replace History after the last
PUT is stored with its response withheld. Pinned Go 6f1263af4 uses KeyExists
and skips an existing part. Rust also downloads each part to compare its body
with live history. For Rust recovery all HEADs succeed and only GET2 fails.
For Go recovery the equivalent decision point is HEAD2. Go issues no writer
GET in these traces.

Fail the final operation three times with HTTP 503. Require a fresh pass
from HEAD0, two more 503s, then hold the sixth response. Before releasing it,
require the same archival task joined to both execution rows and an untouched
retention attempt sequence. The exact request order detects both extra SDK
attempts and early task retries. After release all four preserved the three
objects byte-for-byte with zero recovery PUTs. Both Frontends recovered seven
events and exchanged both version 11 cursors after deletion.

Within-pass gaps in milliseconds, excluding task resubmission, were Go → Go
HEAD [1339, 1506, 1052, 900], Rust → Go HEAD [1858, 935, 74, 222], Go → Rust
GET [26, 41, 20, 99] and Rust → Rust GET [11, 48, 28, 31]. These involve
different operations. Keep the writer GET on its existing SDK defaults.
There is no pinned Go writer GET timing target. The archived Frontend GET
override remains separate. On upgrades recheck the operation trace and
three-attempt boundary without asserting jitter samples. Coverage is limited
to direct recovery on fake S3, excluding heartbeat resume and stream errors.

## Valid history part with conflicting event content

[Focused run 53080975568](https://github.com/auenkr/temporal-rs/actions/runs/53080975568)
at f474de2cb passed the shared-client test and 27 sequential cases. In four
`conflict` cases, stop the first writer after the final object is stored but
before confirmation. Save the verified bytes and re-encode only event 7's
termination reason from `restart` to `fixture-conflict` in loopback S3.
Decode against a separate clone of live history to prove the header, event
IDs, versions and all other fields still match. Keep the SQL retention gate.

* Go → Go and Rust → Go used HEAD only. Pinned Go 6f1263af4 attempted
  retention while the conflicting bytes were present. After allowing cleanup
  in the disposable database, both Frontends returned the altered event as
  archived. A successful read or matching header cannot prove source fidelity.
* Go → Rust and Rust → Rust repeated HEAD and GET for all three parts. After
  at least two passes, SkipArchival still returned all seven original events,
  the same task joined both execution rows and retention had never been
  attempted. After fixture repair, Rust reverified and cleanup completed.

The fixture alone restored the saved part before Rust cleanup or after both
readers observed Go cleanup. No service attempted a recovery PUT. All four
returned the original seven events in 4/2/1 pages and exchanged both version
11 cursors in both directions after restoration. This is manual repair from
known-good bytes, not automatic reconstruction. Preserve Rust's body check.
If pinned Go adds verification, revisit the control expectation. This test
covers a synthetic conflict before direct recovery, not later storage damage.

## Graceful handoff after Rust has detected a conflict

[Focused run 53083764907](https://github.com/auenkr/temporal-rs/actions/runs/53083764907)
at adacda9be passed 29 sequential cases and the isolated client policy test.
The two `handoff` cases start with the original Rust writer interrupted after
final storage, then inject the synthetic termination reason conflict. A new
Rust History process completed at least two verification passes. Both
Frontends read all seven original events with SkipArchival. Stop this detector
with SIGTERM and require clean exit before launching the next History owner.
The complete category 5 task row (row_to_json) matched its pre-detection
snapshot, still joined the execution and current execution, and the retention
attempt sequence remained untouched. Start a new request trace boundary here.

* Rust → Go. Go performed HEAD only and attempted retention before repair.
  After the fixture allowed cleanup both Frontends returned the altered
  reason. Graceful exit did not transfer an effective veto to pinned Go.
* Rust → Rust. A fresh process independently repeated body verification at
  least twice. Both Frontends still read the original live events and no
  retention attempt occurred until fixture repair.

Both reached the blocked retention transaction with the original scheduled
row unchanged. Immediately after execution deletion each database still had
one matching physical task row. This snapshot says nothing about eventual
queue acknowledgement or row cleanup. After restoring the saved bytes both
cases returned seven exact archived events, exchanged both version 11 cursors
in both directions and recorded zero recovery PUTs.

### Operational handoff guidance

Keep affected archival work on a verifying owner while a mismatch is open.
Preserve the primary and independent known-good bytes. Avoid moving this work
to HEAD-only Go until the conflict has been resolved and checked against the
source. Compare decoded headers, event content, order and part boundaries.
Use the approved recovery process for repair, then confirm successful writer
verification and exact paginated reads. If primary cleanup already occurred,
use an independently trusted source for recovery. Object existence, a pending
row, clean shutdown and agreement between readers cannot establish integrity.

These results cover sequential direct History replacement with Go replication
peers, a synthetic final-part conflict and loopback storage. The SQL gate and
saved-byte swap are test controls only. No durable quarantine was implemented
or inferred outside the observed task and handoff. Concurrent owners, later
storage mutations and long-term retry or DLQ behavior remain untested.

## Opt-in read-only pre-handoff comparison

[Focused Actions run 53086400936](https://github.com/auenkr/temporal-rs/actions/runs/53086400936)
at 3fefa2ae4 passed 30 sequential cases and the deterministic Rust policy test.
The existing direct S3 workflow selects `rust_go_preflight` with
`ARCHIVE_MODE=preflight`, `FIRST=rust`, `SECOND=go` and disposable databases.
The `rust_go_handoff` case remains an ungated control. No production setting
selects this eval. Stock Go does not enforce it.

Capture the closed seven-event history with SkipArchival and cross-check both
Frontends while Rust rejects the conflicting part. Stop the detector cleanly.
While the active History process is absent, inspect the three expected keys
in order via GET on the fixture server, rejecting redirects. Compare decoded
identity, versions, event ranges and counts, last marker and every ordered
protobuf event to the trusted history. A successful prefix is insufficient.

Task 2097157 stayed joined to both execution rows through five refusals.
The first detected a valid but altered event 7. The fixture alone restored
the saved bytes. With otherwise correct storage, separate checks refused a
simulated part 1 HTTP 404, HTTP 503, malformed response and a two-part scan.
Each refusal left History stopped, task and history node rows unchanged,
archive bytes intact and no retention attempt. A fresh GET0 GET1 GET2 pass
then permitted Go startup. Go reached the retention barrier on the same task,
made zero recovery PUTs and cleaned up. Both readers returned the original
4/2/1 pages and exchanged both version 11 cursors in both directions.

This comparison has no atomic snapshot, object version pin, ownership fence
or durable approval. A write during the scan or after it can invalidate the
result before Go checks existence or deletes the primary. Keep writers and
storage changes quiescent through handoff. Discard the result on any change,
uncertainty or interruption and repeat the entire comparison against trusted
live data. The fixture knows its exact part layout and generation. It does
not discover arbitrary runs, secure a real bucket or provide an operational
repair tool. Never treat stock Go startup as proof that this check ran.

## Multi-workflow preflight under one namespace prefix

[Focused Actions run 53089394934](https://github.com/auenkr/temporal-rs/actions/runs/53089394934)
at 56ccc1aa2 passed 31 sequential cases and the isolated Rust policy test.
`rust_go_inventory` opts into the read-only comparison while active History
is stopped. Two closed runs share `archive/<namespace-id>/history/`. The
earlier workflow has three version 11 events in one part. The later workflow
has seven events in three parts at versions 1, 2 and 11. An unrelated
`history-neighbor/0` sentinel tests the trailing slash boundary. The fixture
holds companion retention separately so the clean run remains pending.

The loopback ListObjectsV2 fixture returns one sorted key per page. Follow
opaque continuation tokens and require the four keys in order against an
independent manifest derived from trusted run IDs and expected layouts.
Reject missing or repeated continuations, premature completion, unexpected
keys or inconsistent page shape. The run exercised a missing token and an
early terminal page after two keys. Neither allowed Go startup.

After verifying the first run, the later run blocked the entire handoff on
an altered event, 404, 503, malformed body or partial comparison. All seven
refusals preserved both scheduled tasks joined to live executions, both
history node snapshots, stored bytes and the unrelated neighbor. Only the
fixture restored the original bytes after the first refusal. A fresh complete
four-page scan and comparison of all ten events preceded Go startup. After
cleanup both Frontends returned both original histories and exchanged both
multipart cursors. Each part was stored once. The sentinel remained intact.

Scope is limited to a known manifest, one generation per run, one-key pages
and an isolated namespace. This does not infer completeness from LIST alone,
cover arbitrary layouts or create a consistent snapshot. A concurrent change
between pages, GETs or owner startup can invalidate the result. Keep ownership
and writes quiescent, discard partial results and repeat from the first page
after any change. Stock Go does not enforce this eval or its refusal decision.

## Task-derived inventory and reused workflow IDs

[Focused Actions run 53095471863](https://github.com/auenkr/temporal-rs/actions/runs/53095471863)
at c3ef7c84e passed all 31 sequential cases and the Rust policy test. This
supersedes the fixed manifest in `rust_go_inventory`. The single-run
`preflight` control retains its known layout.

Read category 5 SQL rows across shards one at a time in primary-key order,
checking the window total and terminal page. Decode ArchivalTaskInfo and
validate encoding, task type and row ID. Scope by namespace and derive the
generation prefix from workflow ID, run ID and close version. Fetch each
exact run with SkipArchival before stopping History. Require an execution
on that shard with the matching identity and next event ID, contiguous live
events and matching termination version. Rescan after graceful exit and
require the same task set and protobuf contents. Do not require the old run
to be current. A live successor reused the earlier workflow ID in this run.

Follow one-key LIST pages to completion, require every pending run before
GET, then check consecutive parts, headers, all ordered events and the last
marker against those live histories. Never infer coverage from LIST alone.
The ten refusal paths include a missing entire run, an interrupted task scan
and missing live evidence. Both workflows remained intact on refusal. After
repair both readers returned ten original events across two archived runs,
resumed both multipart cursors and read the new successor live. The captured
old task failed exact-run validation after cleanup even though one physical
row remained. A physical row alone cannot establish pending work. Refuse
ambiguous evidence rather than silently excluding it or using a newer run.

Run 53092835162 exposed a fixture fault leaking from LIST into GET. Keep
LIST omissions separate from body faults and assert the refusal reason.

Limits include a disposable PostgreSQL schema, a single namespace, Proto3
archive tasks, path-safe IDs, terminated unbranched histories and small
part counts in lexical numeric order. Unexpected generations, empty evidence
or unsupported layouts fail closed. This does not discover a workflow absent
from both task scans, establish queue acknowledgement, or provide atomic
SQL and storage snapshots. OFFSET pages can race concurrent writes. Quiesce
owners and storage through handoff, repeat on change, and retain independent
trusted evidence. Stock Go does not enforce the eval.

## Batch 12 Rust preflight for an isolated planned handoff

Based on batch 11 `52050a59d6000f02494306739e541dd0c78eb695` with the
task-derived eval from `bfcd965f9` kept under the batch 11 testdata layout.
[Direct S3 History replacement run 53145679490](https://github.com/auenkr/temporal-rs/actions/runs/53145679490)
passed at `a8393ca5a96e44c1f8178cd1ecc7c9e2036aa261`. The runner formatted
the Rust source before building it. The follow-up commit copies that exact
source from the formatted artifact (Git blob prefix `f24e34ee1`).

### Runner interface

The existing Actions workflow builds the opt-in example with
`cargo build --locked -p temporal-persistence --example archive_preflight`
from rust/. It invokes `target/debug/examples/archive_preflight <port>`
with the fake store's numeric HTTP port, PostgreSQL on 127.0.0.1:5432, user
temporal, DBNAME beginning with archive_restart_ and SQL_PASSWORD from the
disposable fixture. S3 uses the loopback fixture bucket and dummy credentials.
No service registration, production defaults, Go changes or writes are needed.

Supply one trusted JSON object on stdin. The Go example producer is
runPreflight in evals/s3direct/testdata/restart_test.go. Fields are
`namespace`, `namespace_id` (UUID) and a nonempty `runs` array. Each entry
contains integer `shard`, `task` (standard base64 of protobuf ArchivalTaskInfo)
and `history` (standard base64 of protobuf History concatenating all original
SkipArchival pages for that exact run). Capture while the primary is available,
keep the export private and stop the active History owner before checking.
The tool trusts the supplied event bodies. It checks SQL task identity and
execution length but does not independently reconstruct live events from SQL.

Only exit zero and a complete verified run/part report qualify for the
simulated handoff. Treat any error, timeout, missing process or incomplete
output as refusal. Keep ownership stopped, investigate against the primary,
repair separately from independently trusted data and repeat the full check.
The verifier has no repair, retention or service-start action.

### Coverage and limits

Two independent read-only repeatable-read SQL transactions bracket paginated
S3 LIST and GET. Each scans category 5 and checks exact task, shard, namespace,
workflow, run, close version and next event ID. The object check requires a
complete contiguous part sequence, header identity, event order and content,
last marker and no extras. The tool accepts terminated histories and simple
ASCII workflow IDs in this isolated layout. It requires one key per page,
loads the task set and export in memory and is intended for small fixtures.

The runner recorded ten explicit Rust refusals covering altered content,
404, 503, malformed data, truncated live history, missing continuation,
premature listing completion, an omitted run, missing task evidence and
empty live history. The Go oracle separately interrupts the comparison or
SQL pagination where Rust receives a truncated export. Rust accepted both
runs and four parts only after fixture repair. Both readers recovered ten
events, exchanged both multipart cursors, and the newer reused-ID execution
stayed live. The Go oracle separately rejected the captured stale row after
retention. Rust was exercised before startup, not as a post-retention scanner.

No SQL transaction spans the entire comparison. Changes between observations,
after approval, or absent from all evidence can escape detection. Keep all
owners and object writes quiescent through handoff. An external coordinator
must discard stale results. Stock Go does not consult this check, and the
example provides neither fencing nor an atomic handoff.

## Exact-run live SQL mode for planned archive handoff

[Focused Actions run 53149685463](https://github.com/auenkr/temporal-rs/actions/runs/53149685463)
passed at `89c9a96ff44cc5780bc119c97618af17090ee324` on the isolated
PostgreSQL and loopback S3 workflow. Both Rust files matched the runner's
formatted artifact. The first build (53149214055) exposed that the generated
branch token is Bytes. Compare those bytes across snapshots.

In the existing disposable runner setup invoke
`archive_preflight <port> --live <namespace-name> <namespace-uuid>` after
the active History owner exits and before starting its replacement. No stdin
export is required. The original port-only invocation still accepts the
trusted export. Both modes retain the fixture database restriction, numeric
loopback endpoint, synthetic credentials, read-only SQL and refusal on error.
Never start the next owner on missing output, timeout or a nonzero exit.

Each live scan uses a fresh read-only repeatable-read transaction. Page the
category 5 tasks in primary key order, resolve each exact execution by shard,
namespace, workflow and run, then decode the selected version history and
branch. Page history nodes by node ID until exhaustion, reject duplicates,
gaps and empty batches, and check next event ID, contiguous events, close
status and each version range. Compare all archive parts to those events.
Repeat the full SQL read and require unchanged task bytes, execution record
version, last write version, branch token and decoded history. Do not follow
current_executions when a newer run reuses an ID.

The eval compared Go SkipArchival evidence, export mode and live mode.
Rust live mode refused seven object/listing faults, a removed SQL tail,
a db_record_version change after the first snapshot and a stale task with
no exact execution after retention. The fixture alone temporarily removed
and restored the last node and advanced the record version while History
was stopped. Both Rust modes verified two runs and four parts after repair.
Go and Rust Frontends recovered ten original events, exchanged both version
11 cursors and saw the distinct live successor. No recovery PUT occurred.

The supported live scope is deliberately narrow. It requires Proto3, a
terminated execution, a run-rooted tree without ancestors, unambiguous
nodes and the existing small synthetic inventory. Forked/reset histories
and ambiguous transactions need a branch-aware verifier before use. No
claim is made for evidence absent from both scans, changes reverted between
observations or writes after the last scan. Keep ownership and storage
quiescent. Stock Go supplies no fence or enforcement of this decision.

## Live preflight with forked exact-run histories

[Focused Actions run 53153370370](https://github.com/auenkr/temporal-rs/actions/runs/53153370370)
passed at `5e2614606c5cd4d25e394607876f58b0922b3ade` against pinned Go
`6f1263af4e13f70502187053004d4680d582e043`. The runner formatted live.rs
before building it. The follow-up copies the tested file (Git blob
`ed8f53e1e01267f69231ba03888733edd8be1714`). This supersedes the previous
unbranched-only limitation of --live. The invocation and export mode are unchanged.

Select the exact execution's current version-history token. For a fork its
tree UUID can differ from the run UUID. Verify each referenced branch's
history_tree record, including agreement with the ancestor prefix and any
legacy token. Require distinct branch IDs and contiguous, ordered half-open
ranges starting at 1. Read only nodes belonging to each range, rejecting
duplicate node transactions, gaps and batches spanning boundaries. Exclude
parent tails. Compare the resulting events to all version ranges and the
archive, and compare the raw lineage records across both SQL observations.

With active History stopped, the fixture copied nodes into a synthetic tree
with root [1,5), intermediate [5,7) and two leaves [7,8). Parent tails
remained in storage. Go ReadHistoryBranch with page size one returned all
seven events in nine pages for each sibling, differing only in termination
reason. Rust verified each matching three-part archive alongside the
one-part companion. It refused the wrong sibling's archive, missing ancestor
metadata, a repeated branch, a range gap, conflicting lineage, a missing
ancestor node and a stale ancestor version. After fixture restoration the
original export check passed, both Frontends read the companion and exchanged
both version 11 cursors, and no recovery PUT occurred.

This exercises persisted synthetic branches, not a live reset operation.
The verifier conservatively rejects legacy omissions of begin IDs, absent
branch info, inconsistent metadata or multiple candidate node transactions.
It does not choose a winner or repair history. The owner must remain stopped
and storage quiescent. Two snapshots cannot fence concurrent writers or
guarantee an atomic handoff. The fixture alone creates and removes synthetic
rows in disposable PostgreSQL. Scanner deletion and stock Go are unchanged.

## MySQL live archive inventory and fork preflight

[Focused Actions run 53157220788](https://github.com/auenkr/temporal-rs/actions/runs/53157220788)
passed at `6e9daa4c73a06ae6942a93b87bede9246a52566f` on MySQL 8.4 and
PostgreSQL 17.5 with pinned Go `6f1263af4e13f70502187053004d4680d582e043`.
The follow-up copies the two Rust files formatted and built by that runner.

Use `archive_preflight <port> --mysql --live <namespace-name> <namespace-uuid>`
in the disposable Actions setup. The object store port remains the loopback
fixture port. MySQL uses 127.0.0.1 port 33306, DBNAME with the archive_restart_
prefix, temporal and SQL_PASSWORD. Without --mysql PostgreSQL remains the
default. With --mysql alone the tool reads the same JSON export from stdin
and additionally requires exact equality with reconstructed MySQL histories.
The original PostgreSQL export path is unchanged.

The fixture loader copies synthetic task, execution, current execution,
tree and node rows from a stopped PostgreSQL inventory into the pinned MySQL
schema before each MySQL probe. Only the loader populates or changes MySQL
rows. Go and Rust use a SELECT-only MySQL account. MySQL sets repeatable
read and read-only for the next transaction before BEGIN. PostgreSQL sets
them after BEGIN. Both roll back each snapshot and share the same task,
branch, event, version and object checks. UUIDs are bound as raw 16-byte
values. Do not use the current execution as a fallback for a missing run.

Both Go persistence plugins read each divergent sibling over nine pages at
one batch per request and returned the expected seven events. Rust verified
two pending runs and four parts on both stores despite a newer live run
reusing a workflow ID. MySQL live mode refused 17 negative cases covering
incomplete inventories, failed reads, altered events, missing history,
a version change during the scan, wrong sibling, missing or disputed
ancestry, gaps, stale ancestor version and a retained task without the exact
execution. MySQL export mode verified the repaired inventory.

This covers pinned Go MySQL persistence reads and Rust preflight on mirrored
synthetic rows. Service ownership, retention and Frontend cursor checks still
run on PostgreSQL. It does not exercise a MySQL service cluster, real reset,
concurrent ownership, scanner deletion or AWS. Keep writers quiescent through
handoff. Two SQL snapshots cannot fence later writes or prevent changes
between observations. Stock Go does not enforce this decision.

## Service-written MySQL handoffs and PostgreSQL controls

[Direct S3 History replacement run 53164059735](https://github.com/auenkr/temporal-rs/actions/runs/53164059735)
passed at `1036a73ebaa438042420ad3b068ef2fe79111cdf`. Four new planned
cases run Go → Rust and Rust → Go on MySQL 8.4 and PostgreSQL 17.5. Each
creates fresh default and visibility databases using the pinned Go schema
tool. The services own all workflow writes. These cases do not invoke the
inventory mirror, inject task rows or install the retention trigger.
Run 53160712825 passed the four behavioral cases but failed gofmt. The
passing revision also checks the exact successor UUID and decodes timer rows.

Create, signal and terminate a local workflow, then start a distinct live
successor with the same workflow ID. Loopback S3 stores part 2 and withholds
its response. Require clean SIGTERM exit of History before invoking the Rust
live reader. While stopped, check the original task bytes, execution record
version, next event ID and current run ID. Refuse a simulated 503 on GET1,
then require a new complete GET0 GET1 GET2 pass before replacement. The
underlying objects remain unchanged. Check no old-run delete-history timer
is present at each SQL observation. MySQL uses a SELECT-only account for
preflight and the evidence queries. PostgreSQL preflight uses read-only
transactions. No History owners overlap.

All four replacements rechecked existing objects, completed retention and
made zero additional PUTs. Check SQL absence and SkipArchival NotFound for
the closed run. Both Frontends returned the exact seven archived events in
4/2/1 pages and resumed both version 0 boundaries in both directions (16
transfers across four cases). Both also resolved the reused ID to the exact
live successor. No Rust service defect was confirmed.

This closes the prior MySQL service coverage gap for local namespaces.
Matching and Worker stay Go. The fork and global failback controls still use
synthetic or PostgreSQL-backed fixtures. This does not cover live MySQL
resets or multi-cluster ownership moves. Timer checks are point observations,
not a durable fence. Keep ownership and storage quiescent through handoff.
Stock Go does not enforce the preflight. No real AWS resources are used.

## Public reset siblings before planned archival handoff

[Reset job 164924451036](https://github.com/auenkr/temporal-rs/actions/runs/53256168559/job/164924451036)
passed at `8e71f16b7665a8ef98ca45f6c13bf168ca832a4d` with pinned Go
`6f1263af4e13f70502187053004d4680d582e043`. Go → Go, Go → Rust
and Rust → Go ran on MySQL 8.4 and PostgreSQL 17.5. Each case uses new
databases, a random local namespace, a private queue with one explicit
base workflow task poll, and loopback fake S3. Matching and Worker stay Go.

Complete the first workflow task at event 4. Signal and terminate the base.
Twice call ResetWorkflowExecution on that same base UUID at event 4 with
reapplication disabled, unique request IDs and separate reasons. Signal and
terminate each fork before the next operation. The first three events match
the base. Event 4 on each fork is a reset failure naming the base and new
run. Each of the three runs has four distinct large signals, ten events and
three objects. Start a separate live successor using the same workflow ID.
On this shard all three category 5 tasks coexist. Filter by exact run before
decoding and validating the task, since a shard join alone can pick a sibling.

The fake denies object publication until the resets and reuse finish, stores
each final PUT but denies its acknowledgement and subsequent final HEADs.
Stop History gracefully. Compare all headers and events to exact SkipArchival
reads. The Rust --live comparison refuses a missing middle key and the other
sibling's middle body, then verifies three runs and nine parts on a fresh
pass. Faults affect responses only. Check unchanged execution versions, task
bytes, current successor and absence of delete-history timers on refusal.

After handoff, keep denying the last sibling's final HEAD until SQL deletion
and SkipArchival NotFound for the base and first fork. Require the pending
sibling's full live history and task to survive before allowing it to finish.
Only nine PUTs occurred per case. Both Frontends read all three archives and
the live successor. Each resumed both raw version-zero cursor boundaries from
the other reader for each archive, 72 transfers over six cases.

No Rust service change was needed. This covers terminated one-level siblings
in disposable local namespaces. It does not exercise concurrent reset and
retention, scanner cleanup, real AWS, or a durable ownership fence. Keep
writers quiescent during preflight. Stock Go does not enforce the result.

[Full run 53257118986](https://github.com/auenkr/temporal-rs/actions/runs/53257118986)
passed both the reset and existing restart suites at
`2036cecaa88152c174ef69a7c248557726973039`. The strengthened reset checks
decode the persisted current version-history token for each exact execution
with History stopped. In all six cases the base tree UUID was the base run
UUID. Both distinct leaf branch IDs referenced the root branch over [1,4).
All four signals on each branch matched its own label in order.

## Public reset of a reset before archival

[Actions nested job 164940507726](https://github.com/auenkr/temporal-rs/actions/runs/53261233246/job/164940507726)
passed at `5a3b255ebb1f0430f05d449b2e6578b1ef7cb5a6` against pinned Go
`6f1263af4e13f70502187053004d4680d582e043`. The nested job adds
ARCHIVE_NESTED=true to the public reset fixture. The sibling job remains
independent. Both ran Go → Go, Go → Rust and Rust → Go on MySQL 8.4 and
PostgreSQL 17.5 with separate disposable database pairs.

Reset the terminated base at completed task event 4. On the resulting run,
poll its private queue once, check the exact new run and started event 6,
then complete the task at event 7 before signaling and terminating. Reset
that closed run explicitly at event 7. Reusing event 4 would skip the
intermediate branch. The descendant token referenced root [1,4) and parent
[4,7) on both stores. Event 7 is a reset failure naming the parent and
child. The six inherited events matched the parent by protobuf equality.

The base, parent and descendant had 10, 13 and 13 events respectively.
All resets and ID reuse preceded publication. With History stopped, Rust
refused an omitted parent part and the parent's middle body served for the
descendant, then verified all nine parts. No object mutation was required.
The replacement removed the first two executions while the fake held back
the descendant's final HEAD. Its exact live history, pending task and
successor remained intact. After release, sequential Go → Rust → Go
Frontends read the three exact archives and live successor and exchanged
both cursor boundaries for each archive, 72 transfers across six cases.

No Rust archival change was required. This covers two reset levels, local
version zero, terminated synthetic workflows, a single History owner at a
time and loopback S3. It provides no concurrent reset or cleanup coverage,
atomic handoff guarantee, or evidence about real AWS.
