# Manual SDK canary integration

See the [canary runbook](sdk-canary-runbook.md) for dispatch prerequisites,
workflow selection, artifact names and failure interpretation.

From combined base 2a233fca8 take **9c94e59d7** and **ea67ff407** once.
On ea67ff407 add **df5308a8f** for long history, then **fce5fae0d**
for application worker loss and **f7c0108a5** for the earlier evidence.
On f7c0108a5 take **959031c4f**, **e6e392f02**, **0c951cf86**,
**9a181384b**, **f314bb6b6** and **95d28418c** in order. The alternative earlier
route from 3fd3f7728 via 934c9b71b already includes the soak SQL code.

The earlier manual base was assembled on a35b44979 with 1f8128db4,
1e8cbed63, 3510a2e92, a8bf5ead0 and 3fd3f7728. The candidate
contains twenty-one workflows with workflow_dispatch only. It includes the
common SQL checker once. Do not also pick the individual development
branches or validation triggers. The cold replay adds one History runtime
change after the thirteen-workflow suite.

| Workflow | True inputs (all others default false) | Checks |
|---|---|---|
| Temporal public SDK canary | none | 16 static service combinations with stopped SQL |
| Temporal SDK reset across signals | none or mixed | Two homogeneous arms, optionally three additional Frontend and History pairs |
| SDK local activity restart and replay | none | Odd and even decisions, retry and replay after graceful worker replacement |
| SDK local activity restart and replay | loss | Kill the first callback before marker persistence |
| SDK local marker History handoff | none | Hand off after the first application worker exits cleanly |
| Temporal SDK reset after History replacement | none | Preserve both committed signals across a History handoff before reset |
| Temporal SDK search across service replacement | none | Verify open membership and alias persistence across both Frontend and History directions |
| Temporal SDK search attributes | none | Typed aliases, open and closed filters, SQL mapping |
| Public SDK history and visibility archival | none | Filestore reads after primary deletion across four pairs |
| Temporal live SDK rollback | none | Graceful signal wait with stopped SQL |
| Temporal live SDK rollback | open_sql | Graceful plus held SQL before and after replacement |
| Temporal live SDK rollback | crash | Signal-wait SIGKILL with stopped SQL |
| Temporal live SDK rollback | crash, crash_open_sql | SIGKILL plus held signal-wait SQL |
| Temporal live SDK rollback | activity_crash | Kill during attempt two with SDK activity barriers and stopped SQL |
| Temporal live SDK rollback | activity_crash, crash_open_sql | Also reconcile the held retry row before and after SIGKILL |
| Temporal bounded SDK soak | none | 120 roots per arm, overlap, visibility pagination, backlog samples and stopped SQL |
| Temporal public SDK long history | none | First root with 64 additional timers, public history pagination and stopped SQL |
| SDK application worker crash recovery | none | Replace the Go SDK application process during attempt one and reconcile the retry and stopped SQL |
| SDK application worker crash recovery | sdk_defaults | Trace sticky and eager SDK task delivery on both homogeneous arms |
| SDK application worker crash recovery | mixed | Use SDK defaults across eight Frontend, History and Matching combinations with Go system Worker |
| SDK application worker crash recovery | rust_worker | Use SDK defaults across the complementary eight combinations with Rust system Worker |
| Temporal SDK Frontend cursor transfer | none | Resume the saved public history cursor across four graceful Frontend replacements |
| Temporal SDK open cursor transfer | none | Append twice during traversal and replace Frontend with Go History held fixed |
| Temporal SDK open cursor with Rust History | none | Compare pinned Go with Frontend replacement and a fixed Rust History owner |
| Temporal SDK open cursor across History replacements | none | Replace History gracefully behind Go Frontend after two settled appends |
| Temporal SDK open cursor after History SIGKILL | none | Recover each History owner after abrupt loss behind Rust Frontend |
| Temporal SDK in-flight append recovery | none | Retry identical signals interrupted before insert and after commit |
| Temporal SDK in-flight append recovery | reverse | Interrupt Rust before insertion and Go after commit |
| Temporal SDK history node before mutable state | none | Interrupt each History owner after the node commits and before mutable state records the signal |
| Temporal SDK cold split replay | none | Compare fresh Go and Rust page boundaries and SDK replay on the same split History databases |
| Public workflow batch cancellation | none | Cancel three explicit workflow runs with Go or Rust system Worker and preserve the untargeted control |
| Public workflow batch cancellation | visibility_query | Select three of five application workflows and trace the system Worker listing pages |
| Public workflow batch cancellation | capped_query | Apply a namespace page cap of two and verify both system Workers follow the cursor |
| Public workflow batch cancellation | chain_query | Cancel eleven targets over six pages and check all five continuation tokens |

Long history and baseline application loss each use static all-Go and all-Rust
server arms. The [history change](temporal-sdk-long-history.md) from
6bdb5cc37 passes the long flag explicitly at start and continue-as-new.
The [worker loss baseline](sdk-canary-application-worker-loss.md) from
c481f1d2d and 66ba60524 starts the worker subprocess before namespace
registration in the child path. Only the parent registers the namespace.
The launcher keeps worker loss separate from live swaps, long histories
and soak. Sticky caching and eager dispatch stay disabled for this
baseline. [SDK defaults](sdk-canary-application-defaults.md) come from
b9d02bd6d and fc023c1f0. [Mixed](sdk-canary-application-mixed.md) uses
feee93dfe and 40b83fd8b. All three inputs default to false. Rust Worker implies mixed mode and takes precedence over the Go Worker selection. Mixed implies
SDK defaults. Sticky delivery records establish routing only, without
measuring cache hits. The [cursor workflow](temporal-sdk-frontend-cursor.md)
uses the net change through 0835a0306 including the SDK readiness probe.
It transfers cursors on a closed predecessor while the other Go peers stay up.

Activity mode implies crash. The graceful open_sql input cannot accompany
either crash mode. The crash_open_sql input requires at least one crash
mode. The launcher keeps the SDK isolated, checks the
owner and three peers and reads held SQL only when requested. The
reporter requires matching death records for SIGKILL and rejects them
for graceful handoffs. See the source notes for snapshot bounds, separate
visibility reads, stop conditions and original run limitations.

## Provenance and overlap

* Static workflow and [evidence](sdk-canary-static-sql.md) from fc47cc1ae.
* Live runner from 16a1eba83 includes [activity](sdk-canary-activity-crash-sql.md),
  [signal-wait crash](sdk-canary-crash-sql.md) and [graceful](sdk-canary-graceful-sql.md)
  final SQL. Its checker incorporates 96402bca4.
* f18932593 adapts da02ba017 to this live runner. Shared hooks also
  run for graceful open_sql as in f596bd1d9. See [graceful open](sdk-canary-open-sql.md)
  and [crash open](sdk-canary-signal-kill-open-sql.md).
* [Pending activity SQL](sdk-canary-pending-activity-sql.md) integrates
  ad30eb5f4 and 506b5a7ab on the existing hooks. The reporter joins each
  pending snapshot with both SDK Describe observations, the scheduled
  activity and attempt-two callback. A signal-wait report rejects a
  pending row. Death records remain mandatory only in crash modes.
* [Bounded soak](temporal-sdk-soak.md) uses the net changes from
  860c0050d to b86186e22. The shared checker still defaults to three
  roots. Only soak requests 120. The [soak SQL addition](temporal-sdk-soak-sql.md)
  uses the net change from e939aa3e3 and cfb767fc3 without duplicating
  26fb63c31. The same checker supports three-root ledgers and held
  workflow snapshots. No continuous queue emptiness or sustained
  capacity guarantee follows from the bounded samples.

## Earlier four-source verification on 1f8128db4

[Actions 52467458919](https://github.com/auenkr/temporal-rs/actions/runs/52467458919/job/162310827108)
passed on 66fe0267b, which adds only a separate replay workflow to
1f8128db4. The replay workflow was removed and is not a candidate pick.
The job built the application, launcher, checker and server binaries,
checked formatting and both manual-only trigger sets, pinned the source
run and revision for each artifact and verified its archive digest.

| Retained source run | Artifact | Replayed checks | Stopped SQL summaries |
|---|---|---|---:|
| 52462119529 | 18119334100 | Static 16 arms | 16 |
| 52464399335 | 18121081936 | Graceful and 16 open snapshots | 5 |
| 52465909915 | 18122370814 | Signal-wait SIGKILL and 16 open snapshots | 5 |
| 52465557893 | 18121249552 | Activity SIGKILL and SDK attempt evidence | 5 |

Both wrong-mode controls were rejected. The graceful source run's
original reporting failure remains recorded. The combined reporter
accepted its retained evidence. This was a build and replay only.
No new cluster, database queries or live handoffs ran on the candidate.
The stopped SQL checks used retained summaries, not database dumps.

## Six-source verification on a8bf5ead0

[Run 52469093613, job 162316148623](https://github.com/auenkr/temporal-rs/actions/runs/52469093613/job/162316148623)
passed at 74d8bbe44. That revision only adds a temporary replay
workflow on a separate branch. It built the Go SDK client, launcher,
SQL checker, Go and Rust servers, checked formatting and confirmed all
three candidate workflow trigger sets were manual only.

The job replayed the four sources above plus the two below. It checked
each run ID, source SHA, artifact digest and embedded revision. It
verified 36 stopped SQL summaries and 48 held snapshots across graceful
signal wait, SIGKILL signal wait and SIGKILL activity. Pending evidence
is part of the last 16 snapshots, not 16 additional handoffs.

| Source run | Artifact | Additional scope |
|---|---|---|
| 52467355944 | 18123365136 | 8 activity recoveries, 16 pending snapshots, 45 closed runs, 5 stopped SQL summaries |
| 52465666683 | 18121178152 | 360 closed runs per arm, peak 3 open roots each, 3 final zero backlog samples per arm, 42 rejection controls |

The combined reporter rejected graceful evidence as SIGKILL and vice
versa, pending evidence in signal mode, activity mode without crash,
and attempt one substituted into both SQL snapshots of the same pair.
The last control checks the independent SDK join even when both SQL
copies agree. The original live checker ran its own rejection controls
on each source. The bounded soak verified 720 distinct closed runs.

No services or databases were started for this replay. The original
jobs supplied the PostgreSQL evidence, including mutation controls.
This build and replay does not establish fresh end-to-end behavior
of the combined revision, continuous pending state, or SQL coverage
of the soak. Exclude the temporary replay branch from integration.

## Combined-base verification with soak SQL

[Actions 52470493543](https://github.com/auenkr/temporal-rs/actions/runs/52470493543/job/162320720593)
passed at 8e0bb189c, which differs from 9c94e59d7 only by a temporary
validation workflow. The job built both servers and the evaluation
tools, checked formatting and verified workflow_dispatch as the sole
trigger for each of the three manual workflows.

It checked the same five non-soak sources as the earlier six-source
replay. For soak it used [52467564017](temporal-sdk-soak-sql.md),
artifact 18121439283 at e939aa3e3. Run IDs, source revisions and archive
digests were checked. The public soak replay verified 720 distinct
closed runs and 50 rejection controls. Each arm traversed visibility
pages of 100, 100, 100 and 60 rows. Both retained SQL summaries matched
the namespace in the corresponding process manifest and reported 360
executions, 240 current pointers, 360 histories, 360 visibility rows
and 15 SQL rejections per arm. Together with the other modes this gave
38 retained SQL summaries and 48 open snapshot records.

The job also exercised the integrated Go ledger loader on two retained
arms per source. All 12 loaded with their intended root count and all
12 rejected the opposite CANARY_SOAK setting. The prior wrong-mode and
pending-attempt controls still passed. No services or databases were
launched. Direct SQL comparisons belong to the original service runs.
The earlier soak source lacked pages.json and cannot stand in for this
pagination check. Do not pick the separate validation workflow.

## Eight-source verification on fce5fae0d

[Actions 52472459129, job 162327152754](https://github.com/auenkr/temporal-rs/actions/runs/52472459129/job/162327152754)
passed on e657a2f25. Its only difference from the candidate was the
temporary replay workflow. The job built the Go and Rust servers, SDK
application, launcher and SQL checker, checked formatting and confirmed
that all five workflows accept only workflow_dispatch.

The replay checked source run IDs, revisions, archive digests and embedded
revisions for the six sources used in 52470493543 plus these two.

| Source run | Artifact | Revision | Replayed evidence |
|---|---|---|---|
| 52469385146 | 18122438473 | 1387ed94b | 6 application worker recoveries, 18 closed runs, 52 rejection controls |
| 52469548891 | 18123427416 | 996ffc13f | 18 closed runs, 64 public history rejection controls |

Each new arm's retained SQL log matched its namespace and reported nine
executions, six current pointers, nine histories, nine visibility rows
and 15 rejected mutations. All eight sources together supplied 42 stopped
SQL summaries and 48 held snapshots. The ledger loader accepted all 16
sampled arms and rejected the opposite soak setting for each. The earlier
wrong-mode and pending-attempt controls passed again.

This job replayed retained evidence only. It started no services and
queried no databases. End-to-end results apply to the source revisions.
Exclude the temporary validation workflow from integration.

## Eleven-source verification on f314bb6b6

[Actions 52474603006, job 162334183074](https://github.com/auenkr/temporal-rs/actions/runs/52474603006/job/162334183074)
passed at 1ae98250a, which added only the isolated replay workflow.
It built the Go and Rust servers and evaluation binaries, checked
formatting, verified all six triggers were manual only and checked that
both application loss inputs default to false. It verified run IDs,
revisions, embedded revisions and archive digests for the eight sources
above plus these three.

| Source run | Artifact | Revision | Replayed checks |
|---|---|---|---|
| 52470994884 | 18122958783 | bb8022cf4 | 6 default SDK recoveries, 18 closed runs, 52 SDK and 18 dispatch rejections |
| 52472844500 | 18124012945 | c52f586a7 | 4 cursor transfers, 9 closed runs, 48 public rejections |
| 52472788340 | 18124404732 | 5c07e37eb | 24 mixed recoveries, 72 closed runs, 208 SDK and 72 dispatch rejections |

The original disabled baseline passed independently with six recoveries,
52 rejection controls and no dispatch traces. The two traced sources
reproduced their saved dispatch summaries. Each arm showed three eager
first attempts and three polled retries, six normal and twelve sticky
workflow tasks. Removing one mixed arm from the plan produced the
expected rejection. The cursor SQL log reported 349 events in 210 nodes,
71 pages at size 3 and 13 pages at size 17.

Across all sources the job checked 53 retained stopped SQL summaries
and 48 held snapshots. The Go loader accepted 27 sampled ledgers and
rejected the opposite soak setting for each. No services or databases
ran during replay. SQL mutation counts come from the original jobs.
The mixed source fixes the system Worker to Go. Exclude the replay
branch and any later Rust system Worker matrix from this evidence.

## Complete recovery matrix

On 95d28418c take **382681c07**, **1e0c4ecb9** and **4d5913e29**.
The first adapts e49cc3e1d to the consolidated launcher. It preserves
the soak, history and live exclusions. These picks include the
[Rust Worker source notes](sdk-canary-application-rust-worker.md) from
248830f6e. Skip the original picks and transient triggers.

Use the two unpacked mixed ledgers in Go Worker then Rust Worker order.
In an Actions checkout with GO_SERVER and RUST_SERVER set to the matching
built binaries, run the following for the comparison and negative controls.

```sh
python3 evals/scripts/check-sdk-recovery-controls.py "$GO_LEDGER" "$RUST_LEDGER"
```

The underlying compare-sdk-workers.py accepts the same arguments for
the positive comparison alone. Each input must contain exactly its
eight planned arms. Role order is Frontend, History, Matching and
system Worker. The two sources have different repository revisions
and the same pinned Go server. The checker compares ordered application
outcomes and reports observed routing differences separately. Each
configuration contributes three recoveries. Comparing it with four
neighbors does not add more independent recoveries.

The combined matrix excludes the two homogeneous control ledgers,
live server swaps and other SDK modes. The application uses the Go SDK
throughout. Rust system Worker namespace scope does not prove batch
job execution. Stopped SQL summaries describe the original service
runs and provide no snapshot at application process death.

[Actions 52477223974, job 162342815565](https://github.com/auenkr/temporal-rs/actions/runs/52477223974/job/162342815565)
passed at 0e222c76d, which adds only the temporary verifier to 1e0c4ecb9.
It built both servers and the evaluation tools, checked the six manual
triggers and required all three loss inputs to default to false.
It checked artifact names, IDs, source runs, revision files, archive
digests and the Go pin before replay.

| Source | Run | Artifact | Revision |
|---|---|---|---|
| Disabled baseline | 52469385146 | 18122438473 | 1387ed94b |
| SDK defaults | 52470994884 | 18122958783 | bb8022cf4 |
| Mixed Go Worker | 52472788340 | 18124404732 | 5c07e37eb |
| Mixed Rust Worker | 52475061782 | 18124544678 | 4a1a5b806 |

The two controls each passed six recoveries separately. The 16 mixed
arms contributed 48 recoveries, 144 distinct closed runs and 16 matched
SQL reports. All 32 single-role comparisons matched, eight per role.
No routing differences were observed. The replay used temporary copies
for 55 targeted rejections. These comprised 16 omitted arms, 16 missing
roles, 16 implementation substitutions, two missing batch scopes, two
duplicate plan entries, two unexpected live directories and reversed
ledger order. Each had to fail for its expected reason. No services or
databases were started for the replay.

## Open cursor integration

On 4d5913e29 take **a29555613** and **0d08f4276**. The code integrates the
net change from 0835a0306 through f082af208 without the temporary triggers.
Keep the earlier recovery and combined branches at their tested revisions.
The launcher isolates open traversal from soak, application loss, activity
crash and closed cursor modes. The SDK passes the growing flag explicitly
at start and continue-as-new.

Each source has its own pinned all-Go control and one Go → Rust → Go
Frontend traversal. In the second traversal History stays on the
implementation shown below. Go Matching and system Worker remain fixed.
The Rust History workflow also uses Go History for its all-Go control.

| History during Frontend replacement | Source run | Artifact | Revision |
|---|---|---|---|
| [Go](temporal-sdk-open-cursor.md) | 52474439375 | 18126430068 | 4ad99b2c9 |
| [Rust](temporal-sdk-rust-history-cursor.md) | 52476418788 | 18126746884 | 4f5e9d7b8 |

For retained history validation set CANARY_OPEN_CURSOR=true and select
CANARY_RUST_HISTORY=false for the first source or true for the second.
Leave CANARY_CURSOR unset. Both use page size 17. The open traversal
ends before the finish signal. Go Frontend serves the final page.
This does not cover History replacement, appends racing that page or
a gap larger than a single fetch.

[Actions 52478777611, job 162347880419](https://github.com/auenkr/temporal-rs/actions/runs/52478777611/job/162347880419)
passed at c350457f0, differing from a29555613 only by a temporary
validation workflow. It built both servers and evaluation binaries,
checked formatting and verified all eight workflows were manual only.
It checked artifact names, IDs, source runs, embedded revisions, Go pins
and archive digests for both open sources, the earlier closed cursor
source and the four application recovery sources.

Each open source passed 18 closed runs and 54 public rejection controls.
Both traversals in each source had settled lengths 328, 332 and 336,
final open page IDs 312–336 and 361 events after closure. The handoffs
resumed at 57 and 142. All four retained SQL summaries matched their
namespaces and reported 15 rejected mutations each. The two swapped
History settings failed with history fallback. Rust History with open
mode disabled also failed for the expected reason.

The closed cursor replay passed 48 public controls. The recovery replay
again passed 32 single-role comparisons and 55 matrix rejections.
The validation job used retained evidence without starting servers
or querying databases. The source runs establish the service behavior.
Exclude the temporary replay branch from integration.

## Public batch cancellation with explicit targets

On 0d08f4276 take **095d7fe2a**, **74e48d96f** and **28c4aef1a**.
These adapt 9f56d4615 and c560c38fe to the existing manual suite.
The [source comparison](worker-batch-public-cancel.md) used
[52478162903](https://github.com/auenkr/temporal-rs/actions/runs/52478162903),
artifact 18127211521 at 728b9b58e. The system Worker changes between
gggg and gggr. Frontend, History and Matching stay on Go. The SDK
application polls its own queue separately from the batch job.

The launcher keeps the batch case separate from the live, recovery,
cursor and soak cases. The ordinary SQL path still requires three runs
and two current pointers per root, with completed current executions.
Only the stopped batch path allows canceled current executions and the
system job queue. It expects five workflow histories per arm, including
the batch job and control. Held snapshots use their existing path.

[Actions 52480420256, job 162353341189](https://github.com/auenkr/temporal-rs/actions/runs/52480420256/job/162353341189)
passed at 521c5d57a, which added only a temporary verification workflow
to 74e48d96f. The job built both servers and the evaluation programs,
checked formatting and verified all nine manual-only triggers. The
replayed public comparison matched the saved result. Both Workers
canceled three requested runs with zero errors, left the control
untouched and passed six rejection checks apiece. Both retained SQL
logs reported five executions, current pointers, histories and visibility
rows, with three canceled and two completed. The integrated checker
rejected a batch invocation with held snapshot arguments.

Across 15 retained sources the job also replayed the static, live, soak,
history, cursor and recovery checks. Fourteen sampled ledgers loaded
at their expected root count and rejected the opposite soak setting.
This was a build and artifact replay. No new service runs or SQL reads
were performed. Query selection is separate from this revision.

## Optional visibility query follow-up

On 28c4aef1a take **1bd9c4fd1**, **527b32266** and **ed29bd780**. These
integrate f6b970303 and dd5727aa5 while keeping the launcher exclusions.
The visibility_query input defaults to false. Its [source run](worker-batch-public-query.md)
was 52479929192 at feaedc36e, artifact 18128585729. Retain the Go
Frontend log, hostname, preflight pages, public records and SQL summaries.
The query workflow uses an observation overlay on the pinned Go Frontend
to record the Worker listing exchanges. Explicit mode builds without it.
The query matches three namespace-prefixed targets and excludes both
the control and the similarly named targetX-1.

[Actions 52481743367, job 162357755694](https://github.com/auenkr/temporal-rs/actions/runs/52481743367/job/162357755694)
passed at 0103c53da, which added only a temporary verifier to 527b32266.
The job built the observer overlay and integrated programs, checked
manual triggers and replayed both artifacts. Both public comparison
files matched. Each Worker passed six controls per mode. Rust requested
two rows and followed the cursor for the third. Removing the continuation
was rejected. Go requested 1000 rows and got three at once, so this
run does not establish Go Worker continuation. Both public replays and
all four SQL ledger checks rejected the opposite mode before any database
access. Each retained query SQL summary covered six executions, current
pointers, histories and visibility rows, with three canceled and three
completed. No services or databases ran in this replay. The later
Frontend page-cap experiment is separate.

## Namespace-capped query integration

On ed29bd780 take **f85436bcc**, **b835b6a88** and **8ea94de00**. These
include 4840830ea and 9a9a17790 once. The original explicit-target
mode remains the default. visibility_query selects the uncapped query
with a Rust Worker page-size override. capped_query implies query mode
and takes precedence when both inputs are true. It leaves both Workers
at their default request size and limits the Go Frontend to two rows
in the disposable namespace. Keep visibility-cap.yaml and the observed
Frontend log alongside the application evidence.

The [source run](worker-batch-public-pages.md) was 52481579821 at
3a33775c5, artifact 18128795583. The two other inputs were the explicit
and query artifacts above. Only the system Worker changes implementation
in each comparison. This evidence does not cover Rust Frontend pagination.

[Actions 52483060193, job 162362203029](https://github.com/auenkr/temporal-rs/actions/runs/52483060193/job/162362203029)
passed at 31ed1d55e, adding only the temporary replay workflow to
b835b6a88. It built the evaluation tools and both servers with the
Go Frontend observer, checked all nine manual triggers and both false
input defaults, and verified archive digests, revisions and Go pins.
All three comparisons reproduced the retained results and six SQL
summaries. In capped mode both Workers requested 1000, received two
rows and followed the exact cursor for one more row. Both rejected a
removed continuation.

All three public comparisons and six SQL ledger checks rejected the
opposite target selection. Additional controls rejected cap without
query, capped evidence read as uncapped, a cap from another namespace
and missing effective-size observations. Eleven launcher invocations
rejected invalid configurations before startup, including the prior
mode exclusions and a non-Worker service mix. The replay ran no
services and queried no databases. The original jobs supplied SQL
evidence. Exclude the temporary replay branch from integration.

## History ownership and append recovery

On 8ea94de00 take **fb9a1319e** and **1adadcb3f**. The first integrates
the net change from f082af208 through c48902727. Skip the individual
development triggers. The live launcher preserves both held SQL hooks
and the existing activity and signal-wait checks. The new modes use
their own cursor evidence. They exclude held SQL, ordinary crash mode
and fixed Rust History. All three start with their own all-Go control.

| Source | Run | Artifact | Revision | Frontend during History replacement |
|---|---|---|---|---|
| [Graceful](temporal-sdk-history-swap-cursor.md) | 52478463017 | 18127102875 | 299b331b3 | Go |
| [SIGKILL after settlement](temporal-sdk-history-crash-cursor.md) | 52480614753 | 18127128435 | 940a906da | Rust |
| [In-flight signal](temporal-sdk-append-boundary.md) | 52482991118 | 18129491235 | cf90f83d1 | Rust |

All three use CANARY_OPEN_CURSOR and CANARY_SWAP_HISTORY. The abrupt
cases add CANARY_CURSOR_CRASH. Only the last adds CANARY_APPEND_FAULT.
The source fixture blocked the first Go insert before killing History.
Rust retried with the same request ID and added one signal. The second
fault withheld the commit reply from Rust after persistence. Go retried
with the same request ID and added no second copy. Each settled request
had one signal and one deduplication row. This covers one direction per
boundary. Reverse directions and database loss are outside this revision.

[Actions 52484851649, job 162368158114](https://github.com/auenkr/temporal-rs/actions/runs/52484851649/job/162368158114)
passed at 46c38e6da, adding only the temporary verifier to fb9a1319e.
It built the servers and tools and checked twelve manual triggers.
The three new sources each passed 18 closed runs with 54, 62 and 70
public or fixture rejections respectively. All six retained SQL reports
matched the expected namespace and counts. Each traversal resumed at
57 and 142, reached 336 open events and closed with 361. The append
case showed 328 and 336 events before the respective retries.

The 20-source replay also exercised the earlier Frontend, live, static,
soak, application loss and batch controls, including the eleven batch
launcher exclusions. Eight further invalid History configurations were
rejected before startup. The job used retained artifacts only and did
not start a cluster or query a database.

## Six-page batch cancellation

On 1adadcb3f take **2133f0506**, **db49000c8** and **e3618e35e**. These
include 7ba448cfd and 4b2d49ad8 once. The [source run](worker-batch-public-chain.md)
was 52483446917 at ed51fd6ac, artifact 18129296447. Explicit targets
remain the default. chain_query implies both query and cap and takes
precedence over the smaller cases. For replay use CANARY_BATCH_QUERY,
CANARY_BATCH_CAP and CANARY_BATCH_CHAIN together. Retain the Frontend
observations, namespace settings and canceled-count samples.

Both Workers requested 1000 rows and received five two-row pages followed
by one row. The observed lower bounds on visible cancellations before
each fetch were 0, 0, 1, 3, 5 and 7. The first continuation has no
observed prior completion. These samples do not establish exact commit
times or a guarantee that previous pages finished before the next fetch.

[Actions 52501034724, job 162422733308](https://github.com/auenkr/temporal-rs/actions/runs/52501034724/job/162422733308)
passed on 923a627bb, which added only the temporary replay workflow
to db49000c8. It built the tools and servers, checked twelve manual
triggers and the three disabled batch options, verified the source
identities and archive digests, and reproduced all four comparisons.
The two six-page arms each passed six target and ownership controls
plus nine chain rejections. The two retained SQL reports each showed
14 executions, current pointers, histories and visibility rows, with
11 canceled and three completed. Both non-targets were preserved.

The replay rejected missing caps, mismatched ledger sizes and all
20 invalid launcher configurations before startup. It started no
services and queried no databases. SQL evidence belongs to the
original jobs. Do not integrate the temporary replay workflow.

## Reverse append and split transactions

On e3618e35e take **d518476a3**, **29d62cd1a** and this note. These
integrate 129d67e69 through 16e5bf3ba and c3be7e772 through 56c947633
without the source branch triggers. The original direction remains the
default. The reverse input starts Rust History behind Rust Frontend,
then replaces History with Go and back to Rust. The separate split
workflow starts Go History behind Rust Frontend. Both keep Matching
and Worker on Go.

| Mode | Run | Artifact | Revision | Additional flag |
|---|---|---|---|---|
| [Reverse](temporal-sdk-append-reverse.md) | 52484667839 | 18130046464 | 129d67e69 | CANARY_REVERSE_APPEND |
| [Split](temporal-sdk-append-split.md) | 52501166256 | 18136473633 | c3be7e772 | CANARY_SPLIT_APPEND |

Use the four original append flags plus exactly one additional flag
for these sources. Both together are invalid. The reverse trace shows
no request row or node at the first interruption and both at the
second. The split trace shows a node without a signal ID at both
interruptions. The exact retry requests each produced a single logical
signal. This evidence concerns the two controlled writes in each run.

The SQL checker maps columns by position. Held and stopped reads share
the same six-column query, including Tx and Prev. The held query keeps
its 65-row limit. Only the split History database takes the transaction
selection path. For nodes 329 and 333 the superseded transaction must
match the saved bytes and transaction ID at both observations. The next
batch must link to the selected retry. Ordinary event comparison still
checks the full selected history against the SDK.

[Actions 52503085302, job 162429682606](https://github.com/auenkr/temporal-rs/actions/runs/52503085302/job/162429682606)
passed at d2e30f0e3, which added only the temporary replay workflow
to 29d62cd1a. It built the integrated binaries and checked formatting,
13 manual-only workflows, the default forward direction and 23 retained
sources. Forward, reverse and split each passed 18 closed runs and 70
public or fixture controls. Their cursors resumed at 57 and 142. Wrong
directions, incorrect split evidence and incompatible flags were rejected.
The prior SDK, batch and launcher checks passed again.

TestRetainedNodes checked the six-field projection, decoded the two
saved interrupted nodes and compared transaction IDs and bytes before
and after death. The retained SQL log linked 1049435 to retry 2097154
and 2097165 to retry 3145730, with both successor references pointing
to the retry. The six SQL mutation checks were verified from that log.
No fresh SQL was executed and no services were started. Database
reconciliation belongs to the source jobs. Separate experimental batch
handoff failures are outside this passing suite.

## Cold replay after split writes

On 0cda125b3 take **5891597a9** (runbook), **e9ce7b3f7** (manual
fixture through f9459f719) and **7c41fcb58** (History page fill).
Skip the last pick if 80767b680 or the equivalent Rust hunk from
ccfd5c385 is present. Only the public History read changes. It fills
pages across superseded storage transactions. Keep the experimental
batch handoff diagnostic separate.

The [source comparison](temporal-sdk-split-cold.md) used new server
and SDK processes on the existing databases. The integrated launcher
allows static rrrr in History transfer mode only for a verified cold
split reader. Both readers reuse the History manifest and skip namespace
registration. The ordinary all-Go control and live rggg interruption
retain their original guards.

| Source run | Artifact | Expected result under the integrated checker |
|---|---|---|
| 52503166233 | 18138250667 | Reject Rust empty intermediate pages 200 and 204 at size 1 |
| 52505142754 | 18137358631 | Match all Go and Rust page lengths for sizes 1, 3 and 17 |

[Separate focused tests](https://github.com/auenkr/temporal-rs/actions/runs/52506946736/job/162442800127)
at c9ad34b89 passed all four WorkflowApi cases. Restoring the single
read reproduced three failures involving empty intermediate pages,
continuation at exhaustion and short reads. The exact-limit case
passed both ways. Test-only pick 4b9b13812 remains separate.

[Actions 52506982407, job 162442919518](https://github.com/auenkr/temporal-rs/actions/runs/52506982407/job/162442919518)
passed at bdfec856, adding only the temporary verifier to 7c41fcb58.
It built the Go and Rust binaries, checked all 14 manual triggers and
replayed the previous 23 sources plus both cold archives with revision
and digest checks. The original trace failed as expected. The corrected
archive passed 18 closed runs and 82 public rejection controls. Both
readers took 220, 74 and 14 pages respectively. Only sizes 1 and 17
had empty terminal pages. SQL reports matched before and after both
reads, including selected transactions at nodes 329 and 333, six split
controls and 15 ordinary controls.

Both valid launcher arms reached the missing-manifest check. Mixed
readers, live readers, missing split or verification flags and ordinary
static rrrr transfer were rejected before startup. This was an archive
replay with no new services, database queries or live handoffs.

## Consolidated public SDK coverage on 91ec31a0e

From 145cf7647 take the coverage audit 91ec31a0e first. Then take
**1ea79c47c**, **83aa1175a**, **53945a17c**, **48d2e3838**,
**64f92e99f** and this documentation update. If reset through 48d2e3838
is already present, start at 64f92e99f. That pick incorporates the
manual trees through b5debd448 (local), 16ba44688 (search) and
5177fc776 (archive). Skip their individual implementation and trigger
commits. The original fourteen workflows are unchanged.

The shared launcher selects one dedicated mode before starting any
servers. It forwards CANARY_RESET_SIGNALS, CANARY_LOCAL_ACTIVITY or
CANARY_SEARCH_ATTRIBUTES to the application. The local worker subprocess
enters before namespace registration. Archival uses separate binaries.
The [runbook](sdk-canary-runbook.md) lists inputs and artifact names.

[Actions 52515228576, job 162470642261](https://github.com/auenkr/temporal-rs/actions/runs/52515228576/job/162470642261)
passed at 21f7cbfde with only the temporary verification workflow added
to 64f92e99f. The job checked 18 manual triggers, built both launchers,
both public clients and the SQL reader, and checked the SDK dependency
boundary. TestDedicatedMode exercised supported and invalid assignments.
The launcher rejected conflicting reset/search, local/soak and
search/batch flags before startup.

| Retained producer | Artifact | Check on the combined tree |
|---|---|---|
| [Reset](temporal-sdk-reset-signals.md) 52511267057 | 18139069739 | Two homogeneous arms |
| [Mixed reset](temporal-sdk-reset-signals.md) 52513178426 | 18142350828 | Three additional arms, five total with public and SQL identity controls |
| [Local](sdk-local-activity.md) 52512122806 | 18140692468 | Replayed four histories with the combined SDK code and compared both result files across stacks |
| [Search](sdk-canary-search.md) 52512927891 | 18142325748 | Four upserts and six list/count pairs per arm, retained SQL markers bound to run IDs |
| [Archive](sdk-archive-canary.md) 52512839799 | 18141244221 | Eight archived executions, 16 mutations and three primary SQL counts of zero per arm |

Each archive was checked against its producer run, SHA, name, digest,
embedded revision and pinned Go revision. No services started and no
SQL queries were repeated. The integrated checks do not establish a
fresh eighteen-workflow pass. Mid-attempt local loss and live search
and archive replacements are separate work. The [batch accounting
failures](cadence-canary-coverage.md#proof-and-limits) remain open.

## Combined live probes on 902d20460

Take **c7a49e537**, **9e045fa88**, **fe471f2c8** and this note in order.
If the live reset is already present through 9e045fa88, start at
fe471f2c8. The latter reconciles the local loss delta through d7974388a,
local History handoff through 7a80c18c2 and search replacement through
e3e1b654e. Do not also apply the source picks or temporary verification
triggers. The search cursor follow-up and archive replacement are separate.

| Mode | Original run | Retained artifact |
|---|---|---|
| [Live reset](temporal-sdk-reset-handoff.md) | [52516042085](https://github.com/auenkr/temporal-rs/actions/runs/52516042085/job/162473382122) | 18142522332 |
| [Local worker loss](sdk-local-loss.md) | [52513836138](https://github.com/auenkr/temporal-rs/actions/runs/52513836138/job/162465939794) | 18140824188 |
| [Local marker handoff](sdk-local-history-handoff.md) | [52515866332](https://github.com/auenkr/temporal-rs/actions/runs/52515866332/job/162472831777) | 18141904976 |
| [Search replacement](sdk-canary-search.md) | [52514745036](https://github.com/auenkr/temporal-rs/actions/runs/52514745036/job/162469012575) | 18143150525 |

The launcher rejects CANARY_LOCAL_LOSS without CANARY_LOCAL_ACTIVITY.
CANARY_LOCAL_HISTORY requires a clean application worker exit after the
marker and before replacing History. It cannot combine with loss.
CANARY_RESET_HANDOFF and CANARY_LOCAL_HISTORY each allow only gggg and
grgg. Both use held SQL checks but require distinct task queues, workflow
types and signal boundaries. CANARY_SEARCH_SWAP requires
CANARY_SEARCH_ATTRIBUTES and selects Frontend for gggg and rrgg, History
for grgg and rggg. Static and multi-step cursor flags remain separate.

[Actions 52518092326, job 162480298208](https://github.com/auenkr/temporal-rs/actions/runs/52518092326/job/162480298208)
passed at 7931f6ef9, adding only the temporary verification workflow.
It checked 21 manual triggers, formatting, both launchers and public
clients, SDK dependencies and the SQL reader build. TestDedicatedMode
and TestDedicatedModeOptions passed along with three pre-start flag
rejections. The verifier checked identities, revisions, Go pins and
digests of the four archives above and the preceding five sources.

The SDK replayed ten local histories (four graceful, four loss, two
marker handoffs) and matched both held marker prefixes per handoff.
Loss records showed no marker before reaping. Both reset directions
passed the public and held identity checks. All four search replacements
passed nine queries per arm with unchanged aliases. The job matched
retained SQL outputs without starting servers or querying databases.
It did not repeat the full service suite. The separate strict batch
accounting failures remain open.

## Expanded manual suite on 71d1cc65a

The combined code at `715b89130` adds the following five sources to the
previous nine. Use the net change from `71d1cc65a` when integrating.
From `8d9adeaa1` the timer is already present. Keep the temporary
verification workflow and intermediate push triggers out of integration.

| Source | Retained artifact | Evidence used |
|---|---|---|
| [Terminal timeout](sdk-timer-timeout.md) 52520383717 | 18144039595 | Two SDK histories, timer links, results, SQL receipts and negative controls |
| [Signal chain](sdk-signal-chain.md) 52519081839 | 18145010189 | Two parents, two children, structured payloads, signal links, SDK replay and SQL receipts |
| [Stable search](sdk-canary-search.md) 52516634404 | 18143800292 | Two Frontend transfers with three unchanged rows each |
| [Changing membership](sdk-canary-search.md) 52518403717 | 18144180895 | Go restart and both Frontend transfers with one newly matching closed row each |
| [Archive replacement](sdk-archive-frontend-swap.md) 52518267516 | 18143946725 | Two readers on each of four arms and three zero primary counts per arm |

Timer and signal chain each require an isolated homogeneous stack.
Search pages require typed search and search swap. Stable pages use
gggg and rrgg. Membership control uses gggg and writes to the frontend
database pair and directory. Membership swaps use gggg and rggg. In
particular rggg replaces Frontend for membership and History for an
ordinary search swap. The archive launcher keeps its own optional
`replace_frontend` input. Existing reset, local loss and local handoff
guards remain in place.

[Combined Actions check 52522067997](https://github.com/auenkr/temporal-rs/actions/runs/52522067997/job/162493732892)
passed at `a6dcb534e`, which adds only a temporary verifier to `715b89130`.
Actions checked 25 manual triggers, formatting, the five Go binaries,
public SDK dependencies, all three dedicated-mode tests and five
pre-start conflict rejections. It verified the producer run, commit,
name, digest, revision file and Go pin for 14 artifacts. The SDK replayed
ten local histories, four signal histories and two timer histories.
SQL evidence came from retained producer receipts. No server or database
ran in this check. The earlier strict batch accounting failures remain
open. Archive cursor transfer and live signal handoff are separate work.

## Consolidated handoffs and archived tokens on d0a8becae

Use the net change from `d0a8becae` through the documented tip. For a
base that already includes timer handoff and expiry through `0ad76cdc7`,
take `d2c0c60d1` and the documentation follow-up. Exclude intermediate
triggers and the separate verifier branch. The combined code includes
the following eight sources in addition to the earlier 14.

| Mode | Producer run | Artifact | Scope |
|---|---|---|---|
| [Pending timers](sdk-timer-handoff.md) | 52522949283 | 18146217196 | Two pending deadlines before and after replacement |
| [Offline expiry](sdk-timer-handoff.md) | 52526727130 | 18147891307 | Failed final comparison, recovered by retained validation 52528696732 |
| [Signal replacement](sdk-signal-history.md) | 52521403882 | 18144118745 | Parent and child histories and query checkpoints |
| [Child cancellation](sdk-child-cancel.md) | 52523200036 | 18146061501 | Three typed cancellations and an unaffected control |
| [Live child cancellation](sdk-child-history.md) | 52524920598 | 18146343307 | Five workflows across both History directions |
| [Normal parent close](sdk-parent-close-history.md) | 52526816778 | 18147302064 | Four children below the processor threshold |
| [Archived visibility](sdk-archive-cursor.md) | 52522585903 | 18145357065 | First list token across four Frontend replacements |
| [Archived events](sdk-archive-history-token.md) | 52524597535 | 18146811390 | First event token across four Frontend replacements |

The exclusive launcher modes use one History replacement on gggg and
grgg. Signal SQL reads two workflows and requires the exact two parent
signals before replacement. Child cancellation and parent close each
read five workflows, requiring four readiness signals in the parent.
Parent close additionally checks the pending child policies. Offline
expiry checks the second SQL sample while History is stopped. All other
handoffs keep their after-replacement checks. Archived visibility and
history transfers were verified as separate inputs.

The strict batch failures remain open. The first offline timer run
52524892041 failed its event-count check. Producer 52526727130 also
remains failed despite successful SDK replay and SQL verification.
Its corrected checker confirms a single fire, long cancellation and
either direct execution or explicitly linked sticky timeout recovery.
The archive visibility quota failure 52520715775 and the earlier
closed-client failure 52515229319 remain recorded in the source notes.

[Actions check 52529460368](https://github.com/auenkr/temporal-rs/actions/runs/52529460368/job/162518857838)
passed at `237808e48`, differing from `d2c0c60d1` only by the temporary
verifier. It checked 30 manual-only workflows, formatting, five binaries,
public SDK dependencies, four launcher guard tests and eight pre-start
conflict rejections. All 22 retained archives passed producer run, commit,
artifact ID, name, digest and Go pin checks. SDK replay covered 54
histories including 10 local, six static signal and timer, four timer
handoff, four live signal and 30 child-family histories. The verifier
checked saved SQL receipts and open prefixes. No new database queries,
server runs or service implementation changes were part of consolidation.

## Activity windows, parent-close processor and archive publication

Use the net change to `02466d9b7` from the last suite already present.
Start at `6706b1297` for the 30-workflow suite, `693d6e813` for static
windows or `b28bd44b8` for all five window modes. Take one range only.
The changes cover manual SDK workflows, eval clients, launchers, SQL
readers, Python checks and memory notes. No service patch is required.
The owner branches and temporary verifier commits should stay separate.

| Retained source | Artifact | What the comparison establishes |
|---|---|---|
| [Static](https://github.com/auenkr/temporal-rs/actions/runs/52530420321) | 18148569371 | 250 results with a 25-activity window |
| [Graceful](https://github.com/auenkr/temporal-rs/actions/runs/52532273593) | 18149214061 | History changes while callbacks wait |
| [Crash](https://github.com/auenkr/temporal-rs/actions/runs/52534517891) | 18148689663 | SIGKILL before releasing callbacks |
| [Offline submission](https://github.com/auenkr/temporal-rs/actions/runs/52536479368) | 18149954421 | Explicit completion submissions during the outage |
| [Lost reply](https://github.com/auenkr/temporal-rs/actions/runs/52539114751) | 18151758337 | Automatic SDK retry after commit, one durable result |
| [Processor](https://github.com/auenkr/temporal-rs/actions/runs/52530823545) | 18149605705 | Go system Worker processes three targets among eleven children |
| [Prepublication](https://github.com/auenkr/temporal-rs/actions/runs/52528105273) | 18147549141 | Opposite History publishes two archives per Frontend and History pair |

[Window evidence](sdk-activity-window.md) distinguishes completion RPCs
from callbacks and durable events. The [threshold test](sdk-parent-close-threshold.md)
keeps the system Worker fixed. The scoped Rust [relay](https://github.com/auenkr/temporal-rs/actions/runs/52539586640)
copied work into a test namespace. Both original system signals remained
unconsumed. This suite makes no automatic Rust processor claim.

Keep the [post-publication byte mismatch](https://github.com/auenkr/temporal-rs/actions/runs/52530634539)
open across all four arms. [JSON comparison](https://github.com/auenkr/temporal-rs/actions/runs/52533113184)
only established semantic equality. [Archive diagnostics](sdk-canary-archive-coverage.md)
remain separate from the [prepublication case](sdk-history-prearchive.md).
The original timer assertion failure (52526727130) and batch accounting
failure (10 reported for 11 cancellations) also remain recorded.

[Combined verification](https://github.com/auenkr/temporal-rs/actions/runs/52541403226/job/162559877594)
passed at `5370727d9`, which adds only the temporary verifier to
`02466d9b7`. Actions checked 33 manual triggers, formatting and builds
for five binaries, SDK dependencies, seven launcher tests and eight
pre-start rejections. It verified all 29 producer identities, archive
digests and Go pins, then replayed 88 SDK histories. The 34 additions
were 10 activity windows and 24 parent and child histories. All window
outcomes matched. Both threshold arms preserved open history prefixes
and SQL receipts. The four prepublication arms each recorded three
zero primary counts after deletion. This was retained verification only.
No servers were started or databases queried again.
