# Standard binary and isolated Worker startup

Go pin `6f1263af4e13f70502187053004d4680d582e043` includes Worker in
`temporal.DefaultServices` and accepts `start --service worker` without a
Worker namespace selector. Its service starts membership, system and
per-namespace managers and configured background processors. The Rust CLI
lists the same default roles but historically rejected Worker unless built
with `worker-batch` and given a runtime selector.

The standard Rust binary now supports the same role command **only for
explicit isolated batch scope**. Set `TEMPORAL_WORKER_BATCH_NAMESPACE` to
`evals-` followed by a canonical lowercase non-nil hyphenated UUID. The
Worker's advertised membership address must be loopback and its default
SQL store must use the existing isolated TCP endpoint check. The optional
batch page size retains the existing bounds. The legacy fixture's
`TEMPORAL_WORKER_FRONTEND_URL=http://127.0.0.1:7233` is tolerated and does
not redirect the shared RPC client. Other Worker overrides are rejected,
including journal, deployment, replication, global and restore controls.

Use a disposable cluster with a dedicated namespace and one externally
controlled owner. Address and name checks cannot prove other pollers are
absent or validate every peer. The manager filters on the exact namespace,
checks placement and runs dummy plus dynamically enabled batcher and scheduler
components. It uses the existing system namespace verification, readiness,
health and shutdown path. No shared system polling or automatic recovery is
enabled. Broader scoped modes still require the feature build. Unscoped
default startup remains blocked pending full Worker parity.

## Same-revision evidence

Both runs used `1c7efb4cef2917bd91f999b1d7704c17882d0c58` atop
`3885078e7`. Branch triggers selected the following modes explicitly during
verification. Both workflows returned to manual dispatch afterward.

* [Standard startup and swap](https://github.com/auenkr/temporal-rs/actions/runs/53147662944)
  corresponds to `worker-batch-swap.yml` with `standard_worker=true`.
  Formatting and 21 Rust CLI and Worker tests passed. The binary refused
  missing scope, temporal-system, evals-*, evals-a,b and default. Both
  directions matched the saved page token on attempt two, processed eight
  pages and fifteen targets with zero duplicates or skips, and linked the
  first replacement write to the blocked request. Go used the pinned role
  startup with fixture overlays for page size and request observation.
* [Fenced recovery](https://github.com/auenkr/temporal-rs/actions/runs/53147663032)
  corresponds to `worker-dual-handoff.yml` with `loss_window=true`. The
  feature build ran namespace runtime tests including the drain regression,
  then exercised explicit reaped-child resolution in both language directions
  and restoration orders. All four artifacts showed 12 denied resolutions,
  two fenced handovers, three distinct releases, 11/11 credits and two
  controls each. SQL verified eleven canceled and three completed per job.
  See [recovery assumptions](worker-dual-handoff.md). The standard binary
  does not provide the feature-only journal or private supervisor.

## Explicit multi-namespace startup

Pinned Go registers a namespace callback and a membership listener for its
per-namespace manager. Its normal Worker role has no equivalent requirement
to enumerate every namespace before startup. In the standard Rust binary,
set exactly one of the original singular selector or
`TEMPORAL_WORKER_BATCH_NAMESPACES`. The latter takes comma-separated
canonical `evals-<uuid>` names. The entire list fails on duplicates, empty
entries, whitespace, wildcards, system names or a conflicting singular
selector. The feature build rejects the new list. Loopback and override
checks continue to apply.

One manager watches the registry, so selected namespaces may be created
after the process starts. It shares the start budget and host admin quota
across names. Registrations and sticky caches are separate. Changing the
list requires a graceful stop, confirmed exit and a new launch. Removing a
name from scope leaves the namespace and its pending jobs intact.

[Focused Actions 53150264396](https://github.com/auenkr/temporal-rs/actions/runs/53150264396)
on `9ffcc7c9250b8b58b83757928402d5dd828e29d5` passed 22 Rust tests,
feature compilation, formatting and both existing 15-target checkpoint
swaps. Reproduce with the manual batch swap workflow and
`standard_worker=true`. The temporary branch trigger was removed.

* Rust PID 29336 served A and B as each was registered. After its graceful
  exit Rust PID 29479 served B and newly registered C. A's queued job had
  zero workflow and activity starts while B and C both completed.
* After confirmed exit, Go PID 29516 completed the queued job and another
  in B. Rust PID 29576 then served A and C. All four stops returned success
  and the source PID was gone before the next launch. Other service PIDs
  remained stable.
* Eight exact target histories each contained one expected signal. Each
  batch had one activity start and only the expected owner's task identities,
  including jobs reusing IDs across namespaces.

This covers restart-based selection and registry additions in an isolated
cluster. Live selector reload, namespace deletion, concurrent ownership,
automatic takeover and unrestricted system polling remain outside scope.

## Refresh inside an isolated Worker process

Go at `6f1263af4e13f70502187053004d4680d582e043` subscribes to namespace
state, membership, count and option changes in pernamespaceworker.go.
A zero count removes local allocation. Inactive, deleted and soft-deleted
namespaces are ineligible. Rust already subscribes to the count and options
and wakes on registry changes. Use `worker.perNamespaceWorkerCount` with an
exact namespace constraint to set zero and later one within the startup
allowlist. Wait for the namespace drain acknowledgement before assuming
polling has stopped. This acknowledgement is not process exit evidence.

The isolated runtime now cross-checks the registry's name mapping at
selection and launch, and pins the first eligible ID for each allowed name
in memory. A missing mapping grants nothing. A different ID under the same
name cannot inherit that process's permission. Changing the startup list
or authorizing a replacement namespace ID requires a fresh explicit launch.
This is a conservative restriction relative to Go's registry discovery.

[Actions 53152413175](https://github.com/auenkr/temporal-rs/actions/runs/53152413175)
passed on `abb1680b1009737f38ccd0dfb80713c6d3193329`. To repeat, select
`standard_worker=true` in the manual batch swap workflow. Only the first
disposable Rust Worker used a five-second dynamic config poll interval.

* PID 27015 picked up A and B after startup. With A drained, B completed a
  control while A's new job had zero workflow and activity starts. Returning
  A to count one completed that job on PID 27015. C stayed pending through
  both updates despite its positive count.
* PID 27239 served B and C only after confirmed exit and relaunch. A's
  removed-scope job remained pending until the next Go owner. The last
  Rust owner served A and C. All four owners exited cleanly in sequence.
  Ten exact-run histories each showed one expected signal and the two
  15-target crash swaps resumed their original tokens without skips or
  duplicates.
* The 23 passing Rust tests include stale ID and rebinding checks. Actual
  namespace deletion and recreation were not performed. The live test
  queued work after drain and did not interrupt an admitted operation
  during count reduction. Shared polling and automatic failover remain off.

## Live deletion, name reuse and restart authorization

A first-seen binding lasts for one process. A bare name on a restarted
Worker could previously bind a newly created namespace even when the
launcher intended the old ID. For a standard single-scope Rust Worker,
pair `TEMPORAL_WORKER_BATCH_NAMESPACE` with the optional
`TEMPORAL_WORKER_BATCH_NAMESPACE_ID` from the authorized registration.
Only canonical, non-nil UUIDs are accepted. Name lists and the feature
build reject this pin. The pin seeds the existing identity check at
selection and launch. A mismatch leaves the process available but no
runtime for that scope. Process health does not prove polling.

[Actions 53154217631](https://github.com/auenkr/temporal-rs/actions/runs/53154217631)
passed at `86427e48b72e194dd2b572c680d09c9ff880d6f5`. Repeat the manual
batch swap workflow with `standard_worker=true`. The run also passed
24 Rust tests, the feature check, both checkpoint swaps and the in-process
refresh comparison. The disposable fixture used one name across three IDs.

1. Rust PID 27042 started before registration. Its 20-target batch had
   two credits and a 170-byte persisted page token when the fixture
   requested public soft deletion by ID. After observing the runtime drain,
   the fixture checked the exact name, ID and soft-deleted state and used
   the pinned Go persistence manager to delete that metadata row. This
   intentionally leaves old execution and visibility data in the disposable
   stores and requires no second owner.
2. The same process refused ID two. Both the old batch run and old target
   run returned NotFound in the new namespace. Reusing workflow and job
   names left the new job with no workflow or activity starts, even across
   a restart pinned to ID one. An explicit launch pinned to ID two completed
   the one-target job with one fresh signal on attempt one.
3. After Rust exited, the pinned Go Worker handled public DeleteNamespace
   for ID two's name, including the rename. The fixture delayed asynchronous
   reclamation by an hour. Go exited before registration of ID three.
   Old run lookups again failed. A Rust launch pinned to ID two refused
   ID three. The explicitly started Go owner then completed the new job
   on attempt one with exactly one expected signal. All six Worker processes
   exited cleanly and were reaped sequentially.

These checks cover identity isolation after observed drain. They do not
prove final reclamation or resumption of deleted work, nor safety of a
rename racing an in-flight RPC without external fencing. The first deletion
is a synthetic persistence intervention, not a Rust system deletion workflow.
Go lacks this Rust pin. Its authorization is external. A name-only Rust
restart still uses first-seen binding. Unscoped startup, shared polling and
automatic failover remain disabled.

## Public reclamation before same-name registration

The current standard Worker comparison replaces the earlier synthetic
metadata intervention and delayed cleanup. Use `worker-batch-swap.yml`
with `standard_worker=true`. The historical name-reuse experiment above
remains available at `2f1db22c5`.

[Actions 53156644375](https://github.com/auenkr/temporal-rs/actions/runs/53156644375)
on `108290023a7d72949f4626fd1e1e20d9bdfaad4b` established both public
deletion cycles with a test-local replay registry.
[Actions 53158331522](https://github.com/auenkr/temporal-rs/actions/runs/53158331522)
on `4a21dfcc4ef534a80e47159fc0c7ce62ac994713` repeated both cycles with
the reusable Rust verifier and negative controls. Both runs used pinned Go
`6f1263af4e13f70502187053004d4680d582e043` and sequential owners.

* The first Rust batch had two credits and a 170-byte page token. Public
  soft deletion by ID drained the isolated Worker. The launcher confirmed
  exit before starting Go. Public DeleteNamespace used zero delay. The
  parent only confirms a rename, so the test waits for the actual reclamation
  child and checks NamespaceDeleted, 21 successes and zero errors. The second
  generation followed the same public deletion sequence with two successes
  and zero errors. Neither cycle writes metadata directly.
* Before each registration, DescribeNamespace returned NamespaceNotFound
  for the prior ID, original name and tombstone. Both child links were
  followed by workflow and run ID. All three workflows completed. These
  assertions establish workflow-level reclamation, not physical media erasure.
* The three distinct IDs reused job and target names. Old exact runs were
  absent, stale Rust pins could not start tasks, and explicitly admitted
  Rust and Go owners each delivered one new signal on attempt one. No
  checkpoint or credit transferred.
* Rust `delete_namespace::replay_completed` registers all three workflow
  handlers in a private registry without providers. It checks commands
  and decoded terminal results. All six persisted histories replayed.
  The six altered results and six histories missing their terminal event
  were rejected. The 24 server tests, in-process refresh and both mixed
  checkpoint swaps also passed.

Go executed the live deletion operations. The Rust verifier does not poll
the system queue or execute side effects. Full Rust live ownership still
requires scoped page deletion, visibility verification and final metadata
activity providers plus safe routing. Shared polling, automatic failover
and startup defaults are unchanged.

### Live public deletion with a fenced Rust restart

[Actions 53162257805](https://github.com/auenkr/temporal-rs/actions/runs/53162257805)
passed on e881339f200532c7a5509f8efc6d4343369ead87 with Go
6f1263af4e13f70502187053004d4680d582e043. Select standard_worker=true
in worker-batch-swap.yml. The first attempt (53160841851) refused startup
because docker.yaml explicitly renders disabled SQL TLS. Check the enabled
flag while retaining exact loopback PostgreSQL store and namespace checks.

The public Go Frontend overlay routes only the named fixture to a private
queue while its marker exists. The eval-live-reclaim binary uses a separate
registry for three system workflows and their providers. The harness waits
for successful shutdown and PID disappearance before switching owners.
The default Worker has no new polling. No scanner cleanup runs in this path.

* Rust batch stopped after 2/20 with a 170-byte token. Live Rust PID 27284
  handled nine workflow tasks and both remote activities. History deleted
  20 targets and the batch execution. After the page child completed and
  the 40-second timer started, the harness verified the tombstone by ID,
  stopped that Worker and launched PID 27365. Its one workflow task finished
  reclamation with 21 successes and zero errors.
* The next generation used pinned Go deletion on its normal route with
  two successes and zero errors. Both generations lost their original ID,
  name and tombstone. Three distinct IDs reused the same name. Stale pins
  refused work and fresh Rust and Go batches had no duplicates or skips.
* Sentinel 4aaaa428-e738-48aa-ae7e-16bccb12a275 kept target-00 running
  as 01a2d201-6691-78d7-9522-f595ba786a61 during the interruption and
  after both deletions. A separate provider-free test replayed all six
  completed histories with terminal-result and incomplete-history controls.

Scope remains one authorized page at 100 RPS and an exact synthetic target
set. The restart tests persisted progress between execution deletion and
metadata removal. It does not establish mid-page crash recovery, mixed
language takeover of the same deletion run, pagination, CHASM, collision
handling, or safe shared queue ownership. Keep external fencing in place.

### Fenced mid-page namespace reclamation across languages

[Actions 53164445682](https://github.com/auenkr/temporal-rs/actions/runs/53164445682)
passed on 579af0406cdc0613a60280546a7a64ca9ad4fbbc with Go
6f1263af4e13f70502187053004d4680d582e043. Use worker-batch-swap.yml
with standard_worker=true. Each direction starts a fresh disposable namespace.
The Go build overlay selects only the deletion component on the private
queue and pauses before the second delete. The Go heartbeat ticker remains
unchanged. Rust now reports the Go result object and carries only SuccessCount
into the retry. It refuses missing retry details or a count inconsistent with
the page instead of treating missing rows as successes.

| Page workflow run | Attempt 1 | Attempt 2 | Final successes / errors |
| --- | --- | --- | --- |
| 01a2d216-0046-715e-8121-12b9082412e6 | Go 29289 | Rust 29394 | 21 / 0 |
| 01a2d216-7c18-72a2-b75a-0051a9893397 | Rust 29812 | Go 29850 | 21 / 0 |

In both cases DescribeWorkflowExecution reported one durable success and
zero errors from the first PID. The harness killed and reaped it and checked
/proc before replacement. Read-only PostgreSQL visibility observations with
both Workers down matched 20 distinct original workflow/run pairs after the
crash and zero after completion. The replacement owned the retried page and
the first empty-visibility check. Each unrelated sentinel kept its original
running execution. The separate three-generation recreation control denied
stale batch pins and reported zero duplicates or skips. Provider-free replay
checked all twelve histories, including altered and truncated controls.

This establishes mixed takeover on one page after a persisted heartbeat and
visibility convergence. A crash between a History deletion and the heartbeat
can still leave mismatched counts. No claim of recovery in that window,
multi-page support, CHASM deletion, concurrent ownership or stale deletion
task injection. The SQL observation is confined to the eval harness. No
production polling changes or scanner cleanup are required.

### Multi-page deletion before a durable heartbeat

[Actions 53166875376](https://github.com/auenkr/temporal-rs/actions/runs/53166875376)
passed on 2e8591dfa00365fd70af70113ad624225c59eed0 with pinned Go
6f1263af4e13f70502187053004d4680d582e043. The runner joined one Rust
match guard during formatting. This evidence commit includes that change.
Use worker-batch-swap.yml with standard_worker=true.

Each isolated test used 21 original workflow/run pairs, six rows per page,
one concurrent page activity and the private queue. The first owner finished
page one and blocked after History accepted the first removal on page two.
The harness observed the successful call marker and no heartbeat details
for attempt one. It killed and reaped the Worker and verified PID absence
before replacement. The independent read-only visibility check matched 14
original rows with both Workers down. Seven distinct requests had been made.

| Owners | Same deletion page workflow run through retry |
| --- | --- |
| Go to Go | 01a2d229-f2da-7afa-aa31-a48a76c429ec |
| Go to Rust | 01a2d22a-5f80-725e-957f-e568f7aadbc3 |
| Rust to Go | 01a2d22a-caf1-712a-b6d9-283d35275b84 |

All three histories showed four page schedules with distinct cursors
(initial empty and three SQL RunID boundaries). Only page two retried,
on attempt two under the replacement. Completed pages reported 6, 6, 6
and 2 successes. The final result was 20 successes and zero errors despite
21 distinct original delete requests, zero duplicates, empty visibility
and absent metadata. The retry cannot credit the seventh removal from a
missing heartbeat. This matches Go. Never infer success from missing rows.
The existing post-heartbeat controls each credited 21. Unrelated sentinel
runs survived, the separate stale batch pin control passed and all 21
histories passed provider-free replay and negative controls.

Rust now reads the requested visibility cursor for both local and remote
activities and returns the binary next token. Registration remains eval-only,
with a synthetic target allowlist, isolated PostgreSQL, private routing and
external fencing. This test does not cover concurrent pages, continue-as-new,
CHASM, stale visibility cleanup, unrestricted page sizes, or production
shared-queue registration. Request counts measure Worker calls, not transport
retries or physical storage erasure.
