# Reset rollout diagnostic

The isolated PostgreSQL eval in `evals/cmd/evals/workflow_reset_config.go`
calls `diagnoseReset` after History replacement and before either retry.
Use the [mixed History fixture](frontend-start.md#reset-deduplication-during-mixed-history-rollout)
with the initial disabled config. The replacement sequence is now default,
default, namespace off, namespace on, globally disabled, globally disabled.
The fixture runs both ownership directions.

`workflow_reset_diagnostic.go` uses the disposable Actions database guard
and one read-only transaction. It joins the expected successor to the
current pointer and checks the serialized state. A missing current row,
unreadable state or disagreeing creation IDs fails the check. The diagnostic
never submits a reset. The surrounding fixture deliberately issues two
same-ID retries after the observation to check actual behavior.

- `missing_evidence=true` means the current creation ID does not match the
  reset request or its event 1 entry is missing. Reconcile the current run
  and reset lineage before retrying. This conservative warning cannot prove
  a duplicate will occur. The server compares the creation ID.
- `writes_disabled=true` means the fixture configured the replacement to
  skip recording reset IDs on new successors. The diagnostic resolves this
  input from exported dynamic-config YAML. It does not query live hosts or infer
  the previous host's setting from persisted data.

A clean observation applies only to that successor at the time of the read.
The diagnostic neither locks the workflow against later changes nor repairs
older successors. Keep the default enabled across hosts.

## Verified combinations

[Focused Actions run 53048107777](https://github.com/auenkr/temporal-rs/actions/runs/53048107777)
passed on `ad7ebae79` with driver `0fc23c5eb`. Eight History swaps covered
32 workflows and 64 retries. Each job asserted four occurrences of every
warning pair across both Frontends and explicit and implicit targets.
Default means enabled through the empty server configuration.

| Initial | Replacement | Missing evidence | Writes disabled | Extra successors after two retries |
| --- | --- | --- | --- | ---: |
| Default | Default | No | No | 0 |
| Default | Disabled | No | Yes | 0 |
| Disabled | Default | Yes | No | 1 |
| Disabled | Disabled | Yes | Yes | 2 |

## Exported replacement configuration

`evals/cmd/evals/workflow_reset_export.go` expects a complete snapshot of
one replacement's file-based dynamic config and an exact namespace name.
The pinned Go YAML loader and namespace setting resolve the shared Go/Rust
key `history.enableResetWorkflowRequestIdDeduplication`. An explicit `{}`
uses the enabled default. A matching namespace overrides a global rule in
either order. The snapshot must be complete because an omitted setting in
a partial export is indistinguishable from an intentional default.

`replacement=unknown` stops the fixture before the swap and retries. Missing
files, empty documents, multiple documents, invalid values, duplicate scopes,
unsupported constraints and loader errors or warnings are inconclusive.
This is conservative even for unrelated loader warnings. Do not substitute
a static server config, environment dump or partial overlay. The snapshot
cannot establish whether a host actually reloaded a file.

The isolated `reset-export` namespace receives opposite overrides in
`reset-ns-off.yaml` and `reset-ns-on.yaml`. Both History binaries consume
these same files. Check creation IDs on fresh resets under each owner as
well as retry outcomes, since an already recorded ID can mask the write
setting. `TestResetExport` also checks fallback for the `other` namespace
and rejects ambiguous inputs without a server or database.

[Focused Actions run 53049100853](https://github.com/auenkr/temporal-rs/actions/runs/53049100853)
passed both jobs on `a970e47eb` with driver `a2d0ff089`. Twelve History
replacements covered 48 workflows and 96 retries. Both Go and Rust stored
IDs consistent with the default, global disable, namespace disable over
true and namespace enable over false. The other-namespace fallback was
checked by the Go resolver test only. No production endpoint was queried.

## In-process namespace changes

Use `EVALS_RESET_RELOAD=true` with the mixed held-update fixture instead
of the swap mode. In each isolated Actions job, copy `config/reset-ns-off.yaml`
to `$RUNNER_TEMP/reset-reload.yaml` and export that path as `DYNAMIC_CONFIG`
before `namespace-smoke`. The fixture atomically replaces only that temporary
file, enabling then disabling the `reset-export` rule while leaving the
global value true. `reset-control` has no override. Both embedded server
templates configure 60-second file polling.

`exported` describes the file just written. `applied` describes what History
stored on a fresh disposable reset. The eval checks the current successor's
creation ID against the reset and original start IDs about every five seconds.
These writes belong to the isolated test only. Never use a reset to probe
production. The read-only diagnostic still cannot observe a host's in-memory
configuration. A matching retry alone says nothing about reload because
the server checks the existing creation ID before evaluating a new write.

[Focused Actions run 53050403882](https://github.com/auenkr/temporal-rs/actions/runs/53050403882)
passed both jobs on `ff41c236d` with driver `c458b1250`. History and both
Frontends retained their PIDs. All four immediate observations showed the
old setting. Times below are the first matching observations after each
file rename, subject to sampling and RPC latency. They are not deadlines.

| History | Disabled to enabled | Enabled to disabled |
| --- | ---: | ---: |
| Go | 55.743 s | 60.776 s |
| Rust | 55.835 s | 61.001 s |

Neither service needed a restart for valid namespace edits at the existing
watched path. Allow for polling before relying on the export. A change to
the startup file path or poll interval was outside this test. The control
namespace stayed enabled. Across 32 same-ID retries, both owners preserved
previously recorded reset IDs after disable. Enabling did not repair missing
IDs. An older untagged successor was superseded once, then the next retry
reused the new tagged successor. Fresh disabled resets produced another
successor on each retry. No server change was needed.

## Original reset across two History replacements

Set `EVALS_RESET_CHAIN=true` alongside `EVALS_RESET_CONFIG_SWAP=true` and
`EVALS_MIXED_HELD_UPDATE=true`, starting with `config/dynamicconfig.yaml`.
The isolated fixture keeps the same four workflows per job through both
swaps. Each starts with a recorded reset ID under the enabled default.
The first replacement uses `reset-ns-off.yaml`, the second `reset-ns-on.yaml`.
An independent fresh reset checks the applied setting after each swap.

Each original request is retried through the opposite Frontend and then
its original Frontend at each stage. Both explicit base and current-run
targets are covered. The eval compares complete histories, checks the reset
fork and current pointer, and requires the original reset ID in the current
row, serialized state and event 1 request map. The only terminal event
expected is termination of the base at event 5. The successor must remain
running and the database must contain exactly two runs for that workflow.

[Focused Actions run 53051747157](https://github.com/auenkr/temporal-rs/actions/runs/53051747157)
passed Go → Rust → Go and Rust → Go → Rust on `6e5cf6af4` with driver
`0b361af83`. All 32 retries across eight original workflows returned the
original successor. Four fresh controls confirmed the settings. No extra
runs or terminal events appeared. This protection depends on the tagged
successor remaining current. The fixture does not establish deduplication
against a historical run once a distinct reset has superseded it.

## Delayed retry after a different run becomes current

Use `EVALS_RESET_LATE=true` with the mixed held-update and reset config
swap flags and the default enabled config throughout. Keep the original
explicit base, completed task event 4 and request ID A. Omitting the run ID
would target a different history after Continue-As-New, whose new run has
no completed task at that point. The delay here is a change of current run,
not an elapsed-time expiry.

`workflow_reset_late.go` exercises a second reset with distinct ID B and a
Continue-As-New command on the first tagged successor. Each job runs both
cases under a single History owner through Go Frontend, then repeats them
with two History replacements. The mixed case submits A via Go Frontend,
advances the workflow via Rust Frontend under the second owner, then sends
A via Rust and Go Frontends after the original implementation takes over
again. Every stage checks the current pointer, row count, serialized IDs,
event 1 request entries, terminal events and fork or continuation links.

[Focused run 53053606569](https://github.com/auenkr/temporal-rs/actions/runs/53053606569)
passed all eight cases on `1777aecbe` with driver `1991969f2`. The
[first attempt](https://github.com/auenkr/temporal-rs/actions/runs/53052768740)
read the continuation too early on both owners. Wait for its first task to
be scheduled before replaying A to account for Continue-As-New backoff.

Both single-owner controls and both mixed sequences produced four runs.
The base terminated at event 5. The first A successor either terminated at
event 6 after B or continued at event 8. The delayed A terminated the then
current B at event 6 or the continuation at event 3, and returned a fresh
running fork of the original base. Both A forks retained the same creation
ID. The intervening run kept B or its generated continuation ID. The next
immediate A returned the fourth run without changing history.

Even with the default enabled, a historical ID alone cannot protect a
later current run. After an uncertain reply, reconcile the current run
and reset lineage before retrying. A repeated explicit-base reset can
terminate newer work. Go and Rust agreed without server changes.

## Caller recovery when reset success is uncertain

The pinned API has no expected-current-run precondition for reset.
`TestResetGuardSurface` inventories the public request, `WorkflowExecution`
and the History wrapper. The Rust vendored workflowservice proto describes
`workflow_execution.run_id` as the base. The Go Frontend forwards it with
the namespace ID. `go/service/history/api/resetworkflow/api.go` obtains the
current run separately. `rust/crates/temporal-history/src/engine/reset.rs`
locks the current execution separately. Both compare the request ID to the
current creation ID. Event 4 validates the base reset point. Neither that
validation nor locking compares current to a caller-supplied expectation.
Post-reset operations apply to the new run. The stock controls demonstrate
that the original explicit base permits replacement of intervening work.

Add `EVALS_RESET_WITHHOLD=true` to the delayed retry fixture to exercise
`workflow_reset_withhold.go`. Keep a receipt keyed by the exact logical
request (namespace, workflow, base, reset point and request ID). If a
successful reply is known, retain its returned run ID even if a later
Describe shows a different current run. With no receipt, leave the outcome
unresolved and reconcile independently. A different current run cannot
prove the original reset failed. The harness simulates losing a successful
reply after decoding it and returns Unavailable to the caller. Only the
harness retains that ID to validate the experiment. This models a lost
response, not a network partition or a durable receipt store.

The opt-in recovery function can only call Describe. It never submits a
second reset, including after a read failure. A matching observation can
become stale immediately. Describe followed by reset still races another
writer. Withholding avoids a second mutation by this caller but does not
prevent another actor or an in-flight request from changing the workflow.
It can leave an uncommitted operation unresolved indefinitely. Treat a
subsequent intentional reset as a new decision about the current workflow.

[Focused Actions run 53054657242](https://github.com/auenkr/temporal-rs/actions/runs/53054657242)
passed on `69cbf926d` with driver `04b2a08bb` for Go, Rust and both mixed
sequences after either intervening action. Eight stock replays terminated
the intervening run and produced four runs. Eight receipt cases reported
`superseded` and eight dropped-reply cases reported `unresolved`. All 16
withheld cases retained three runs, unchanged histories and creation IDs,
and a running intervening execution. The experiment changes no server or
SDK behavior and makes no atomicity claim for the read.

## Public evidence after a lost response

Set `EVALS_RESET_ATTRIBUTE=true` in the delayed reset fixture. This selects
only lost replies and skips recovery reads before the intervening action.
No retry of the original reset is sent. `resetPublicEvidence` receives only
the original request and a reader exposing List, GetWorkflowExecutionHistory
and Describe. The harness separately checks its findings against the dropped
reply and SQL state. It waits for the known three disposable runs to appear
in visibility. That count is a test assertion, unavailable to a real caller.

The public `WorkflowTaskFailed` reset marker identifies the base, fork event
and new run. Its failure message can repeat across requests. Task-start
request IDs identify other operations. `WorkflowExecutionExtendedInfo`
exposes `request_id_infos` through Describe. The pinned schema documents
start requests there. Go's `service/history/api/describeworkflow/api.go`
and Rust's `temporal-history/src/engine/continuation.rs` populate it from
execution state. The fixture checks for an exact request ID mapped to an
unbuffered workflow start at event 1 on a matching reset fork. Neither
reason nor timing participates in selecting a match.

[Focused Actions run 53055892972](https://github.com/auenkr/temporal-rs/actions/runs/53055892972)
passed on `755cb4e06` with driver `390dbea40`. Eight lost replies covered Go,
Rust and both mixed History sequences. In all 16 reader checks, serialized
public histories lacked the original request ID. Describe matched exactly
the original tagged fork, including after Continue-As-New. The other reset
had the same reason and reset point but a different ID. An unrelated fresh
ID matched zero forks. All eight cases retained three runs with unchanged
histories and a running intervening execution. No original reset was replayed.

Treat this as corroboration for these pinned versions with tagging enabled.
The public schema does not promise reset receipts. A missing tag, delayed
visibility, expired run or incomplete page can hide a candidate. A repeated
ID can appear on multiple forks as demonstrated by the delayed replay test.
Even a single visible match cannot prove uniqueness across unseen runs.
Keep the no-replay decision for ambiguous outcomes. No history-only lookup
or current-run read provides an atomic precondition for a subsequent write.

## Negative public evidence checks

The attribution fixture also exercises `workflow_reset_negative.go`. The
reader has only List, History and Describe methods. The page case requests
one real visibility row and requires a continuation token. The other faults
alter cloned public responses only. They remove the current row or a
Continue-As-New parent without a token, remove the original request tag,
or give the other same-reason reset fork an identical event 1 tag. This
last case simulates two historical matches without issuing another reset or
changing persisted IDs. The earlier stock replay test separately established
that real repeated IDs can exist on different forks.

A partial page, missing base, missing current run or missing continuation
parent discards the observation. Zero or multiple matching forks produce no
candidate. A single observed candidate is diagnostic only. These consistency
checks cannot detect every silent omission, especially a historical sibling
with no visible reference. Public reads have no shared snapshot and the
no-replay decision remains in force even after a positive control match.

[Focused Actions run 53057700782](https://github.com/auenkr/temporal-rs/actions/runs/53057700782)
passed both jobs on `31c6491cc` with driver `3219deb85`. All 64 observations
remained unresolved across Go, Rust and both mixed sequences. Counts were
16 real partial pages, 16 omitted current rows, 16 missing tags, eight
missing continuation parents and eight duplicate matches. All eight lost
reply workflows kept three runs, unchanged histories and creation IDs, and
a running intervening execution. No automatic reset occurred. The
[first attempt](https://github.com/auenkr/temporal-rs/actions/runs/53056823459)
hit namespace visibility throttling. Pace the fixture's repeated list calls
by 400 ms and require each fault to take effect. Server limits are unchanged.

## Delayed PostgreSQL indexing of a historical fork

Use `EVALS_RESET_INDEX_DELAY=true` with the mixed held-update and reset
config swap flags and the default enabled setting. This mode keeps the
History owner fixed per job, with both Frontends live. In the disposable
Actions visibility database only, `workflow_reset_index.go` installs a
trigger scoped to a generated workflow ID. The first reset's visibility
writes receive a retryable PostgreSQL serialization error. A sequence
proves that a write reached the trigger despite transaction rollback.
After the first response the gate selects that run alone. Cleanup removes
the trigger, function, gate table and sequence.

Setup deliberately submits IDs A, B, A, C against the same explicit base
and event. Both A forks are historical and C remains current. The fixture
checks the real index before reading through each Frontend, removes the
gate and waits for the service to index the older A. It never inserts a
visibility row itself. The diagnostic uses only public reads. Independent
checks compare all five histories, the four terminated executions, the
running C fork, its current pointer and persisted event 1 request tag.

[Focused Actions run 53058724403](https://github.com/auenkr/temporal-rs/actions/runs/53058724403)
passed on `2935a28a8` with driver `a3a819143`. All four Go/Rust Frontend
and History pairings returned four visible rows and only the newer A while
the gate was active. The diagnostic reported `observed-only` despite the
complete page and visible base and current run. After service catch-up all
four pairings returned five rows, both A forks and `ambiguous`. No recovery
reset was issued. The C run and all histories were unchanged. This tests a
controlled retryable indexing failure, not a bound on visibility lag. A
single observation cannot prove uniqueness or authorize an automatic replay.
