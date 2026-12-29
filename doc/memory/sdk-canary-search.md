# Typed search attribute canary

On 2026-12-29 [Actions 52512927891](https://github.com/auenkr/temporal-rs/actions/runs/52512927891/job/162462939972)
passed at `f1bac62321cfdffdc4c13fc10fff8dfe925f4860`.
Each arm passed four upserts, 22 events and six list/count pairs.
The stopped databases confirmed both final values in all four runs.
Go assigned Keyword07 and Int02, Rust assigned Keyword01 and Int01.
Physical slots can differ across namespaces, so use each namespace's
persisted map to reconcile its public aliases.
[Artifact 18142325748](https://github.com/auenkr/temporal-rs/actions/runs/52512927891/artifacts/18142325748)
has seven-day retention. The branch-only verification trigger was removed
after this run. The test steps are unchanged.

The [manual workflow](../../.github/workflows/temporal-sdk-search-attributes.yml)
runs one public Go SDK v1.51.0 executable against four pinned Go roles
(`6f1263af4e13f70502187053004d4680d582e043`) and then four Rust roles.
Each arm has a fresh namespace and separate disposable PostgreSQL 17.5
databases. The launcher checks executable paths and role commands. The
checker binds the same process IDs to the namespace before and after.

The [Cadence probe](https://github.com/cadence-workflow/cadence/blob/1942827eba428917911824b8b701d0ff9861fb73/canary/searchAttributes.go)
upserts a keyword, waits two seconds and invokes an activity to list
workflows and fetch history. Here the [SDK client](../../evals/cmd/sdk-canary/search.go)
registers keyword and integer aliases through OperatorService. Two workflows
upsert red/1 and blue/2 and wait for a signal. Each exact filter must return
one matching workflow and run, both decoded values and the expected status.
Count must agree. Red/2 must be empty. After the signals, done-red/11 and
done-blue/12 must be visible as completed, with no old label or low score
remaining. Positive visibility observations can converge for up to 40 seconds
each. A failed open observation remains a failure even if closed reads succeed.

The [public checker](../../evals/scripts/check-sdk-search.py) requires 11
events per run, upsert links to workflow task completions 4 and 9, exact
typed values and final results. The [read-only SQL checker](../../evals/cmd/check-canary-sql/search.go)
restores physical field names using the persisted namespace mapping before
comparing complete event protobufs with history nodes. It also checks the
execution, current pointer, closed visibility and both final indexed values.

Scope excludes Elasticsearch, Cadence's time-window predicate, its activity
and timer path and a visibility latency guarantee.

## Live Frontend and History replacement

[Actions 52514745036](https://github.com/auenkr/temporal-rs/actions/runs/52514745036/job/162469012575)
passed all four arms at `49fffa09df392c94cf0cb5323228e9a0f2bfae68`
on 2026-12-29. Each arm passed four upserts, 22 events and nine list/count
pairs. SQL confirmed all eight histories, pointers and final values.
The initial Go Frontends assigned Keyword09 (gggg) and Keyword10 (grgg).
Both Rust Frontends assigned Keyword01. All assigned Int01. The aliases
survived replacement without re-registration.
[Artifact 18143150525](https://github.com/auenkr/temporal-rs/actions/runs/52514745036/artifacts/18143150525)
has seven-day retention. Only the isolated push trigger was removed from
the tested workflow.

The [separate manual workflow](../../.github/workflows/temporal-sdk-search-swap.yml)
keeps Go Matching and Worker running. Arm letters identify the initial
Frontend, History, Matching and Worker in that order.

| Initial | Replaced role | Final |
| --- | --- | --- |
| gggg | Frontend Go → Rust | rggg |
| rrgg | Frontend Rust → Go | grgg |
| grgg | History Rust → Go | gggg |
| rggg | History Go → Rust | rrgg |

Each arm starts two workflows and holds both after the first upsert.
The launcher checks executables and PIDs on both sides of the graceful
stop and restart. History replacement waits for the old ring member to
leave. The SDK repeats the two positive and one negative list/count checks
before signaling. Both open five-event histories must match the prefix of
the final histories. Both DescribeNamespace alias maps must equal the
mapping read from the stopped namespace database. The original closed
visibility, pointer and full history checks still apply.

These four transitions cover both directions per role with one fixed peer
per direction. They do not cover every peer combination, simultaneous
replacement or abrupt process death.

## Saved filtered visibility cursor

[Actions 52516634404](https://github.com/auenkr/temporal-rs/actions/runs/52516634404/job/162475375069)
passed both directions at `8eb7db6699ab358d6e2badd5e589a8b11bb22475`
on 2026-12-29. Both traversals returned 1/1/0 rows. Each arm also passed
12 list/count pairs, two filtered counts, six upserts and 33 events.
SQL confirmed all six histories and final rows. The Go-created namespace
retained Keyword06/Int02 and the Rust-created one retained Keyword01/Int01.
[Artifact 18143800292](https://github.com/auenkr/temporal-rs/actions/runs/52516634404/artifacts/18143800292)
has seven-day retention. The isolated push trigger was removed after verification.

The [manual pagination probe](../../.github/workflows/temporal-sdk-search-pages.yml)
uses only gggg → rggg and rrgg → grgg. The SDK starts red/1, blue/2
and green/3 in order and verifies all three open rows individually.
With page size one, `ProbeLabel IN ('red', 'green') AND ProbeScore >= 1`
must count two on each side of the Frontend swap. Blue is the intervening
nonmatch in descending start order.

The [SDK](../../evals/cmd/sdk-canary/search_pages.go) writes the public
ListWorkflow response before releasing the launcher. After replacement
it reads that file and passes the opaque token directly to ListWorkflow.
The checker compares each saved request with the preceding response,
including token bytes, namespace, query and page size. It requires green
then red with exact run IDs and typed values. Each full page supplies
a distinct cursor. The final empty page must have no continuation.
All three workflows stay open until the traversal finishes. Existing
alias, history, PID, closed visibility and SQL checks apply to all three.
This measures stable open results across a graceful restart. Concurrent
writes, expired tokens and other visibility backends remain untested.

## One newly matching execution between pages

[Actions 52518403717](https://github.com/auenkr/temporal-rs/actions/runs/52518403717/job/162481352467)
passed at `60be2826d3d9220df212a64fdff809eba53911e0` on 2026-12-29.
The pinned Go control and both cross-language restarts returned green,
red, completed done-blue and an empty terminal page. All observed the
new match exactly once. Each passed 12 exact list/count pairs, six
upserts and 33 events. Read-only SQL verified all nine histories,
current pointers and final visibility rows.
[Artifact 18144180895](https://github.com/auenkr/temporal-rs/actions/runs/52518403717/artifacts/18144180895)
has seven-day retention. The branch-only push trigger was removed.

The [membership workflow](../../.github/workflows/temporal-sdk-search-membership.yml)
keeps History, Matching and Worker on pinned Go. The directory named
`frontend` holds a Go → Go restart control, `gggg` holds Go → Rust and
`rggg` holds Rust → Go. Each uses its own database pair and namespace.
The public filter is `ProbeLabel IN ('red', 'green', 'done-blue') AND ProbeScore >= 1`.
Page one returns green while blue is excluded. After the restart, the SDK
rechecks the unchanged open rows, aliases and history prefixes. It signals
only blue, waits for its done-blue/12 completion and requires the filtered
count to advance from two to three before loading the saved token.

The [pinned SQL store](https://github.com/temporalio/temporal/blob/6f1263af4e13f70502187053004d4680d582e043/common/persistence/visibility/store/sql/visibility_store.go#L273-L337)
uses the token's query time and runs another selection. The probe checks
one insertion into the remaining result set, ordered after the open rows.
It does not test a removed match, a row moving ahead of the cursor,
concurrent changes during a request or a general consistency guarantee.
