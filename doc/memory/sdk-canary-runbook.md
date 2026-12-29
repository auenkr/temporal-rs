# Run the public SDK canaries

Use **Temporal public SDK canary** first for a new revision. It runs all
16 static service combinations. For a specific regression, choose the
narrowest matching workflow below and check for an existing run with
the same commit and inputs before dispatching.

See the [Cadence case audit](cadence-canary-coverage.md) for verified behavior,
missing cases and the separate batch accounting failures.

## Before you run

Check [archive coverage and recovery](sdk-canary-archive-coverage.md) before
interpreting a completed traversal as a full census.

* This guide covers 35 manual workflows at `b3170d4d6`. The previous
  suite at `0cda125b3` lacks cold replay. The combined revision
  `bffe90552` has 12 and lacks cold replay, split append, reverse append and
  the six-page batch option. Check the selected ref before comparing runs.
* **Availability on 2026-12-29** — these files were absent from the
  default branch `main`. GitHub requires a workflow on the default branch
  for manual dispatch. Selecting a feature branch alone cannot enable it.
  Until registration, use [recorded runs and evidence](sdk-canary-manual-candidate.md).
* Once registered, use a repository account with write access. In GitHub
  **Actions**, select the workflow, choose **Run workflow**, select the
  intended branch, set the inputs and submit once. Record the resolved
  commit, inputs and run URL. Keep the same revision for comparisons.
* Use GitHub Actions only. Each job needs an Ubuntu 24.04 runner, Docker,
  checkout access including the Go submodule and dependency downloads.
  The workflow supplies disposable PostgreSQL 17.5, builds Go and Rust
  and checks Go SDK v1.51.0 and server
  pin `6f1263af4e13f70502187053004d4680d582e043`. Allow up to 45 minutes
  per job. Archival uses a separate launcher and a default Rust build.
  No external cluster, database or production credentials are needed.

## Choose a baseline and artifact

Arm letters are **Frontend, History, Matching, system Worker** in that
order. `g` means Go and `r` means Rust. Compare with `gggg` in the same
run when available. For mixed application loss, pair the two eight-arm
runs and compare configurations differing only in the last letter.
The application always uses the Go SDK. A system Worker change and an
application worker crash exercise different processes.

All inputs are booleans, initially false. Leave unlisted inputs off.
Each workflow file is under [workflows](../../.github/workflows/) and
uses its default artifact name plus `.yml` as the filename, except for
artifacts starting with `sdk-`, whose files add the prefix `temporal-`.

| GitHub Actions workflow | Default comparison | Default artifact |
|---|---|---|
| Temporal public SDK canary | 16 static mixes, three roots each | `temporal-sdk-canary` |
| [Temporal SDK reset across signals](temporal-sdk-reset-signals.md) | Two homogeneous arms, forked histories and SQL pointers | `temporal-sdk-reset-signals` |
| [Temporal SDK reset after History replacement](temporal-sdk-reset-handoff.md) | Swap History in both directions after two signals and before reset | `temporal-sdk-reset-handoff` |
| [SDK local marker History handoff](sdk-local-history-handoff.md) | Swap History after the marker and before the replacement application worker starts | `sdk-local-history` |
| [SDK parallel retries with heartbeat progress](sdk-parallel-retries.md) | Failure recovery, heartbeat redelivery and terminal heartbeat details | `sdk-retry` |
| [SDK retry progress across History replacement](sdk-retry-history.md) | Hold activity polls through SQL and Describe. Early starts remain unresolved. | `sdk-retry-history` |
| [SDK sliding activity window and paginated replay](sdk-activity-window.md) | 25 outstanding activities, 250 results and two history traversals | `sdk-window` |
| [SDK activity window across History handoff](sdk-activity-window.md) | Replace History with the first 25 callbacks held | `sdk-window-history` |
| [Temporal SDK terminal timeout and timers](sdk-timer-timeout.md) | Typed terminal timeout, one fired and one canceled timer | `temporal-sdk-timer` |
| [SDK parent and child signals](sdk-signal-chain.md) | Three signal routes, structured echo and two query phases | `sdk-signal-chain` |
| [SDK parent and child signals across History replacement](sdk-signal-history.md) | Both directions at child readiness | `sdk-signal-history` |
| [SDK child cancellation propagation](sdk-child-cancel.md) | Three typed cancellations and a surviving sibling | `sdk-child-cancel` |
| [SDK child cancellation across History handoff](sdk-child-history.md) | Both directions with four children ready | `sdk-child-history` |
| [SDK parent close across History handoff](sdk-parent-close-history.md) | Default, terminate, request cancel and abandon | `sdk-policy-history` |
| [SDK above-threshold parent close across History handoff](sdk-parent-close-threshold.md) | Eleven children, three processor targets, eight abandoned controls, fixed Go system Worker | `sdk-policy-threshold` |
| [Temporal SDK pending timers across History replacement](sdk-timer-handoff.md) | Two pending timers in both directions | `temporal-sdk-timer-handoff` |
| [Temporal SDK filtered visibility cursor across Frontend replacement](sdk-canary-search.md) | Stable membership across both Frontend swaps | `temporal-sdk-search-pages` |
| [Temporal SDK visibility membership changes across Frontend replacement](sdk-canary-search.md) | One new match after page one, with Go restart control | `temporal-sdk-search-membership` |
| [Temporal SDK search across service replacement](sdk-canary-search.md) | Four Frontend or History changes with stable typed aliases | `temporal-sdk-search-swap` |
| [SDK local activity restart and replay](sdk-local-activity.md) | Local choices, retry markers, remote echo and offline replay | `sdk-local-activity` |
| [Temporal SDK search attributes](sdk-canary-search.md) | Typed aliases, filtered membership, counts and SQL | `temporal-sdk-search-attributes` |
| [Public SDK history and visibility archival](sdk-archive-canary.md) | Four Frontend and History pairs, local filestore after primary deletion | `temporal-sdk-archive` or [replace_frontend](sdk-archive-frontend-swap.md) for `temporal-sdk-archive-swap` |
| Temporal live SDK rollback | Graceful Go → Rust → Go for each role during signal wait | `temporal-sdk-live` |
| Temporal bounded SDK soak | 120 roots per homogeneous arm, visibility pages and backlog samples | `temporal-sdk-soak` |
| SDK application worker crash recovery | Kill attempt one, recover on a fresh application PID with sticky and eager disabled | `temporal-sdk-app-loss` |
| Public workflow batch cancellation | Three explicit targets, one untouched control, Go vs Rust system Worker | `temporal-worker-batch-cancel` |
| Temporal public SDK long history | Closed history with page hints 3 and 17 on both homogeneous arms | `temporal-sdk-long-history` |
| Temporal SDK Frontend cursor transfer | Four graceful Frontend changes on a closed predecessor | `temporal-sdk-frontend-cursor` |
| Temporal SDK open cursor transfer | Two settled appends across Frontend changes with Go History | `temporal-sdk-open-cursor` |
| Temporal SDK open cursor with Rust History | Same traversal with fixed Rust History against all-Go control | `temporal-sdk-rust-history-cursor` |
| Temporal SDK open cursor across History replacements | Graceful History changes behind Go Frontend | `temporal-sdk-history-swap-cursor` |
| Temporal SDK open cursor after History SIGKILL | Abrupt History loss after settled appends behind Rust Frontend | `temporal-sdk-history-crash-cursor` |
| Temporal SDK in-flight append recovery | Interrupt Go before insert and Rust after commit | `temporal-sdk-append-boundary` |
| Temporal SDK history node before mutable state | Interrupt each History owner between node commit and signal-ID persistence | `temporal-sdk-append-split` |
| Temporal SDK cold split replay | Repeat the split interruption, then read the same databases with fresh all-Go and all-Rust clusters | `temporal-sdk-split-cold` |

## Optional inputs

Only the following six workflows take inputs. For each row enable the
named option unless the row calls for a combination.

| Workflow | Input | Effect and artifact |
|---|---|---|
| Activity window handoff | [crash_history](sdk-activity-window.md) | SIGKILL with 25 callbacks held, `sdk-window-crash` |
| Activity window handoff | [submit_offline](sdk-activity-window.md) | Send 25 completions while History is down, implies crash and requires retained baseline 18148689663, `sdk-window-submit` |
| Activity window handoff | [lose_reply](sdk-activity-window.md) | Withhold a committed reply through SIGKILL, implies crash and excludes offline submission, `sdk-window-loss` |
| Timer handoff | `expire_offline` | Stop through the short deadline, `temporal-sdk-timer-expiry` |
| Archive | [transfer_cursor](sdk-archive-cursor.md) | Transfer the first archived visibility token, `temporal-sdk-archive-cursor` |
| Archive | [transfer_history](sdk-archive-history-token.md) | Transfer the first archived event token, `temporal-sdk-archive-history` |
| Archive | [replace_history](sdk-history-prearchive.md) | Replace History before publication, exclusive with all Frontend options, `temporal-sdk-prearchive` |
| Reset across signals | `mixed` | Add grgg, rggg and rrgg to gggg and rrrr, `temporal-sdk-reset-mixed` |
| Local activity restart | `loss` | Kill the first worker before the marker is durable, same `sdk-local-activity` artifact |
| Live rollback | `open_sql` | Graceful held snapshots, same default artifact |
| Live rollback | `crash` | SIGKILL during signal wait, `temporal-sdk-crash` |
| Live rollback | `activity_crash` | SIGKILL during attempt two, implies crash, `temporal-sdk-activity-crash` |
| Live rollback | `crash_open_sql` | Add to either crash option for held snapshots, same crash artifact |
| Application loss | `sdk_defaults` | Both homogeneous arms with sticky and eager tracing, `temporal-sdk-app-defaults` |
| Application loss | `mixed` | SDK defaults, eight Go system Worker arms, `temporal-sdk-app-mixed` |
| Application loss | `rust_worker` | SDK defaults, eight Rust system Worker arms, `temporal-sdk-app-rust-worker` |
| Batch cancellation | `visibility_query` | Three of five selected, Rust Worker requests two rows, `temporal-worker-batch-query` |
| Batch cancellation | `capped_query` | Both Workers request 1000 with Frontend cap two, `temporal-worker-batch-pages` |
| Batch cancellation | `chain_query` | Eleven of thirteen selected over six capped pages, `temporal-worker-batch-chain` |
| In-flight append | `reverse` | Interrupt Rust before insert and Go after commit, `temporal-sdk-append-reverse` |

Never combine `open_sql` with a crash option. `crash_open_sql` requires
`crash` or `activity_crash`. Activity takes precedence over signal wait.
For application loss, `rust_worker` implies `mixed`, which implies
`sdk_defaults`. For batches, `chain_query` implies `capped_query`, which
implies `visibility_query`. Only the most specific artifact is uploaded.

## Read results and preserve failures

1. Check the job conclusion and first failing step. Download the artifact
   from the run summary within seven days. Upload is attempted even on
   failure. A partial archive or missing check leaves that claim unverified.
2. Match `revision`, `go-revision` and `binaries.sha256` to the run. Check
   `summary.txt`, each arm's `before.json` and `after.json`, histories and
   visibility. Read `<arm>/sql-check.txt` for static and application loss,
   or `sql-<arm>.txt` for the other workflows. For cold replay, compare
   `sql-before-cold.txt` against both `sql-cold-gggg.txt` and
   `sql-cold-rrrr.txt`. The separate control uses `sql-gggg.txt`.
   PostgreSQL stays running. For held reads inspect
   `live/`. Local activity uses per-arm logs, callback files and result files
   without SQL for both restart options. The separate local History handoff
   adds open snapshots and `<arm>/closed-sql.txt`. Archive SQL reports contain three zero counts per arm.
   A passed rejection control means the checker rejected altered
   evidence. Artifact replay cannot repeat the original database reads.
3. Record public outcomes, SQL results and strict gate failures separately.
   Keep the failing SHA, inputs, job, artifact and exact discrepancy.
   Compare the same Go control before attributing a difference to Rust.
   A successful canary does not override a failed strict suite.

**Known separate failure.** The experimental batch Worker [handoff](https://github.com/auenkr/temporal-rs/actions/runs/52501088995)
and [same-language restart](https://github.com/auenkr/temporal-rs/actions/runs/52502555853)
reported ten successes for eleven canceled targets, including Go → Go.
The eleven-success gate remains failed despite matching histories and SQL.
Neither experiment is a selectable input here. The passing static chain
keeps its Worker alive and cannot clear that failure. See the
[checkpoint and target evidence](worker-batch-count-parity.md) for the
missing contribution and the pinned Go control.

These bounded checks leave sustained capacity and the possibility of duplicate
deliveries unresolved. Sticky delivery alone cannot prove a cache hit.
Batch comparisons keep Frontend, History and Matching on Go. Cursor tests
cover the documented interruption points and page sizes only.
