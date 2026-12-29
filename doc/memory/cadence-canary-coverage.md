# Temporal manual canaries against the Cadence case list

**2026-12-29.** The 35 manual workflows cover all 15 reference
families to some degree. Twelve have equivalent observable checks and three
have partial coverage. Batch accounting after Worker loss remains failed.

## What was compared

See [archive coverage and limits](sdk-canary-archive-coverage.md) for the
strict byte failure and successful reads that can omit records during overwrite.

The [strategy](cadence-canary-strategy.md) pins Cadence Rust
[299022cdd](https://github.com/auenkr/cadence-rust/blob/299022cddd2c19a57335a9a58871443a2250fa66/evals/e2e/docker-drop-in/check_canary.py), whose Go
submodule pins [1942827eb](https://github.com/cadence-workflow/cadence/blob/1942827eba428917911824b8b701d0ff9861fb73/canary/sanity.go). The linked case names below
open that implementation. Its checker needs at least one completion per
enabled type, permits continued predecessors and rejects other required
closes. Expected cancellation or termination of nested targets is separate.

The Temporal snapshot is [b3170d4d6](https://github.com/auenkr/temporal-rs/tree/b3170d4d6b603cab2c63e612fe53efc4fad005a4/evals/cmd/sdk-canary)
with [35 manual workflows](sdk-canary-runbook.md), Go server
`6f1263af4e13f70502187053004d4680d582e043`, Go SDK v1.51.0 and disposable
PostgreSQL. The [root](../../evals/cmd/sdk-canary/main.go) combines
several behaviors. The [checker](../../evals/scripts/check-sdk-canary.py)
requires the planned run IDs, child and successor links, exact result,
event order and closed visibility. One continued root alone cannot pass.
The [earlier 14-workflow replay](https://github.com/auenkr/temporal-rs/actions/runs/52506982407/job/162442919518) at `bdfec8568`
checked manual triggers and retained evidence. Live comparisons below
come from their own revisions. No single run exercised this entire snapshot.
The [combined launcher check](https://github.com/auenkr/temporal-rs/actions/runs/52515228576/job/162470642261)
verified the 18 manual triggers and replayed five retained archives.
The [live consolidation check](https://github.com/auenkr/temporal-rs/actions/runs/52518092326/job/162480298208)
verified 21 manual triggers and nine archives without new service runs.
The [expanded launcher check](https://github.com/auenkr/temporal-rs/actions/runs/52522067997/job/162493732892)
verified 25 manual triggers, 14 archives and 16 offline SDK replays.
The [consolidated launcher check](https://github.com/auenkr/temporal-rs/actions/runs/52529460368/job/162518857838)
verified 30 manual triggers, 22 artifacts and 54 offline SDK replays.
The [latest combined check](https://github.com/auenkr/temporal-rs/actions/runs/52541403226/job/162559877594) verified 33 manual triggers, 29 retained artifacts and 88 SDK histories without starting services.
The [retry check](https://github.com/auenkr/temporal-rs/actions/runs/52543900762/job/162568479337) verified 34 manual triggers and eight negative controls on retained retry evidence.
See [integration details](sdk-canary-manual-candidate.md#consolidated-public-sdk-coverage-on-91ec31a0e).

**Equivalent** means the main observable behavior was checked with the
Temporal API. **Partial** identifies a tested subset and its missing
assertion. **Missing** means no corresponding case in these workflows.
Other repository tests and Cadence's completion totals do not count here.

## Basic cases

| Pinned case | Temporal evidence | Remaining difference |
|---|---|---|
| [sanity](https://github.com/cadence-workflow/cadence/blob/1942827eba428917911824b8b701d0ff9861fb73/canary/sanity.go) | Partial · [Static matrix][static] checked 48 rounds and 144 closed runs across all 16 server mixes. Each round includes a named child and completed successor. | No parent fans out to the full set of probes and verifies each required type. |
| [echo](https://github.com/cadence-workflow/cadence/blob/1942827eba428917911824b8b701d0ff9861fb73/canary/echo.go) | Equivalent · [Structured echo](sdk-signal-chain.md) returns a large integer, float, pointers, slice, Unicode and map through activity and child. | One packet on each homogeneous stack. |
| [signal](https://github.com/cadence-workflow/cadence/blob/1942827eba428917911824b8b701d0ff9861fb73/canary/signal.go) | Equivalent · [Signal chain](sdk-signal-chain.md) checks activity to parent, child handle delivery and external child to parent signaling. | [History replacement](sdk-signal-history.md) also passed with one open child. No cross-namespace delivery. |
| [visibility](https://github.com/cadence-workflow/cadence/blob/1942827eba428917911824b8b701d0ff9861fb73/canary/visibility.go) | Equivalent · [Live handoffs][live] list the running ID, verify its run and read history before and after eight replacements. [Soak][soak] checks four closed pages per arm and SQL rows. | The SDK client makes these calls outside the activity. The observations sample specific instants. |
| [concurrent-execution](https://github.com/cadence-workflow/cadence/blob/1942827eba428917911824b8b701d0ff9861fb73/canary/concurrentExec.go) | Equivalent · [Sliding window](sdk-activity-window.md) ran 250 activities at width 25 per stack and replayed 1,505 events per run. Both page traversals matched persisted history. | [Both History directions](https://github.com/auenkr/temporal-rs/actions/runs/52532273593/job/162528515829) preserved 25 in-flight callbacks. Eager dispatch disabled. |
| [query](https://github.com/cadence-workflow/cadence/blob/1942827eba428917911824b8b701d0ff9861fb73/canary/query.go) | Equivalent · [Reset][reset] queries ready, ready/A and ready/A/B on one open run, then ready/A/B on its successor. | The client issues the queries directly. Cadence uses activities. |
| [timeout](https://github.com/cadence-workflow/cadence/blob/1942827eba428917911824b8b701d0ff9861fb73/canary/timeout.go) | Equivalent · [Timer probe](sdk-timer-timeout.md) catches terminal StartToClose and rejects spurious success. [Application loss][loss] checks a successful retry. | [Timer handoff](sdk-timer-handoff.md) covers pending and offline expiry. The terminal activity timeout precedes replacement. |
| [localactivity](https://github.com/cadence-workflow/cadence/blob/1942827eba428917911824b8b701d0ff9861fb73/canary/localactivity.go) | Equivalent · [Local decisions][local] select odd and even remote echoes. The even case retries locally. The replacement worker and offline replay reuse persisted markers. | [Loss before persistence](sdk-local-loss.md) repeats local work. [History replacement](sdk-local-history-handoff.md) preserves the stored marker. These are separate windows. |
| [cancellation](https://github.com/cadence-workflow/cadence/blob/1942827eba428917911824b8b701d0ff9861fb73/canary/cancellation.go) | Equivalent · [Child cancellation](sdk-child-cancel.md) checks context, activity and external requests, typed errors in the parent and an unaffected sibling. [Explicit cancellation][cancel] covers batch targets. | [Live cancellation](sdk-child-history.md) and [parent close](sdk-parent-close-history.md) cover both History directions with four children below the processor threshold. |
| [retry](https://github.com/cadence-workflow/cadence/blob/1942827eba428917911824b8b701d0ff9861fb73/canary/retry.go) | Equivalent · [Parallel retries](sdk-parallel-retries.md) restore distinct checkpoints on attempts two and three after failure and heartbeat timeout. An exhausted third activity returns typed timeout details. | [Both History replacements](sdk-retry-history.md) preserved progress with polls held. All six second attempts started early. Timing and late completion remain open. |
| [reset](https://github.com/cadence-workflow/cadence/blob/1942827eba428917911824b8b701d0ff9861fb73/canary/reset.go) | Partial · [Reset][reset] and [mixed reset][mixed] verify the saved task, shared prefix, reapplied signal, new current ID and terminal histories. | [History replacement](temporal-sdk-reset-handoff.md) also passed on an open top-level run. The Cadence child and pending-activity sequence remains open. |

## Advanced cases

| Pinned case | Temporal evidence | Remaining difference |
|---|---|---|
| [searchAttributes](https://github.com/cadence-workflow/cadence/blob/1942827eba428917911824b8b701d0ff9861fb73/canary/searchAttributes.go) | Equivalent · [Typed search][search] checks keyword and integer aliases, four upserts per arm, filtered membership, counts and persisted values. | [Cursor tests](sdk-canary-search.md) cover stable results and one newly matching closed row after Frontend replacement. No Elasticsearch or Cadence time-window predicate. |
| [batch](https://github.com/cadence-workflow/cadence/blob/1942827eba428917911824b8b701d0ff9861fb73/canary/batch.go) | Partial · [Explicit cancellation][cancel] and [six-page selection][chain] exercised Go and Rust system Workers with Go Frontend, History and Matching. Eleven selected targets and two exclusions were checked in the chain. | Cadence terminates a nested population and checks counts. Cancellation of independent roots has different terminal and parent effects. Recovery failures remain below. |
| [archival.history](https://github.com/cadence-workflow/cadence/blob/1942827eba428917911824b8b701d0ff9861fb73/canary/historyArchival.go) | Equivalent · [Filestore][archive] returned eight archived histories identical to the live originals after primary deletion. | [First token transfer](sdk-archive-history-token.md) resumed five-event filestore histories. No large-result stress or remote provider. |
| [archival.visibility](https://github.com/cadence-workflow/cadence/blob/1942827eba428917911824b8b701d0ff9861fb73/canary/visibilityArchival.go) | Equivalent · [Filestore][archive] checks filtered identities, memo, status and length after live visibility drained and SQL rows disappeared. | [First visibility token](sdk-archive-cursor.md) resumed at the second record and reached an empty page. Local filestore only. |

The [advanced Cadence job](https://github.com/auenkr/cadence-rust/blob/299022cddd2c19a57335a9a58871443a2250fa66/.github/workflows/canary-advanced.yml)
provisions Elasticsearch, Kafka and filestore archival. Record the
actual Temporal visibility backend, field mappings, namespace archival
settings, provider and retention policy before crediting advanced cases.
An unavailable prerequisite stays an explicit exclusion.

## Proof and limits

Each job link resolves to the tested revision. The accompanying notes
identify artifacts and checks beyond the seven-day retention window.

| Evidence | Tested SHA | Record |
|---|---|---|
| [Parallel retries](https://github.com/auenkr/temporal-rs/actions/runs/52542454198/job/162563474051) | `89cb5d87a` | [Progress, typed errors and SQL](sdk-parallel-retries.md) |
| [Retry History handoff](https://github.com/auenkr/temporal-rs/actions/runs/52546558764/job/162577682309) | `5de01ede9` | [Saved progress passed, early delivery unresolved](sdk-retry-history.md) |
| [Activity window](https://github.com/auenkr/temporal-rs/actions/runs/52530420321/job/162522130257) | `5e8434654` | [Two cursor traversals and SQL](sdk-activity-window.md) |
| [Graceful window](https://github.com/auenkr/temporal-rs/actions/runs/52532273593/job/162528515829) | `247fb481f` | [25 held callbacks](sdk-activity-window.md) |
| [Abrupt window](https://github.com/auenkr/temporal-rs/actions/runs/52534517891/job/162536219923) | `e70b29b75` | [SIGKILL baseline](sdk-activity-window.md) |
| [Offline completions](https://github.com/auenkr/temporal-rs/actions/runs/52536479368/job/162542938005) | `bb040719d` | [Completion submissions](sdk-activity-window.md) |
| [Lost reply](https://github.com/auenkr/temporal-rs/actions/runs/52539114751/job/162551983937) | `c5a4421f2` | [Automatic SDK retry](sdk-activity-window.md) |
| [Above threshold](https://github.com/auenkr/temporal-rs/actions/runs/52530823545/job/162523542767) | `9e3e6c34e` | [Go system Worker](sdk-parent-close-threshold.md) |
| [Before publication](https://github.com/auenkr/temporal-rs/actions/runs/52528105273/job/162514250108) | `8fd2f1115` | [History replacement](sdk-history-prearchive.md) |
| [Pending timers](https://github.com/auenkr/temporal-rs/actions/runs/52522949283/job/162496729064) | `215ff150a` | [Two timer IDs and deadlines](sdk-timer-handoff.md) |
| [Offline expiry producer](https://github.com/auenkr/temporal-rs/actions/runs/52526727130/job/162509584641) | `2e789161c` | Failed final comparison. [Corrected retained check](https://github.com/auenkr/temporal-rs/actions/runs/52528696732/job/162516253492) passed both recovery paths. |
| [Signal replacement](https://github.com/auenkr/temporal-rs/actions/runs/52521403882/job/162491485731) | `3691168ab` | [Parent and child checkpoints](sdk-signal-history.md) |
| [Child cancellation](https://github.com/auenkr/temporal-rs/actions/runs/52523200036/job/162497581465) | `3a345359a` | [Three routes](sdk-child-cancel.md) |
| [Live cancellation](https://github.com/auenkr/temporal-rs/actions/runs/52524920598/job/162503450280) | `bc68b5fb2` | [Four open children](sdk-child-history.md) |
| [Parent close](https://github.com/auenkr/temporal-rs/actions/runs/52526816778/job/162509871462) | `4f1e5207a` | [Four policies](sdk-parent-close-history.md) |
| [Archived visibility transfer](https://github.com/auenkr/temporal-rs/actions/runs/52522585903/job/162495502039) | `cb6421f0f` | [Visibility cursor](sdk-archive-cursor.md) |
| [Archived event transfer](https://github.com/auenkr/temporal-rs/actions/runs/52524597535/job/162502343971) | `87cf9c4f8` | [Event cursor](sdk-archive-history-token.md) |
| [Terminal timeout](https://github.com/auenkr/temporal-rs/actions/runs/52520383717/job/162488050680) | `3cf1be701` | [18 events per arm](sdk-timer-timeout.md) |
| [Signal chain](https://github.com/auenkr/temporal-rs/actions/runs/52519081839/job/162483635612) | `f5ce0943d` | [Echo, signals and query](sdk-signal-chain.md) |
| [Stable pages](https://github.com/auenkr/temporal-rs/actions/runs/52516634404/job/162475375069) | `8eb7db669` | [Frontend cursor](sdk-canary-search.md) |
| [Membership](https://github.com/auenkr/temporal-rs/actions/runs/52518403717/job/162481352467) | `60be2826d` | [Count from two to three](sdk-canary-search.md) |
| [Archive replacement](https://github.com/auenkr/temporal-rs/actions/runs/52518267516/job/162480900281) | `0003d5e58` | [Two readers per arm](sdk-archive-frontend-swap.md) |
| [Static matrix][static] | `17703eb96` | [16 mixes and SQL](sdk-canary-static-sql.md) |
| [Live handoffs][live] | `e3f224163` | [Open and closed checks](sdk-canary-graceful-sql.md) |
| [Soak][soak] | `e939aa3e3` | [120 roots per arm and drain](temporal-sdk-soak-sql.md) |
| [Application loss][loss] | `4a1a5b806` | [Eight fresh and eight retained mixes](sdk-canary-application-rust-worker.md) |
| [Interrupted writes][split] | `c3be7e772` | [Two interrupted transactions](temporal-sdk-append-split.md) |
| [Cold replay][cold] | `ccfd5c385` | [Fresh Go and Rust readers](temporal-sdk-split-cold.md) |
| [Explicit cancellation][cancel] | `728b9b58e` | [Explicit targets](worker-batch-public-cancel.md) |
| [Batch selection][chain] | `ed51fd6ac` | [Five successive cursors](worker-batch-public-chain.md) |
| [Reset][reset] | `9f0b241a7` | [Homogeneous reset](temporal-sdk-reset-signals.md) |
| [Mixed reset][mixed] | `ae41a11ed` | [Three fresh and two retained arms](temporal-sdk-reset-signals.md) |
| [Local decisions][local] | `34116cfe1` | [Marker and retry evidence](sdk-local-activity.md) |
| [Typed search][search] | `f1bac6232` | [Namespace-specific mappings](sdk-canary-search.md) |
| [Filestore][archive] | `a3e80be73` | [Four service pairs](sdk-archive-canary.md) |

**Separate failed gate.** The [five-source diagnostic](https://github.com/auenkr/temporal-rs/actions/runs/52509806202/job/162452435365)
at `b3b6dcdc6` rejected nine corruptions. Its [strict job](https://github.com/auenkr/temporal-rs/actions/runs/52509806202/job/162452592708)
failed five of nine arms. Four query runs saved two successes, saw three
cancellations and reported ten of eleven, including Go → Go. One original
Rust arm lacked replacement evidence. The aligned query pair (two saved,
two visible) and explicit-ID pair (zero saved, three visible) passed at
different checkpoints. Do not substitute either for the failing case.

The [target-level follow-up](https://github.com/auenkr/temporal-rs/actions/runs/52510340791/job/162454251819)
also failed both directions. The saved page contained targets 10 and 11.
Target 9 was already canceled and absent from the eight retry rows.
The batch still reported 10 while histories and SQL confirmed 11.

## Next tests in priority order

1. **Batch accounting.** Check the identified unsaved target under
   same-language restart and a nested termination batch. Preserve the
   eleven-success gate and both exclusions. Compare pinned Go first.
2. **Reset a child with pending work.** Verify cancellation of old work,
   inherited signals, stale callback rejection and parent observation.
3. **Trace early retries.** Compare identical Go → Go and Rust → Rust restarts and correlate transfer and retry task IDs with Matching starts. Exercise stale completion from a superseded attempt.
4. **Extend parent close.** The [eleven-child case](sdk-parent-close-threshold.md) verifies automatic dispatch with a Go system Worker. Prove automatic consumption by the Rust system Worker without copying the signal to another namespace.
5. **Extend advanced coverage.** Check custom time filters and large
   multi-page archived histories. Validate provider-specific behavior
   separately before extending the local filestore claim.

[reset]: https://github.com/auenkr/temporal-rs/actions/runs/52511267057/job/162457371645
[mixed]: https://github.com/auenkr/temporal-rs/actions/runs/52513178426/job/162463764297
[local]: https://github.com/auenkr/temporal-rs/actions/runs/52512122806/job/162460226233
[search]: https://github.com/auenkr/temporal-rs/actions/runs/52512927891/job/162462939972
[archive]: https://github.com/auenkr/temporal-rs/actions/runs/52512839799/job/162462645153
[static]: https://github.com/auenkr/temporal-rs/actions/runs/52462119529/job/162293267637
[live]: https://github.com/auenkr/temporal-rs/actions/runs/52462897645/job/162295819595
[soak]: https://github.com/auenkr/temporal-rs/actions/runs/52467564017/job/162311172273
[loss]: https://github.com/auenkr/temporal-rs/actions/runs/52475061782/job/162335700775
[split]: https://github.com/auenkr/temporal-rs/actions/runs/52501166256/job/162423185762
[cold]: https://github.com/auenkr/temporal-rs/actions/runs/52505142754/job/162436727431
[cancel]: https://github.com/auenkr/temporal-rs/actions/runs/52478162903/job/162345897611
[chain]: https://github.com/auenkr/temporal-rs/actions/runs/52483446917/job/162363494938
