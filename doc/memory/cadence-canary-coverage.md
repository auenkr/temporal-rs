# Temporal manual canaries against the Cadence case list

**2026-12-29.** The 25 manual workflows cover all 15 reference
families to some degree. Nine have equivalent observable checks and six
have partial coverage. Batch accounting after Worker loss remains failed.

## What was compared

The [strategy](cadence-canary-strategy.md) pins Cadence Rust
[299022cdd](https://github.com/auenkr/cadence-rust/blob/299022cddd2c19a57335a9a58871443a2250fa66/evals/e2e/docker-drop-in/check_canary.py), whose Go
submodule pins [1942827eb](https://github.com/cadence-workflow/cadence/blob/1942827eba428917911824b8b701d0ff9861fb73/canary/sanity.go). The linked case names below
open that implementation. Its checker needs at least one completion per
enabled type, permits continued predecessors and rejects other required
closes. Expected cancellation or termination of nested targets is separate.

The Temporal snapshot is [715b89130](https://github.com/auenkr/temporal-rs/tree/715b8913033e3b7b60f0e334c54082bdb84aa217/evals/cmd/sdk-canary)
with [25 manual workflows](sdk-canary-runbook.md), Go server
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
| [signal](https://github.com/cadence-workflow/cadence/blob/1942827eba428917911824b8b701d0ff9861fb73/canary/signal.go) | Equivalent · [Signal chain](sdk-signal-chain.md) checks activity to parent, child handle delivery and external child to parent signaling. | One parent and child per stack, with stable owners. |
| [visibility](https://github.com/cadence-workflow/cadence/blob/1942827eba428917911824b8b701d0ff9861fb73/canary/visibility.go) | Equivalent · [Live handoffs][live] list the running ID, verify its run and read history before and after eight replacements. [Soak][soak] checks four closed pages per arm and SQL rows. | The SDK client makes these calls outside the activity. The observations sample specific instants. |
| [concurrent-execution](https://github.com/cadence-workflow/cadence/blob/1942827eba428917911824b8b701d0ff9861fb73/canary/concurrentExec.go) | Partial · [Soak][soak] reached three open Go roots and four Rust roots. [Cold replay][cold] reconstructed 361 events with matching public pages. | These are separate tests. No sliding window of concurrent activities within one paginated workflow. |
| [query](https://github.com/cadence-workflow/cadence/blob/1942827eba428917911824b8b701d0ff9861fb73/canary/query.go) | Equivalent · [Reset][reset] queries ready, ready/A and ready/A/B on one open run, then ready/A/B on its successor. | The client issues the queries directly. Cadence uses activities. |
| [timeout](https://github.com/cadence-workflow/cadence/blob/1942827eba428917911824b8b701d0ff9861fb73/canary/timeout.go) | Equivalent · [Timer probe](sdk-timer-timeout.md) catches terminal StartToClose and rejects spurious success. [Application loss][loss] checks a successful retry. | Single terminal attempt, no cron recurrence. |
| [localactivity](https://github.com/cadence-workflow/cadence/blob/1942827eba428917911824b8b701d0ff9861fb73/canary/localactivity.go) | Equivalent · [Local decisions][local] select odd and even remote echoes. The even case retries locally. The replacement worker and offline replay reuse persisted markers. | [Loss before persistence](sdk-local-loss.md) repeats local work. [History replacement](sdk-local-history-handoff.md) preserves the stored marker. These are separate windows. |
| [cancellation](https://github.com/cadence-workflow/cadence/blob/1942827eba428917911824b8b701d0ff9861fb73/canary/cancellation.go) | Equivalent · [Child cancellation](sdk-child-cancel.md) checks context, activity and external requests, typed errors in the parent and an unaffected sibling. [Explicit cancellation][cancel] covers batch targets. | The parent remains live. Parent closure and server replacement are outside this case. |
| [retry](https://github.com/cadence-workflow/cadence/blob/1942827eba428917911824b8b701d0ff9861fb73/canary/retry.go) | Partial · [Static matrix][static] forces failure then attempt two. [Application loss][loss] covers timeout recovery across 16 mixes in two source runs. | No parallel failure and heartbeat-timeout retries carrying durable progress through multiple attempts. |
| [reset](https://github.com/cadence-workflow/cadence/blob/1942827eba428917911824b8b701d0ff9861fb73/canary/reset.go) | Partial · [Reset][reset] and [mixed reset][mixed] verify the saved task, shared prefix, reapplied signal, new current ID and terminal histories. | [History replacement](temporal-sdk-reset-handoff.md) also passed on an open top-level run. The Cadence child and pending-activity sequence remains open. |

## Advanced cases

| Pinned case | Temporal evidence | Remaining difference |
|---|---|---|
| [searchAttributes](https://github.com/cadence-workflow/cadence/blob/1942827eba428917911824b8b701d0ff9861fb73/canary/searchAttributes.go) | Equivalent · [Typed search][search] checks keyword and integer aliases, four upserts per arm, filtered membership, counts and persisted values. | [Cursor tests](sdk-canary-search.md) cover stable results and one newly matching closed row after Frontend replacement. No Elasticsearch or Cadence time-window predicate. |
| [batch](https://github.com/cadence-workflow/cadence/blob/1942827eba428917911824b8b701d0ff9861fb73/canary/batch.go) | Partial · [Explicit cancellation][cancel] and [six-page selection][chain] exercised Go and Rust system Workers with Go Frontend, History and Matching. Eleven selected targets and two exclusions were checked in the chain. | Cadence terminates a nested population and checks counts. Cancellation of independent roots has different terminal and parent effects. Recovery failures remain below. |
| [archival.history](https://github.com/cadence-workflow/cadence/blob/1942827eba428917911824b8b701d0ff9861fb73/canary/historyArchival.go) | Equivalent · [Filestore][archive] returned eight archived histories identical to the live originals after primary deletion. | [Both Frontend readers](sdk-archive-frontend-swap.md) checked short histories on local files. No large-result stress or remote provider. |
| [archival.visibility](https://github.com/cadence-workflow/cadence/blob/1942827eba428917911824b8b701d0ff9861fb73/canary/visibilityArchival.go) | Equivalent · [Filestore][archive] checks filtered identities, memo, status and length after live visibility drained and SQL rows disappeared. | [Both readers](sdk-archive-frontend-swap.md) checked one matching row per filter. No multi-page archive traversal. |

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
3. **Exercise activity failure paths.** Fan out activities in one
   workflow and restore heartbeat progress
   on retry. Check typed errors, paginated replay and each result.
4. **Complete workflow interactions.** Route cancellation
   through child and external handles. Require the parent to observe the
   intended child outcome and distinguish required from nested closes.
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
