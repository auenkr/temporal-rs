# Temporal manual canaries against the Cadence case list

**2026-12-29.** The largest gap is a workflow reset across signals. The
most immediate known failure is batch accounting after Worker loss.
Neither is cleared by the successful cold history replay.

## What was compared

The [strategy](cadence-canary-strategy.md) pins Cadence Rust
[299022cdd](https://github.com/auenkr/cadence-rust/blob/299022cddd2c19a57335a9a58871443a2250fa66/evals/e2e/docker-drop-in/check_canary.py), whose Go
submodule pins [1942827eb](https://github.com/cadence-workflow/cadence/blob/1942827eba428917911824b8b701d0ff9861fb73/canary/sanity.go). The linked case names below
open that implementation. Its checker needs at least one completion per
enabled type, permits continued predecessors and rejects other required
closes. Expected cancellation or termination of nested targets is separate.

The Temporal snapshot is [145cf7647](https://github.com/auenkr/temporal-rs/tree/145cf76476de3fd521091c59344fe04162fa7b14/evals/cmd/sdk-canary)
with [14 manual workflows](sdk-canary-runbook.md), Go server
`6f1263af4e13f70502187053004d4680d582e043`, Go SDK v1.51.0 and disposable
PostgreSQL. The [root](../../evals/cmd/sdk-canary/main.go) combines
several behaviors. The [checker](../../evals/scripts/check-sdk-canary.py)
requires the planned run IDs, child and successor links, exact result,
event order and closed visibility. One continued root alone cannot pass.
The [integrated replay](https://github.com/auenkr/temporal-rs/actions/runs/52506982407/job/162442919518) at `bdfec8568`
checked manual triggers and retained evidence. Live comparisons below
come from their own revisions. No single run exercised this entire snapshot.

**Equivalent** means the main observable behavior was checked with the
Temporal API. **Partial** identifies a tested subset and its missing
assertion. **Missing** means no corresponding case in these workflows.
Other repository tests and Cadence's completion totals do not count here.

**Follow-up after this snapshot.** [Reset across signals](temporal-sdk-reset-signals.md)
verified the open top-level workflow boundary on both implementations.
The Cadence child and pending-activity variants remain open.

The [paired signal chain](sdk-signal-chain.md) closes the basic signal,
structured echo and same-run query gaps listed in the original snapshot.
It covers the three signal routes, an unchanged typed packet and two
distinct parent query phases on both homogeneous stacks.

## Basic cases

| Pinned case | Temporal evidence | Remaining difference |
|---|---|---|
| [sanity](https://github.com/cadence-workflow/cadence/blob/1942827eba428917911824b8b701d0ff9861fb73/canary/sanity.go) | Partial · [Static matrix][static] checked 48 rounds and 144 closed runs across all 16 server mixes. Each round includes a named child and completed successor. | No parent fans out to the full set of probes and verifies each required type. |
| [echo](https://github.com/cadence-workflow/cadence/blob/1942827eba428917911824b8b701d0ff9861fb73/canary/echo.go) | Partial · [Static matrix][static] passes the ID through the activity, child and successor and checks the exact transformed string. | No unchanged structured echo of numbers, pointers, slices of strings and maps. |
| [signal](https://github.com/cadence-workflow/cadence/blob/1942827eba428917911824b8b701d0ff9861fb73/canary/signal.go) | Partial · [Live handoffs][live] preserve the waiting run and its release signal. [Interrupted writes][split] test retry across a committed history node and pending signal ID. | Client signals leave activity-to-parent, child-handle and external-workflow signaling untested. |
| [visibility](https://github.com/cadence-workflow/cadence/blob/1942827eba428917911824b8b701d0ff9861fb73/canary/visibility.go) | Equivalent · [Live handoffs][live] list the running ID, verify its run and read history before and after eight replacements. [Soak][soak] checks four closed pages per arm and SQL rows. | The SDK client makes these calls outside the activity. The observations sample specific instants. |
| [concurrent-execution](https://github.com/cadence-workflow/cadence/blob/1942827eba428917911824b8b701d0ff9861fb73/canary/concurrentExec.go) | Partial · [Soak][soak] reached three open Go roots and four Rust roots. [Cold replay][cold] reconstructed 361 events with matching public pages. | These are separate tests. No sliding window of concurrent activities within one paginated workflow. |
| [query](https://github.com/cadence-workflow/cadence/blob/1942827eba428917911824b8b701d0ff9861fb73/canary/query.go) | Partial · [Live handoffs][live] require the same `waiting/<id>` answer on both sides of each swap. | No second distinct state queried after progress on the same run. |
| [timeout](https://github.com/cadence-workflow/cadence/blob/1942827eba428917911824b8b701d0ff9861fb73/canary/timeout.go) | Partial · [Application loss][loss] forces StartToClose expiry and a successful second attempt. | The workflow never has to catch a terminal activity timeout and reject a spurious success. |
| [localactivity](https://github.com/cadence-workflow/cadence/blob/1942827eba428917911824b8b701d0ff9861fb73/canary/localactivity.go) | Missing · [Root](../../evals/cmd/sdk-canary/main.go) schedules a remote activity. | Missing local condition evaluation, recorded marker replay and chosen remote action. |
| [cancellation](https://github.com/cadence-workflow/cadence/blob/1942827eba428917911824b8b701d0ff9861fb73/canary/cancellation.go) | Partial · [Explicit cancellation][cancel] checks targeted workflow cancellation and an untouched control. | No child context cancellation, activity-issued cancellation or external cancel with a typed cancellation observed by the parent. |
| [retry](https://github.com/cadence-workflow/cadence/blob/1942827eba428917911824b8b701d0ff9861fb73/canary/retry.go) | Partial · [Static matrix][static] forces failure then attempt two. [Application loss][loss] covers timeout recovery across 16 mixes in two source runs. | No parallel failure and heartbeat-timeout retries carrying durable progress through multiple attempts. |
| [reset](https://github.com/cadence-workflow/cadence/blob/1942827eba428917911824b8b701d0ff9861fb73/canary/reset.go) | Missing · [Cold replay][cold] reads an existing history. | No workflow reset at a completed workflow task, new run identity, retained prefix or signal reapplication check. |

## Advanced cases

| Pinned case | Temporal evidence | Remaining difference |
|---|---|---|
| [searchAttributes](https://github.com/cadence-workflow/cadence/blob/1942827eba428917911824b8b701d0ff9861fb73/canary/searchAttributes.go) | Missing · [Batch selection][chain] filters built-in workflow fields. | Register mapped custom fields, upsert values, then verify filtered membership and returned values. |
| [batch](https://github.com/cadence-workflow/cadence/blob/1942827eba428917911824b8b701d0ff9861fb73/canary/batch.go) | Partial · [Explicit cancellation][cancel] and [six-page selection][chain] exercised Go and Rust system Workers with Go Frontend, History and Matching. Eleven selected targets and two exclusions were checked in the chain. | Cadence terminates a nested population and checks counts. Cancellation of independent roots has different terminal and parent effects. Recovery failures remain below. |
| [archival.history](https://github.com/cadence-workflow/cadence/blob/1942827eba428917911824b8b701d0ff9861fb73/canary/historyArchival.go) | Missing · [Cold replay][cold] keeps the original PostgreSQL databases running. | Require an archived response and reconstruct the old run after primary retention expires. |
| [archival.visibility](https://github.com/cadence-workflow/cadence/blob/1942827eba428917911824b8b701d0ff9861fb73/canary/visibilityArchival.go) | Missing · [Soak][soak] pages through the live visibility index. | Query the archive for the closed run, validate filters and exclude unrelated IDs after primary deletion. |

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
| [Static matrix][static] | `17703eb96` | [16 mixes and SQL](sdk-canary-static-sql.md) |
| [Live handoffs][live] | `e3f224163` | [Open and closed checks](sdk-canary-graceful-sql.md) |
| [Soak][soak] | `e939aa3e3` | [120 roots per arm and drain](temporal-sdk-soak-sql.md) |
| [Application loss][loss] | `4a1a5b806` | [Eight fresh and eight retained mixes](sdk-canary-application-rust-worker.md) |
| [Interrupted writes][split] | `c3be7e772` | [Two interrupted transactions](temporal-sdk-append-split.md) |
| [Cold replay][cold] | `ccfd5c385` | [Fresh Go and Rust readers](temporal-sdk-split-cold.md) |
| [Explicit cancellation][cancel] | `728b9b58e` | [Explicit targets](worker-batch-public-cancel.md) |
| [Batch selection][chain] | `ed51fd6ac` | [Five successive cursors](worker-batch-public-chain.md) |

**Separate failed gate.** The [five-source diagnostic](https://github.com/auenkr/temporal-rs/actions/runs/52509806202/job/162452435365)
at `b3b6dcdc6` rejected nine corruptions. Its [strict job](https://github.com/auenkr/temporal-rs/actions/runs/52509806202/job/162452592708)
failed five of nine arms. Four query runs saved two successes, saw three
cancellations and reported ten of eleven, including Go → Go. One original
Rust arm lacked replacement evidence. The aligned query pair (two saved,
two visible) and explicit-ID pair (zero saved, three visible) passed at
different checkpoints. Do not substitute either for the failing case.

## Next tests in priority order

1. **Reproduce the batch gap with target identities.** Hold the same
   two-saved, three-visible boundary on Go → Go and both cross-language
   directions. Bind the one visible but unsaved ID to the saved cursor,
   forwarded requests, retry selection, final history and SQL. Keep the
   eleven-success gate and two exclusions. Establish pinned Go behavior
   before proposing a Rust change.
2. **Reset a signaled workflow.** Pin the completed task event, reset
   after a second signal and compare original and new run IDs, branch
   prefix, signal order and multiplicity, current pointer and final result.
   Reject a duplicate signal and a stale current pointer.
3. **Exercise SDK replay and activity failure paths.** First add a local
   decision and structured echo, then replay without redoing local work.
   Separately fan out activities, force a terminal timeout and a heartbeat
   retry, and check typed errors, restored progress and each result.
4. **Complete workflow interactions.** Query before and after a state
   change, route signals and cancellation through child and external
   handles, and require the parent to observe the intended child outcome.
   Aggregate required probe completions without counting nested targets.
5. **Provision advanced coverage.** Start with custom attributes on
   PostgreSQL, then a nested termination batch with exclusions. Run history
   and visibility archival separately with bounded deletion waits and
   proof that a primary-store fallback cannot satisfy the check.

[static]: https://github.com/auenkr/temporal-rs/actions/runs/52462119529/job/162293267637
[live]: https://github.com/auenkr/temporal-rs/actions/runs/52462897645/job/162295819595
[soak]: https://github.com/auenkr/temporal-rs/actions/runs/52467564017/job/162311172273
[loss]: https://github.com/auenkr/temporal-rs/actions/runs/52475061782/job/162335700775
[split]: https://github.com/auenkr/temporal-rs/actions/runs/52501166256/job/162423185762
[cold]: https://github.com/auenkr/temporal-rs/actions/runs/52505142754/job/162436727431
[cancel]: https://github.com/auenkr/temporal-rs/actions/runs/52478162903/job/162345897611
[chain]: https://github.com/auenkr/temporal-rs/actions/runs/52483446917/job/162363494938
