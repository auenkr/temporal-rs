# Workflow task completion pagination

Branch `wip/m5-wft-pages` starts at `be268a7e4`. Take the range after that base through the evidence commit together. The final workflow restores both paired jobs on every scoped push. No change to the default namespace setting.

Pinned Go `6f1263af4e13f70502187053004d4680d582e043` uses service/history/api/respondworkflowtaskcompleted/api.go and service/history/workflow/context.go. Pages are volatile cache data keyed by the scheduled event, attempt and started task version under the run lease. They are not execution data. Losing the context requires resend. The first copy of a page wins. Validate intermediate requests before deduplication. Invalid intermediate requests clear the buffer, while an invalid final page number leaves it available. A valid final request consumes the buffer even on a gap. Page 0 without the intermediate flag remains the ordinary completion path. The handler uses merged commands for heartbeat detection and dispatch but the original final request for speculative bookkeeping.

The process budget tracks encoded command bytes and individual namespace shares. New paginations get the configured fraction of both caps. Keep the reservation through the final transaction and release on errors, eviction or task replacement. Temporary pressure returns Aborted with WorkflowTaskCompletionBufferLostFailure. A per-task violation instead uses the RequestTooLarge task failure and termination path.

## Actions evidence

- [52227422919](https://github.com/auenkr/temporal-rs/actions/runs/52227422919) passed the initial direct enabled and disabled comparisons at `1d2b68f27`. The format job reported differences that were incorporated in the next revision.
- [52228439673](https://github.com/auenkr/temporal-rs/actions/runs/52228439673) at `288b18443` passed expanded enabled job 161510417207 (artifact 18022902629) and disabled job 161510417647 (artifact 18024145272). Only the formatting job failed, on heartbeat predicate wrapping.
- [52229224842](https://github.com/auenkr/temporal-rs/actions/runs/52229224842) at `3391561a0` verified the runner's whitespace fix in job 161512955403. Comparisons were intentionally skipped on that formatting push.

Each pair runs pinned Go then Rust History with Go peers, separate PostgreSQL stores and direct calls to 127.0.0.1:7234 with retries disabled. Enabled results per owner were 21 calls, nine OK, seven typed Aborted and five InvalidArgument. Checks cover missing pages, resend, negative intermediate and excessive page numbers, empty intermediate, out-of-order delivery, duplicate content, pressure on new and continuing buffers and per-task overflow. Nonterminal probes preserve the record version, next event ID and execution info. The eight-event history links first, second and final markers to completion event 4. A separate commandless final request closes the run with a buffered completion command. Overflow produces task failure followed by termination. Disabled probes reject both page forms before ordinary completion succeeds.

The enabled configuration uses deliberately small limits only for this fixture. No process restart, multi-namespace contention, higher-version takeover, speculative update or metric parity was exercised. Full workspace CI was outside this comparison.
