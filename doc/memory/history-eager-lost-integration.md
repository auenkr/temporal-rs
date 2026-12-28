# M2 integration: lost workflow eager responses

`wip/m2-validity-transitions` at `c026d6b944547546a983773264afe2edcf0d68fd` has the SQL and process helpers but neither workflow eager dispatch nor the lost-response selectors. Its standalone eager timeout/takeover scenarios are not substitutes. Go stays pinned at `6f1263af4e13f70502187053004d4680d582e043`.

1. Take M1 `3bcc86d44` once (direct child of that base), unless already integrated. Its companion notes are `88d929595`. Do not layer `ff79cb84c`, `2e3ad58fc`, `ec479cf28` or `4003e4799` on that consolidation. Same-task cancellation there is distinct from cancellation after a lost grant here.
2. From `wip/m2-eager-lost-reconciled` take `d6af2772b` and the following documentation commit. No runtime, peer checker, HANDOFF or inventory edits. This replaces code picks `b2e60b21a`, `c5c3acb12`, `4870f2571`, `7087bcbb6`, `0ccac062d` and their five evidence picks. Do not apply both series. If already partially picked, retain the final fixture blob `f54530abcbe94e89176eb365c862ee8c40abb492` and reconcile the three selectors rather than replaying file additions.
3. All five source picks applied without conflict above M1. Keep the separate `HistoryEagerLost(focus, impl["history"])` selection, not the old scenario variable. If the matrix condition moved, union the three exact names with the existing activity/Nexus single-scenario arm after baseline process verification. Retain both report status and exact singleton-name checks. Do not replace mixed/peer trace branches or enable tracing for these cases. The manual caller selects one scenario, one iteration, Go peers and Rust History candidate. No branch push trigger.

Source reconciliation only; no new Actions run or integrated pass claimed. The fixture is byte-identical to `0791a6f30`; the caller and matrix routing were consolidated. Prior Actions evidence on the original series:

- `history_eager_lost`: `52179589697`, live owners, retry and exhaustion; `52176734871` is the earlier drop-only control.
- `history_eager_lost_swap`: `52181945993`, both directions under both policies. Retain full status and nil reply, SQL snapshots, start clock, timeout/backoff, Matching count, duplicate rejection, 11 events and quiet polls.
- `history_eager_lost_cancel`: `52186572552`, both round trips, five replay stages per workflow, committed SQL through retry, one exact cancellation in 15 events and bounded non-delivery. `52184262807` is the earlier single-swap control, not a fourth selector.

See `history-eager-lost-response.md` and `history-eager-lost-cancel.md` for jobs, artifacts and limits. If integrated verification is required, coordinate one manual dispatch per missing selector on the integrated revision; each already runs both legs. Do not redispatch historical controls or run one job per direction.
