# Timeout cancellation evidence for M2

Actions `52178369790` succeeded on attempt one at `555b80da9f9225a87feb431e79e77cd86b0785f0` with pinned Go `6f1263af4e13f70502187053004d4680d582e043`. Checked job conclusions and the caller, reusable workflow and Go fixture. The API listed zero artifacts. Original notes are at `c70e5d39c`. Run `52197182442` on `034c12998` exercises a failure-driven backoff cancellation return. It contributes no timeout cases.

| Initial History → replacement | Heartbeat | StartToClose |
| --- | --- | --- |
| Go → Rust | 161349699248 | 161349699201 |
| Rust → Go | 161349698966 | 161349699271 |

All four require the timeout to schedule attempt two before the swap, persisted count/stamp/started stamp 2/2/1, preserved due time and checkpoint, and cancellation by the replacement before due. Replaying the same request must preserve close time and outcome, original timeout, identity and encoded reason. The fixture rejects stale completion with NotFound and checks for no delivery through due plus seven seconds. This bounded observation does not prove physical deletion. Pre-expiry insufficient budget instead swaps during attempt one and never schedules attempt two.

Git composition of `555b80da9` relative to `cbb714a98` found a conflict in `history-standalone-retry.yml` on `666fac346`, on that base with `550cdf740`, and on `034c12998`. Preserve the existing failure ownership and outcome checks, insert the separate timeout cancellation checks, and run exhaustion checks only for `inputs.timeout_retries && !inputs.timeout_budget && !inputs.timeout_cancel`. Require exactly one `timeout-takeover` and one `timeout-cancel` marker without timeout exhaustion or budget markers. Retain the pre-expiry marker only for combined takeover and budget. The Go fixture merged automatically in these source comparisons.

If absent, take the fixture and workflow changes from `555b80da9` once. Keep `history-timeout-cancel.yml` manual with timeout retries, takeover and cancel true, budget false, and neutral failure axes. Remove the evidence branch push trigger. Avoid reapplying scheduled cancellation support or counting this as a pass on later revisions. No new jobs were launched.
