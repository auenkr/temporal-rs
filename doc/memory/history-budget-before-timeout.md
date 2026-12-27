# Standalone insufficient retry budget across History replacement

`52125827056` exercised same-owner budget exhaustion. `52123297999` swapped
after a retry had already been scheduled. Neither replaced History during
attempt one before a timeout that prevents retry. This fixture combines the
budget and takeover inputs on `7db68baa4`, without invoking either old matrix.

Give the replacement 40 seconds before Heartbeat or StartToClose, with 48s
schedule budget and 10s retry delay. Require both History binaries, active
attempt 1/1/1, unchanged CHASM rows and original timing/checkpoint before
expiry. Then retain the budget gates: original timeout as LastFailure,
ScheduleToClose as outcome, no retry schedule, stale completion NotFound,
no delivery through rejected due +5s and exact execution/CHASM columns.
Only the existing positive approximate size allowance applies. No replication,
unbounded non-delivery or production changes.

Actions `52180353997` passed 4/4 at `550cdf7405a92ee7d18005cd9a782b84eceed079`
with pinned Go `6f1263af4e13f70502187053004d4680d582e043` and Go peers.
Evidence is the reported job results and required workflow gates; no artifacts
were listed. The matrix label identifies the initial History owner.

| History takeover | Heartbeat job | StartToClose job |
| --- | --- | --- |
| Rust → Go | `161356058896` | `161356059196` |
| Go → Rust | `161356059248` | `161356059252` |

M2: apply `550cdf740` after the corrected budget fixture from `7db68baa4`.
Drop the branch push trigger when integrating the manual caller. Preserve
the separate cancellation path from `555b80da9` if present: its takeover
occurs during backoff, so it still needs the original timeout-takeover marker.
Only the combined budget and takeover inputs select the pre-expiry marker.
