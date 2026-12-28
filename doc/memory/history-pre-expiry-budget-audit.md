# Pre-expiry insufficient budget takeover audit

Covered separately on `t3/history-budget-before-timeout` at `550cdf7405a92ee7d18005cd9a782b84eceed079`, with the original report at `568837371`. GitHub Actions run `52180353997` succeeded. The four job conclusions were checked against the workflow and initial owner labels. The API returned zero artifacts. Evidence consists of job conclusions and source gates, without an archived database or trace for independent replay.

| Initial History → replacement | Heartbeat | StartToClose |
| --- | --- | --- |
| Rust → Go | 161356058896 | 161356059196 |
| Go → Rust | 161356059248 | 161356059252 |

The 40-second first timeout and 48-second schedule budget leave less than the 10-second retry delay. The replacement must see the same running first attempt, original timing and heartbeat checkpoint before the timeout. Both binaries are checked. Persisted rows must remain unchanged through takeover with count, stamp and started stamp all one. The terminal gates retain the original timeout as last failure, ScheduleToClose as outcome, no scheduled retry, stale completion NotFound and bounded absence of redelivery. Preserve the existing approximate-size exception and exact execution and CHASM checks.

The twenty-case suite on `666fac346` separates same-owner budget exhaustion from takeover after retry scheduling. It does not include this intersection. Git source composition of `550cdf740` relative to `7db68baa4` onto `666fac346` was clean and retained the twenty-case caller. If still absent, take the fixture delta once, omit the evidence branch push trigger and keep the manual caller with `timeout_retries`, `timeout_takeover` and `timeout_budget` all true. Require the pre-expiry `budget-takeover` marker only for combined takeover and budget, plus the terminal `timeout-budget` marker. Keep `timeout-takeover` for ordinary backoff and cancellation. Reconcile any later cancellation edits before integration. Do not count these four as same-revision passes on the integration head. No new runs were requested.
