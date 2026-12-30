# Finite cron retry limits in snapshot recovery

Dispatch `history-state-backfill.yml` with `cron_finite=true`.
Use the Go source for both application failure and unpolled run timeout.
The fixtures cover one, four and six attempts with one-second initial
backoff, coefficient two and a two-second maximum interval. The final
cron run is canceled by worker command. Native delivery stays blocked.

At Go pin 6f1263af4e13f70502187053004d4680d582e043,
`service/history/workflow/retry.go` counts the initial run toward the
positive maximum. The previous attempt increments only for retry.
Attempt one can already exhaust the policy. At the configured limit a
linked failed or timed-out run carries MAXIMUM_ATTEMPTS_REACHED and the
next cron start resets to one. The retry interval caps independently
of the attempt limit.

Rust checks each attempt against its own policy. In reverse delivery,
a stored descendant can attest to one missing retry at any depth.
The incoming close and descendant start must identify the same missing
ID and agree on policy, schedule and prior result. The descendant must
have a newer clock. A missing final attempt leads to a reset at one.
An interior gap leads to the next sequential retry. Present runs still
undergo normal validation. The non-cron timeout exception remains
limited to the current owner. HistoryV2 retains its strict walk.

Zero (unlimited), negative limits, combined non-retryable type lists
and gaps without a verifiable shared run ID stay outside this path.

[Run 52818349126](https://github.com/auenkr/temporal-rs/actions/runs/52818349126)
on d3a54ef25 passed formatting, fourteen Rust tests and all four paired
jobs. Each receiver passed ten selected orders per scenario and fetched
104 chain histories once each. Both singleton-attempt orders and forward,
reverse, missing-final-retry and missing-interior-retry orders at limits
four and six preserved exhaustion, capped backoff and reset. Only the
canceled reset run became current. Duplicate and stale replay retained
policy, attempts, schedule, links, branches and decoded SQL history.
Stale delivery returned Aborted without refetch or checked row changes.
The Rust boundary test also covered seven, 100 and i32::MAX attempts.
