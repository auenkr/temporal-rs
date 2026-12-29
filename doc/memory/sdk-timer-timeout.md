# Terminal activity timeout and SDK timers

The pinned [Cadence timeout case](https://github.com/cadence-workflow/cadence/blob/1942827eba428917911824b8b701d0ff9861fb73/canary/timeout.go)
motivates the terminal timeout check. The earlier application-loss fixture
recovers on a retry. This workflow has exactly one activity attempt and
can only succeed after catching a typed StartToClose timeout wrapped in
an SDK ActivityError. A successful activity return fails the workflow.

Run [Temporal SDK terminal timeout and timers](../../.github/workflows/temporal-sdk-timer.yml)
manually on Actions. It builds the pinned Go and Rust servers and the
same public Go SDK application for both arms. Each arm uses a separate
fresh PostgreSQL database pair. The launcher checks the four serving
processes before and after the workflow.

| Event IDs | Required behavior |
|---|---|
| 1–4 | TimerTimeout starts on sdk-canary and completes its first workflow task |
| 5–7 | SlowTimerActivity starts once and times out after a configured two seconds |
| 8–12 | The next task creates a minute timer and a two-second timer |
| 13–16 | The short timer fires and the workflow processes that event |
| 17–18 | The workflow cancels the minute timer, observes cancellation and returns `StartToClose/fired/canceled` |

The [checker](../../evals/scripts/check-sdk-timer.py) requires exact order,
contiguous IDs, matching timer identities and references, and the decoded
completion payload. It changes the timeout start reference, swaps each
timer reference independently and introduces an event ID gap. Each
mutation must fail its intended check. After shutdown the SQL reader
checks the execution, current pointer, closed visibility, next event ID,
branch and every serialized history event against the public history.
It must reject a stale current pointer in a copy of the query results.

This covers homogeneous Go and Rust with a single application worker.
Timer durations are command values. There is no wall-clock latency bound,
cron recurrence, service replacement, retry or mixed-service claim.

[Initial run 52518936098](https://github.com/auenkr/temporal-rs/actions/runs/52518936098/job/162483134895)
failed in the stale-pointer control after both positive SQL checks.
The validator identifies the bad run UUID, while the control expected
the workflow name. The corrected control requires the exact injected
nil UUID. The initial run emitted no passing SQL receipts.

[Verified run 52520383717](https://github.com/auenkr/temporal-rs/actions/runs/52520383717/job/162488050680)
at `3cf1be701` passed both arms with [artifact 18144039595](https://github.com/auenkr/temporal-rs/actions/runs/52520383717/artifacts/18144039595).
Go run `01a2c1ca-3452-7734-b0ea-83eac3f823b7` and Rust run
`d5ea2084-2beb-4e03-b5fc-f0d0f0ffa66b` each returned the expected value,
matched all 18 events, had one current pointer and one visibility row,
and rejected all four history mutations and the stale SQL pointer.
The final workflow removes the isolated branch trigger.
