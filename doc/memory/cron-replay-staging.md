# Staging failed and timed-out cron continuations

Branch `wip/dec30-cron-replay-2100f96f4` applies History
`2ffda5fa2..a3480f8b2` above `2100f96f4`. Across all five incoming
paths the only difference from the source tip is the existing Clippy
fix in the timeout test. Both fields are explicit, so the redundant
default update stays removed.

In history-state-backfill.yml, cron_timeout takes precedence over
cron_failure. Both default off. Existing selectors retain their order
and the default remains baseline, restart and promote. The shared CI
guards, caches and attempt selection are untouched.

## Focused source evidence

Both Actions runs succeeded on attempt one.

- [Failed cron](history-state-cron-failure.md) at `875d03fae` passed
  [52809324197](https://github.com/auenkr/temporal-rs/actions/runs/52809324197).
  The successor carries failure details and any earlier successful result.
- [Timed-out cron](history-state-cron-timeout.md) at `3218f8b36` passed
  [52811175943](https://github.com/auenkr/temporal-rs/actions/runs/52811175943).
  The predecessor timed out before task start. Both paths require a cron
  schedule without a retry policy.

These runs cover the source revisions. Combined verification is pending
the separate CI deduplication changes. No workflow was dispatched for
this staging commit.
