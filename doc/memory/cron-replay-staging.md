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

## Combined candidate and reuse proof

The staging branch subsequently added the seven unchanged paths from
`8e010e335..785eaaba2` for [main dispatch reuse](ci-main-dispatch-reuse.md).
Keep the tested staging tip at `40ab681c580aa44dc4f712623b8de61e51b88593`.
This evidence is on a separate branch because any new commit changes
the SHA checked by the main selector.

[Full CI 52814088172](https://github.com/auenkr/temporal-rs/actions/runs/52814088172)
passed on attempt one in 21m12s after a single full dispatch. Twelve jobs
passed and the affected selector was skipped. The workspace checks included
cron_timeout_requires_start_to_close_and_retains_result. Both protobuf
comparisons matched all 9,893 messages. The [verifier](https://github.com/auenkr/temporal-rs/actions/runs/52814088172/job/163495391995)
reported 22 passing scenarios in each of 23 reports across 16 configurations.
All eight attempt-one lane archives and both binary archives were unexpired
and associated with the candidate.

[Focused proof 52817955474](https://github.com/auenkr/temporal-rs/actions/runs/52817955474/job/163496119430)
with reuse_sha set to the staging tip passed workflow lint and explicitly
accepted dispatch 52814088172 using the live Actions records. All negative
controls passed. The proof simulated the main event. No main push or
trusted cache publication was exercised. A different SHA or a rerun
invalidates this evidence for reuse.
