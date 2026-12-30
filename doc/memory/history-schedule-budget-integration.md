# History terminal snapshots and pending schedule budget

`wip/dec30-history-schedule-25bc80456` at
`ef3cb64d22c2078015d83d56f86c4fe45c15c67e` combines History
`c799a015f..fcf637dd7` and schedule `d906a0902..d4f460ef1` above
`25bc80456`. History keeps the two Clippy corrections in timeout test
initializers. The four new backfill selectors default off. The conflict
in production-matrix.sh was resolved by adding scheduler_pending_budget
to the existing History-only selector list. The other selectors, overlay
conditions, cache and main reuse guards are preserved.

The [budget probe](schedule-selected-handover.md) passed separately in
[52833429099](https://github.com/auenkr/temporal-rs/actions/runs/52833429099).
The earlier grouped scheduler_pending_patch stale-write timeout remains
unresolved. See [retry policy](history-state-started-retry-policy.md),
[termination](history-state-terminated-tails.md) and [client cancellation](history-state-requested-cancellation.md)
for focused History coverage. These probes are separate from full CI.
The [strict Worker gate](worker-batch-count-parity.md) still requires eleven histories.

The CI API returned zero existing runs for the candidate before the single
[full dispatch](https://github.com/auenkr/temporal-rs/actions/runs/52839182200).
Attempt one passed in 22m04s. Twelve jobs passed and only affected skipped.
[Workspace checks](https://github.com/auenkr/temporal-rs/actions/runs/52839182200/job/163568175064)
passed client cancellation, forced termination, started timeout, cancellation
evidence and all three Worker checkpoint tests. Both protobuf comparisons
matched 9,893 messages. The [verifier](https://github.com/auenkr/temporal-rs/actions/runs/52839182200/job/163580471640)
reported 22 passing scenarios in each of 23 reports across 16 configurations.
The matrix revision matched the candidate and all ten artifacts belonged
to that revision and were unexpired. Keep the tested tip unchanged for reuse.
