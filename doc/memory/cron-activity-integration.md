# History cron completion, timeout matching and activity retries

Candidate `0fe7413b4940cf03c5be0504dbc2687b4c078aab` on
`wip/dec30-cron-activity-a301305d3` combines two disjoint ranges above
`a301305d3` (main at `8e010e335`). Comparing each set of paths to its
source tip showed only two retained changes.

- History `dfe8e04a8..2ffda5fa2` keeps the Clippy fix that omits a redundant
  default update in the timeout test. Both new backfill selectors default off.
- Activity `bbf13ca86..52ebc947c` keeps the earlier Go Matching timing
  observation in [the activity notes](history-activity-inactive.md).
  One partition remains the default. Four requires the Matching probe.

Shared cache actions, lane attempt selection and CI guards are unchanged.

## Focused source runs

[Timeout comparison](https://github.com/auenkr/temporal-rs/actions/runs/52805382476)
covered the exact Go nonretryable name `TemporalTimeout:StartToClose`.
[Cron completion](https://github.com/auenkr/temporal-rs/actions/runs/52807414448)
covered both receivers. See [timeout types](history-state-timeout-types.md)
and [cron completion](history-state-cron-completion.md).

Matching task IDs are comparable within each persisted queue. The probe
uses creation time across queues. [Six four-partition jobs](https://github.com/auenkr/temporal-rs/actions/runs/52734245317)
passed before stale writes were added. [Four one-partition jobs](https://github.com/auenkr/temporal-rs/actions/runs/52734780721)
also required stale heartbeats, failures and completions to return NotFound.
The four-partition run does not establish coverage of those assertions.

## Combined verification

The CI API showed zero runs for the candidate before the single
[full dispatch](https://github.com/auenkr/temporal-rs/actions/runs/52809437219)
with `full=true`. The standard matrix does not rerun the focused probes above.

Attempt 1 passed in 23m41s including queue time on 2026-12-30
(18:07:09–18:30:50 UTC). Twelve jobs passed. Only affected was skipped
by design. [Workspace checks](https://github.com/auenkr/temporal-rs/actions/runs/52809437219/job/163467091804)
passed, including delayed_cron_root_requires_schedule_and_successor and
timeout_root_rejects_continuations_and_inconsistent_policy. Both protobuf
comparisons matched all 9,893 messages.

[Final verification](https://github.com/auenkr/temporal-rs/actions/runs/52809437219/job/163481187037)
used all eight attempt-1 directories. Each of 23 reports passed 22 scenarios
across 16 distinct configurations, including eight all-Go baselines.
All ten artifacts were unexpired and associated with the candidate.

| Job | Job ID | Seconds | Artifact ID |
| --- | --- | ---: | --- |
| check | 163467091804 | 610 | none |
| Build Rust | 163467092449 | 760 | 18266300807 |
| Build Go | 163467092719 | 117 | 18265137223 |
| rust_frontend | 163475146114 | 609 | 18266237220 |
| rust_history | 163475146154 | 531 | 18267590662 |
| rust_frontend_matching | 163475146180 | 584 | 18267795278 |
| baseline | 163475146206 | 384 | 18264864449 |
| rust_matching | 163475146212 | 552 | 18267620019 |
| rust_together | 163475146228 | 579 | 18266906290 |
| rust_frontend_history | 163475146285 | 547 | 18267371901 |
| rust_history_matching | 163475146330 | 544 | 18267061200 |
| All combinations passed | 163481187037 | 7 | none |
