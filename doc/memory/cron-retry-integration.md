# Main reuse and cron retry integration

[Main push 52818118192](https://github.com/auenkr/temporal-rs/actions/runs/52818118192)
at `40ab681c5` passed in 12m05s. The selector succeeded, duplicate
formatting, lint, tests, Go and protobuf checks were skipped, and neither
the eval matrix nor its verifier ran. There was no full CI fallback.
The workspace build passed. [Go](https://github.com/auenkr/temporal-rs/actions/runs/52818118192/job/163496808109)
restored tools and saved the missing harness key beginning 94d67b1d.
[Rust](https://github.com/auenkr/temporal-rs/actions/runs/52818118192/job/163496808164)
saved both missing release keys on trusted main, production ea23d6ff and
worker-batch eb8d9592. The binary difference check passed. These were
ordinary cache misses during reuse.

## Next candidate

Branch `wip/dec30-cron-retry-cabdd9a61` at
`38a0945797c51e7ee7ebc80bf0d3a0a34e3729c4` adds History
`a3480f8b2..5c6950c96` to `cabdd9a61`. The only difference across the
six source paths is the retained timeout test Clippy fix. The new
cron_three and cron_retry selectors default off and precede the existing
cases in that order. Shared reuse and cache guards are unchanged.
See [retry policies](history-state-cron-retry.md) and
[four-run orders](history-state-cron-three.md) for focused source runs.

[Full dispatch 52818309069](https://github.com/auenkr/temporal-rs/actions/runs/52818309069)
passed in 21m25s on attempt one. Twelve jobs passed, only affected skipped.
The matrix reference matched the candidate SHA. Workspace checks passed
retry_precedes_cron_until_maximum_attempts and both protobuf comparisons
matched 9,893 messages. [Verification](https://github.com/auenkr/temporal-rs/actions/runs/52818309069/job/163509825861)
reported 22 passing scenarios per report across 23 reports and 16 service
configurations. All ten artifacts matched the candidate and were unexpired.
Keep the staging SHA unchanged for reuse. This evidence is separate.
