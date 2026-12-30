# Finite cron retry limits and pending schedule resume

Branch `wip/dec30-finite-schedule-082391957` at
`6b6d8e9eb3af975f43e7c8bfadc5dc527ccd915b` combines History
`5c6950c96..a45f314d2` and schedule `b65dbed11..d906a0902` above
`082391957`. The History extension beyond `cc709ca28` landed before
dispatch. All ten schedule files match the source. History retains the
Clippy correction removing a redundant default in the timeout test.
The backfill selectors cron_types and cron_finite default off and precede
existing cases in that order. Shared reuse, attempt and cache guards are
unchanged.

## Focused source evidence

- [Finite limits](history-state-cron-finite.md) passed [52818349126](https://github.com/auenkr/temporal-rs/actions/runs/52818349126).
- [Non-retryable types](history-state-cron-types.md) passed [52820961984](https://github.com/auenkr/temporal-rs/actions/runs/52820961984).
  Matching types take precedence over retry exhaustion.
- [Pending schedule resume](schedule-selected-handover.md) passed [52804013345](https://github.com/auenkr/temporal-rs/actions/runs/52804013345).
  Only the instrumented chain permits resume with the selected manual
  pair and zero remaining limited actions.

## Combined verification

[Full CI](https://github.com/auenkr/temporal-rs/actions/runs/52822506202)
passed on attempt one in 22m22s after one dispatch. Twelve jobs passed
and only affected skipped. The referenced matrix matched the tested SHA.
[Workspace checks](https://github.com/auenkr/temporal-rs/actions/runs/52822506202/job/163511544296)
passed cron_retry_boundary_uses_the_policy_limit and
cron_type_match_precedes_exhaustion. Both protobuf comparisons matched
9,893 messages. The [verifier](https://github.com/auenkr/temporal-rs/actions/runs/52822506202/job/163524359322)
reported 22 passing scenarios in each of 23 reports across 16 configurations.
All ten artifacts matched the candidate and were unexpired. The focused
runs above are separate from this matrix. Keep the candidate SHA intact
for main reuse.
