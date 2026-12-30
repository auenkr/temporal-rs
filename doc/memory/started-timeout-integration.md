# Started workflow task timeouts and execution expiry

Branch `wip/dec30-started-timeout-2a179d686` at
`0598f08b542e114a1c5b66df580ce8d00ff27c02` integrates History
`261ff6184..c799a015f` above `2a179d686`. Resolve the timeout test
conflict with `new_execution_run_id: link.into()` so the test can vary
actual and expected links independently. Both timeout initializers set
all fields. Omitting their redundant defaults preserves both lint fixes
and accounts for the only differences from the five incoming paths.

The new expiry_started and timeout_started selectors default off. See
[execution expiry](history-state-execution-expiry.md) and [run timeouts](history-state-started-run-timeout.md)
for separate focused receiver proofs. The strict eleven-history Worker
gate remains open. The checkpoint tests characterize the discrepancy.

The CI API returned zero prior runs for this SHA. The single [full dispatch](https://github.com/auenkr/temporal-rs/actions/runs/52831716909)
passed attempt one in 24m24s with twelve successful jobs and one skip.
[Workspace checks](https://github.com/auenkr/temporal-rs/actions/runs/52831716909/job/163542857582)
passed strict Clippy, started_timeout_requires_matching_force_close and
both closing_target tests. Both protobuf comparisons matched 9,893 messages.
The [verifier](https://github.com/auenkr/temporal-rs/actions/runs/52831716909/job/163556591929)
reported 22 passing scenarios per report across 23 reports and 16 service
configurations. The matrix reference matched the candidate and all ten
artifacts were unexpired and associated with it. Evidence is separate to
preserve the exact candidate SHA for main reuse.
