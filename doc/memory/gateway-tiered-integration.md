# Gateway deadlines and tiered ACK integration

Candidate f0ab2897d509c339eb998de9e6ea4b7d37932195 on
wip/dec30-gateway-tiered-5d4ebe562 combines the net changes from
35add9197 and c03bf0986 on 5d4ebe562. The 15 changed files match their
respective source branches. The existing cache actions, CI workspace
checks, evals matrix and focused evals workflow are unchanged. The two
added workflows retain manual triggers, their build modes, assertions
and evidence uploads.

[Full CI 52747410206](https://github.com/auenkr/temporal-rs/actions/runs/52747410206)
was dispatched once with full=true after the CI workflow API returned zero
runs for this SHA. The full route skips the affected-package selector.
[Workspace check 163255531158](https://github.com/auenkr/temporal-rs/actions/runs/52747410206/job/163255531158)
passed in 13m16s. Logs confirm all four regressions ran successfully.

- only_local_query_expiry_becomes_deadline_exceeded
- slower_lane_limits_cleanup_but_high_controls_failover
- reject_mode_mismatch_isolation_and_inconsistent_scopes
- final_heartbeat_retries_within_the_throttle_interval

Go verification matched 9,893 protobuf messages, including seven named
cases and 8,937 byte-identical results. Go server and SQL tool validation
hit the cache. The modified evals tree required a fresh harness build.

## Scope

Full CI does not invoke the two manual workflows. See the
[gateway evidence](frontend-gateway-history-query-deadline.md) for the
32 timeout observations and recovery across four combinations. The raw
HTTP/2 outcomes still differ between Go and Rust History. See the
[tiered ACK evidence](history-tiered-replication-ack.md) for pinned
replay across stream epochs and the limits of the live probe. Independent
LOW payloads, live flow-control stalls and Rust standby remain outside
that probe. No additional manual probes were dispatched for this candidate.

## Combined run inventory

Attempt 1 passed on 2026-12-30 from 12:12:17 to 12:42:38 UTC, 30m21s
including queue time. Twelve jobs passed. Only affected (163255533623)
was skipped as expected. Rust restored its dependency cache, rebuilt both
release variants on exact misses and verified distinct executables.
[The final job](https://github.com/auenkr/temporal-rs/actions/runs/52747410206/job/163271963598)
verified 22 scenarios in each of 23 result files covering all 16 service
combinations, including the repeated Go controls.

| Job | Job ID | Seconds | Artifact ID |
| --- | --- | ---: | --- |
| check | 163255531158 | 796 | none |
| Build Go | 163255531367 | 130 | 18239548460 |
| Build Rust | 163255531501 | 836 | 18241356053 |
| baseline | 163265663735 | 388 | 18239714182 |
| rust_together | 163265663782 | 559 | 18240184184 |
| rust_history | 163265663817 | 569 | 18242000640 |
| rust_frontend | 163265663819 | 578 | 18241517601 |
| rust_history_matching | 163265663855 | 556 | 18241223531 |
| rust_frontend_history | 163265663883 | 570 | 18241307295 |
| rust_matching | 163265663938 | 581 | 18240773237 |
| rust_frontend_matching | 163265664081 | 590 | 18240024197 |
| All combinations passed | 163271963598 | 7 | none |
