# Outgoing History signals and BufferAll timer integration

`wip/dec31-signals-next-185e1172e` at `ad3b5ae138334a2d22745550dee5376eb0c292cd`
combines History `cff28c295..b0a093a46` and schedule `469df8102..b7dc25cad`
above `185e1172e`. History applied cleanly. Five scheduler conflicts covered
the focused workflow, Go selector, production comparison, buffer and generator.
The merged selectors retain `scheduler_pending_patch` and earlier timers and
add `scheduler_timer_all_limited` and `scheduler_timer_all`. The generator
keeps the time bounds and existing non-FIFO checks, using the new FIFO append
check for BufferAll. Cache actions, retry selection and the strict Worker
gate are unchanged.

[Formatting](https://github.com/auenkr/temporal-rs/actions/runs/52882433781)
checked `2a1a85eb5`. The runner formatted `buffer.rs`, `generator.rs` and
`outbound.rs`. Applying its patch reproduced Git tree
`b7ebf54568bfcceb50ccd778e2844936b000b518`. Go needed no changes.

The CI API showed zero runs for the formatted SHA before dispatch and one
afterward. [Full CI](https://github.com/auenkr/temporal-rs/actions/runs/52882585461)
passed on attempt one. Twelve jobs succeeded including [workspace checks](https://github.com/auenkr/temporal-rs/actions/runs/52882585461/job/163714698845).
Only `affected` skipped as expected for `full=true`. The [matrix verifier](https://github.com/auenkr/temporal-rs/actions/runs/52882585461/job/163724983412)
reported 22 passing scenarios in each of 23 reports. The eight attempt-one
eval artifacts and two binary artifacts were unexpired and matched the SHA.

The focused [outgoing signal](history-state-outgoing-signals.md) and
[scheduler](schedule-selected-handover.md) probes have separate evidence.
The [Worker attribution limits](worker-query-explicit-recovery.md) remain open.
