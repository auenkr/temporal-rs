# Reapplying inactive time-skipping options

Base `994b8eef5`. Manual **History direct ReapplyEvents** input
`remote_clock=true` also exercises the priority/request-ID option controls.
The disposable global namespace has local version 1, foreign version 2
and transition history disabled. Rust History runs first, then fresh Go
History handles independent workflows on the same Go Frontend and Matching.

Pinned Go `6f1263af4e13f70502187053004d4680d582e043` uses the updated flag
in service/history/workflow/mutable_state_impl.go and distinguishes init
from update in service/history/workflow/timeskipping.go. A config in an
event with a false update flag does not update the effective config.
Clearing an unconfigured run creates no TimeSkippingInfo. Clearing a
previously disabled config leaves TimeSkippingInfo present with nil config.

[Live comparison](https://github.com/auenkr/temporal-rs/actions/runs/52598371236/job/162757534590)
at `cb7cbc259` passed behavioral assertions and then failed on two rustfmt
line wraps. Both owners matched on full persisted TimeSkippingInfo,
options event attributes, worker-may-ignore flag, current run and pending task.

| Observation | Record version | Events | Effective SQL state |
| --- | ---: | ---: | --- |
| Fresh running target | 2 | 2 | Absent |
| Explicit clear | 3 | 3 | Absent |
| Disabled, limit 17 | 4 | 4 | Disabled, 17 |
| Same source retry | 4 | 4 | Disabled, 17 |
| Limit 42 with update flag false | 5 | 5 | Disabled, 17 |
| Explicit clear | 6 | 6 | Present, nil config |
| Separate terminated workflow reset | 3 | 6 | Disabled, 17 |

The reset kept the terminated base unchanged and attached options at 5
before task 6. Rust rejected a disabled config carrying a fast-forward
target and an enabled config after a valid priority event in a mixed batch.
No earlier mutation leaked. The previous negative control used nil clear,
which is valid, so it now uses an enabled config.

Only global inactive state without durations, skip count, fast-forward
configuration, target or timer stamp is newly loadable. Active virtual
clocks on global workflows still require transition replay, timer handling
and replication support. Existing local bounded skipping, client field-mask
updates, passive/component transactions and state sync guards are unchanged.
No cold reload, transition-enabled or virtual timer behavior is claimed.

[Retained verification](https://github.com/auenkr/temporal-rs/actions/runs/52601863438/job/162769551345)
passed on artifact 18178207503. It checked producer revision and digest,
34 direct calls, both negative controls, paired clock and priority SQL
sequences, unchanged eval and other Rust sources, byte equality after
formatting the producer time_skipping.rs, and Go and Rust formatting.
Original push filters restored and the temporary verifier removed.
