# Matching task expiry and arrivals during graceful replacement

Base `52050a59d6000f02494306739e541dd0c78eb695` includes the original
cold-key experiment. The scoped stream, overload and late-arrival changes
through `4498e5fae` supply the private queue and existing receipt guards.
The Go submodule is `6f1263af4e13f70502187053004d4680d582e043`.

## RPC and dispatch audit

The pinned Matching descriptor lists 44 methods. All have handlers in
the Rust service, including the workflow, activity, query and Nexus paths.
Method coverage alone cannot establish identical dispatch behavior.

Go Matching constructs workflow and activity task expiry in
`service/matching/matching_engine.go`. The former uses `AsDuration` and
the latter uses `timestamp.DurationValue`, which delegates to it. Only
zero omits the timestamp. Rust converted the protobuf to an unsigned
duration, losing negative timeouts. A task already past schedule-to-start
could consequently enter the backlog without expiry. The shared add path
now clamps the signed duration to Go's nanosecond range before adding it
to the clock in a wider integer. This also preserves positive deadlines
beyond the signed Unix nanosecond range in the stored timestamp.

The focused comparison uses the pinned Go conversion functions and
`time.Time.Add` at the same instant as the Rust dispatch helper. It covers
zero, a negative subsecond borrow, negative seconds, positive carry and
both duration saturation directions. Rust also checks absence. This
component check does not exercise invalid timeout input through Frontend.

## Continuous admission

`matching_live_arrivals` keeps polling paused across the measured owner
change. An independent producer submits real workflows on a separate
fairness key in the same queue every 150 ms, subject to RPC time and a
160-workflow cap. Three barriers require a new submission to reach SQL
before shutdown, during single-member ownership and after convergence.
The producer rounds up to a multiple of four to preserve the last isolated
cleanup receipt. Every added workflow joins the pending map before polling
resumes. Its stored ID, run ID, fairness data, receipt and history use the
same checks as the original backlog. The extra key is excluded from hot
counter increments. The number of arrivals can vary with handover time.

## Evidence

[Run 53145830336](https://github.com/auenkr/temporal-rs/actions/runs/53145830336)
matched the six signed expiry vectors but stopped on Rust formatting.
[Run 53148102216](https://github.com/auenkr/temporal-rs/actions/runs/53148102216)
passed on `d4b5fcdbcecd54317e0bdeefaca7855dfb28e00a`, including formatting,
the expiry comparison and eight process handovers. The first trial uses
returning / fresh weights 2 / 4 and the second reverses them. Delays are
milliseconds from confirmed SQL insertion and include process replacement.

| Transition | Additional arrivals by trial | Trial 1 returning / fresh | Trial 2 returning / fresh |
| --- | --- | --- | --- |
| Go → Go | 24, 20 | 4987 / 4959 | 4842 / 4809 |
| Go → Rust | 24, 24 | 5006 / 4976 | 4995 / 4964 |
| Rust → Go | 24, 20 | 4945 / 4918 | 4960 / 4924 |
| Rust → Rust | 28, 12 | 6193 / 6166 | 4645 / 4616 |

All queues proved SQL admission in all three phases. The 176 additional
workflows brought the total to 2,232. All passed strict receipt and history
checks. Returning and fresh probes were the 49th and 50th receipts after
insertion in every trial. All 100 checkpoint entries matched. The hot
counter advanced from 148000 to 308000. Outstanding work reached 153–169
before drain. Both task tables emptied, final acknowledgements persisted
and all eight restart polls were empty with zero backlog.

This does not cover concurrent polling during the ownership change,
abrupt sticky retirement, unbounded arrivals or a latency objective.
