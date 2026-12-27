# History readiness, queue checkpoints and buffered import

The first buffered integration was b0d92a0a62efe377fb5092035fde6ff21c5ac877.
Use pinned Go 6f1263af4e13f70502187053004d4680d582e043. The base is
68ee3ba3c with the evidence from 429d54716. Global restore 52051290072
passed 27 of 28 first attempts. The failed gap receiver passed unchanged
in job 160960152791 after Go Matching unloaded its queue during a namespace
change. See history-wave2.md for the separate stale-owner and timing observations.
The direct ownership probe stays outside this integration.

The scheduler includes ce8a3ab61 and 8a990262f. After initial shard
acquisition, replication starts concurrently with the five-second wait for
both History health names. The wait does not gate RPC execution. The initial
integration 50b5ecc3b failed Clippy in 52057461652. Removing the redundant
default initializer in DescribeScheduleResponse was the only scheduler
correction before the next run.

The queue changes take only f668010b6, e68d754ba, 1e95e9efc, 94c1bdc04
and d8b5e2fb3. Failed checkpoint writes use downward jitter with a 100 ms
initial interval and 5 s cap. Success clears the failure count. Keep the
ordinary retry miss as evidence. This change does not explain that miss
or modify the 45 s budget, ordering checks or timed workflow deadlines.

The import merge includes c7008981b and its notes 5cc175a88. In isolated
52057502454 Go replay wrote a fourth physical row for the tied loser.
Rust retained three. Both exposed nodes 1, 3 and 4. Check the visible
history, buffered signal and stable execution row separately from physical
retry counts. See history-import.md for the event boundaries.

## Corrected integration

CI 52058816666 reached the dependent History crate and found another
redundant default in CreateScheduleResponse. Removing just that line gave
24dca246768458c93c130daa4f5c8bfd72f8a9ce. On that SHA:

* 52060615021 job 160972543005 matched 200 generated sequences and
  923 restarts using Rust-written state, including the two Rust checkpoint
  controls and Go close window. Restart job 160972543309 also passed.
* 52060642269 job 160972633177 ran queue_executors at debug level, one
  iteration. All nine configurations passed. The original speculative
  timeout assertion checked return within 20 s, without checking the returned
  update error. See the independent stale completion regression for that gap.
* 52060624638 and 52060632952 ran scheduler_once and scheduler_recurring
  with history_trace=true and only History replaced. Each implementation
  replayed one target at token 2 and three finite ALLOW_ALL targets at
  token 4, respectively. Remaining actions reached zero in both cases.
* 52060620146 passed all four buffered import swaps, 52060617404 passed
  History compatibility and 52060646842 passed history_handoff.
* 52060637512 scheduler_public_trace passed. Strict scheduler_restart
  52060628766 job 160972589455 observed three immediate and three settled
  replacements each on Go and Rust. All twelve reported readiness and
  membership in 5.31–5.57 seconds, then a single successful CreateSchedule.

## Extended outage

32e22be08 adds the unlimited schedule. The strict comparison failed twice,
52060784186 and 52063446976. Artifacts 17957571031 and 17958472669 show
respectively two and three peerless CreateSchedule connection refusals
to 127.0.0.1:7234 on Rust replay after a 31 second outage. Go had none.
In the first run both sides were serving and in membership after 36.32 s.
Both caught up the two missed intervals and completed Create, Describe and
Delete on a connected peer. This leaves first-attempt parity unresolved.
Do not count those functional results as a green trace.

Full CI 52060453956 passed at 24dca2467. All nine focused workflows
listed above and CI passed on that exact head. Keep the unlimited outage
runs on their later revision separate.

## Shared verification inputs

The combined runner retains the ten scenarios from c25f5ba0f. It adds
signal_with_start, schedule_task and update_close. The termination and
unbind scripts retain their own takeover-order and probe-count assertions.
Raw V2 uses the original disposable database names in a separate workflow.
ReapplyEvents uses global restore and must stay separate. The transport
comparison uses both normal operation and connection loss.

The production-only retry stamp pick 48063ca87 is present once, as
0bb294013, after 52067240680 passed. Cancellation and activity failure
limits are outside this revision. The namespace refresh period is unchanged.
