# History readiness, queue checkpoints and buffered import

The combined code and fixtures are b0d92a0a62efe377fb5092035fde6ff21c5ac877.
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
correction after that run.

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
