# Combined staged import comparison

The import fixture, workflow and engine match between af0557a1a and
ee8288075 before this change. Start from af0557a1a. Run 52266144005 at
fceaa84dc already covered valid-first overlap, ordered rejection-first
recovery, mixed-owner rejection swap and multi-host controls. Keep those
paths intact, including the receiver lease recheck. Do not pick the
overlap fixture again.

Production b9c41a747 applies 77124d417 once. The fixture merges 9c6239683
and d9cca715b through the existing acceptStage token validation. Each mode
uses its own workflow and logs. Original mixed evidence 52137205929 and
fork evidence 52141762850 belong to earlier trees. The fork baseline
52139866521 exposed rejection at Rust creation or replay of a Go token.

For each pair A → B, A stages through 3 and B checks rejected suffixes.
In the fork case B extends through 4 at version 1, A forks after 3 with
events 4 and 5 at version 11, B replays and commits, and A reads both
branches cold. Require five physical nodes and one published execution,
unchanged histories on replay, original event 4 on the old branch, exact
current batches at nodes 1,3,4,5 and SQL next ID/write versions 6/11/11.
The mixed continuation without a fork has four physical nodes. Version
11 is synthetic. This covers a single sequential batch-aligned fork.
Overlap remains a separate single-version test. No simultaneous divergent
writers, nested forks or live namespace failover are exercised.

Combined Actions result pending.
