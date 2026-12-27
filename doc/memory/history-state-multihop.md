# Reverse and multi-hop closed snapshot delivery

Actions 52075795920 at 2283bbbbd exposed a receiver difference. Pinned Go
6f1263af4e13f70502187053004d4680d582e043 accepted a completed second
attempt before its failed predecessor. Rust returned NotFound for the
predecessor. Ordered pairs had passed on both.

Actions 52078341647 at b9f42ce79da02eb90e2faa36282dd10661ef6e9c passed
both history-state-backfill jobs with EVALS_SCENARIO=state_backfill. Two
PostgreSQL clusters ran all Go or only standby History in Rust. The source
produced retry and explicit continue-as-new chains in each delivery order
`0 1`, `1 0`, `0 1 2`, `2 1 0`. Retry attempts 2 and 3 waited 2 and 4
seconds. Continue-as-new restarted at attempt 1.

Each of the 20 runs fetched remote history once. Duplicate deliveries,
chronological replays and replays after cold Go takeover preserved local
branch tokens, exact SQL histories, attempts and links. Current-only lookup
returned NotFound until the final run arrived. Late predecessors never
displaced it. The reverse triples retained the same final run IDs after
takeover in both jobs.

The receiver tolerates a missing predecessor only after validating the
incoming start and snapshot. A present predecessor must agree on its
forward link, version, status and retry progression. When current exists,
walk persisted starts back to the immediate child before accepting a
late predecessor. For 2 1 0 the root must point to 1, not 2. Linked runs
bypass current. All three malformed history tests passed, including cyclic
start links and the existing long task boundary checks.

Scope is closed single-version snapshots with transition history disabled.
These checks do not establish arbitrary permutations with missing middle
runs, mixed retry and continue-as-new within a chain, competing owners,
open workflows, cron, cross-version chains or longer chains.
