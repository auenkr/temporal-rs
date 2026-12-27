# Closed snapshots in all six three-run orders

Branch `t3/history-state-orders` extends the preserved `837593576` handoff.
Actions 52080402524 at 09c6a68d8 passed the Go control. Receiver job
161035527555 failed retry order `2 0 1` while installing root 0. The walk
from current run 2 tried to load absent run 1, returning NotFound for
`26645020-9312-4344-b927-9705f3df25ff` before run 1 could be delivered.

The receiver now accepts this gap only when the incoming root's validated
close names the missing run and the persisted current start names it as
its predecessor. The exception applies only to the second lookup after
validating the current branch, chain and version. A present middle run
still undergoes the normal ancestry checks. HistoryV2 callers provide no
snapshot child, so their missing-record behavior stays unchanged.

Actions 52081910658 at `398b792cd635137ed2ef957839df3504fa0cc376` passed
Go job 161040453690 and Rust standby History job 161040453330. Both used
`state_backfill`, PostgreSQL and pinned Go 6f1263af4e13f70502187053004d4680d582e043.
Retry and explicit continue-as-new each covered `012`, `021`, `102`, `120`,
`201`, `210` and both two-run orders. Each job checked 44 chain runs,
one remote fetch each, current ownership after each delivery, duplicate
delivery, chronological replay and cold Go takeover. SQL events, links,
attempts and destination branch tokens survived replay. Run 2 remained
current in `201` even while run 1 was missing. The receiver also passed
formatting and the remote snapshot malformed-history tests.

Only closed, single-version chains with transition history disabled were
tested. Longer gaps, mixed chain types, competing owners and concurrent
delivery remain unverified.
