# Older linked roots with an existing closed owner

`t3/history-state-safety` extends the preserved `a16ff6dd4` handoff.
Probe 52083091666 at 9115229e7 allowed either delivery result and checked
owner preservation. Pinned Go 6f1263af4e13f70502187053004d4680d582e043
stored the older root without moving current in all four cases. Rust
returned NotFound for conflicting middle IDs and Unimplemented for an
unrelated owner and both post-failover cases. The probe's green status
meant ownership survived, not that the RPC results matched.

Go NDC compares close version then last running clock when choosing an
owner. An already closed older run stays closed under suppression. Rust now
checks the linked root's clock against its fetched close task ID and requires
a strictly newer closed owner when one exists. Only this older linked root
may cross the namespace version boundary, with the original cluster still
active and the event version mapped to that cluster. BypassCurrent stores
the run independently. Disagreement between two runs does not prove a
continuation. No missing middle is invented. The HistoryV2 ancestry walk
no longer contains a special missing-record exception. Intermediate linked
runs still require their existing ancestry and predecessor checks.

Paired Actions 52084757985 passed at e3315e81b2239f7c7bd7ca60eb68c8a272b2cc92.
Job 161049583560 ran all Go and 161049583908 swapped only standby History
for Rust. `state_backfill` used two disposable PostgreSQL clusters. The
strict checks required successful root delivery and duplicate replay both
before and after cold Go takeover, with a single initial fetch.

- Disagreement changed only the final run's previous ID in the test relay.
  The source root retained its real middle ID. Both persisted links survived.
- Competing ownership used a newer terminated execution with the same
  workflow ID and a separate chain at version 1.
- After namespace failover 1 → 2 → 11, a delayed version 1 root arrived
  behind its version 1 final run and separately behind a new version 11 owner.

Current ID, branch, last running clock, local histories and SQL ownership
were stable. The missing middle stayed absent. All six triple orders, both
pair orders, malformed guards and prior fork controls also passed.
Coverage excludes running or concurrently changing owners, incoming roots
newer than current, mixed-version event branches, and delivery of the
missing middle after conflicting links. The conflicting start is synthetic.
