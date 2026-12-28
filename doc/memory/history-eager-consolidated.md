# Consolidated workflow activity eager comparison

[Evals 52179695355](https://github.com/auenkr/temporal-rs/actions/runs/52179695355)
passed all 12 `history_eager_peers` scenarios per owner on PostgreSQL at
`3bcc86d44dee5d34cfd9772f3c2b50e2a9e389ee`. Artifact `18004786549` contains
both reports, `history-peers/{go,rust}/calls.jsonl`, per-scenario listener
proofs and Matching logs. Go pin `6f1263af4e13f70502187053004d4680d582e043`.
Only History changed. Each scenario ran once.

Use the single code commit above on M2 base `c026d6b94`. It combines the
`ff79cb84c` workflow eager runtime, mixed grant fixture from `2e3ad58fc`,
paused control from `ec479cf28` and both cancellation cases from `4003e4799`.
The cancellation fixture runs within the same peer capture. HANDOFF,
standalone validity, takeover selectors and the strict union checker are
outside this delta. Avoid reapplying the individual fixture commits.

Each owner scheduled 18 activities. Nine returned inline and seven reached
Matching. All 16 deliveries joined to first-attempt completions by scenario,
run, activity ID and scheduled event. The only two undelivered schedules
were explicitly canceled in their scheduling workflow task.

- Six original eligible activities returned inline. Opt-out, disabled,
  denied, malformed and failed grant controls each dispatched once via Matching.
- The paused workflow had one scheduled activity, zero starts and no stored
  activity task at the paused snapshot. Unpause produced one Matching delivery.
- The controlled priority-ordered batch returned events 5 and 7 inline.
  Only event 6 reached Matching. History linked all three starts and completions.
- Cancellation removed schedule 5 in each of two distinct runs. Only the
  second run returned survivor 6. The histories had 11 and 14 events, with
  no Matching delivery during the three-second negative polls and empty
  Matching tables at both snapshots. The reporter checks both removed IDs
  and the exact survivor separately from the successful deliveries.

The injected grant decisions test History's handling of Matching responses.
Queue snapshots and bounded polls cannot establish indefinite non-delivery.
This run makes no claims about real contention, restarts, or aggregate RPC coverage.
