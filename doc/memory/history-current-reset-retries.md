# Public reset of the running current execution

Use `current_reset=true` alone on History direct ReapplyEvents. This extends
[explicit base retries](history-public-reset-retries.md) at `69bd7f126`.
The earlier case retains its completed base and explicit run ID.

Each job runs both History directions through Go Frontend, replaces the
Frontend with Rust and repeats both directions on new workflows. Verify
the Frontend executable through /proc and the History executables, PID
change and increased shard range at each graceful handoff. Go Matching
stays in place. Both Frontends receive a workflow ID with an empty run ID
and the same nonempty request ID on every call in a sequence.

Poll and complete the first task without closing the workflow. Require four
events before reset and termination at event 5 on the original run with
its prefix intact. Reset at finish 4, repeat, replace History with the
new task pending, then repeat again. Check each response against the
current SQL row, execution count, start request mapping, reset failure
identities, shared prefix and schedule at event 5.

## Evidence

Both jobs at `e3695284f` passed formatting and twelve public calls each.
Each configuration covered four independent workflows and four History swaps.

- [Default job](https://github.com/auenkr/temporal-rs/actions/runs/52620322035/job/162832897887)
  and [trace](https://github.com/auenkr/temporal-rs/actions/runs/52620322035/artifacts/18186463185).
  Both retries returned the original fork with identical history, version,
  state and info bytes. Two execution rows remained including the base.
- [Rollback job](https://github.com/auenkr/temporal-rs/actions/runs/52620322035/job/162832897450)
  and [trace](https://github.com/auenkr/temporal-rs/actions/runs/52620322035/artifacts/18187037174).
  With history.enableResetWorkflowRequestIdDeduplication disabled each
  retry forked the latest current run, inherited the original start ID
  and terminated the preceding fork at 6. The execution count advanced
  from two to three to four. The failure's BaseRunId tracked the previous
  response even after changing History owners.

No Rust discrepancy appeared against pinned Go
`6f1263af4e13f70502187053004d4680d582e043`. No service or guard changed.
This covers sequential successful calls and a running base with no task
in flight. It does not cover concurrent current changes or a lost response.
Take the net delta from `69bd7f126` to omit the temporary push trigger.
