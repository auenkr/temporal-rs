# Parent-close dispatch after controller loss

Based on `e9a0d69d7307c861c71e95e83d4e6379261e6f9e` and the
[scoped History comparison](worker-parent-rust-history.md). Use the
[Actions workflow](../../.github/workflows/worker-parent-sequential.yml)
on `t3/worker-parent-recovery`. Each pair gets disposable PostgreSQL databases.
The fixture creates a separate `eval_parent_handoff` table. There is no
Temporal migration. Go is pinned to `6f1263af4e13f70502187053004d4680d582e043`.

## Recovery sequence

The [gate process](../../evals/cmd/evals/parent_recovery_test.go) handles real
History dispatch checks over loopback. The [test supervisor](../../evals/cmd/evals/parent_sequential_test.go)
starts and reaps Workers, checks executable identities, drives canaries and
records observations in SQL. These are separate processes. Only the gate is
killed. History, Frontend, Matching, PostgreSQL and the supervisor survive.

1. Epoch 1 binds one parent run and exactly two actionable children. The
   application parent also started an abandoned child. History leaves it out
   of the processor batch. Drain port 7239 and confirm exit before starting
   7249. Record the successful workflow and activity canary run on 7249 as
   `verified`. Dispatch still requires a separate conditional grant.
2. Kill and reap the controller before that grant. Check the processor is
   absent during the outage. The replacement controller atomically increments
   the epoch, clears the proof and enters `uncertain` before binding the same
   endpoint. It reloads the exact batch and PIDs from SQL. A new denied check
   for that batch and Frontend NotFound establish that routing remains held.
3. Start a different handoff for the same pending transfer. Reap 7249 before
   starting a new process of the successor implementation on 7259. Verify
   both task kinds using a fresh canary. Against the otherwise grantable row,
   replay the complete old decision and four variants, each substituting one
   stale field (epoch, handoff UUID, canary run or PID). Every conditional
   update must affect zero rows. Require another actual denial from History.
4. Recheck the current namespace ID and executable. Only the current decision
   may authorize, and a repeat must fail. The HTTP handler matches the exact
   batch and checks process presence before atomically claiming that grant.
   Only one update can return 204. Require one claim before closing the row.
   The activity's injected post-commit failure is independent of the gate.

## Limits

- This proves controller loss before authorization under a surviving trusted
  supervisor. The supervisor supplies the successful canary run and process
  observations. The gate cannot independently attest those proofs. SQL
  generation checks reject stale writes. They cannot revoke an HTTP response
  already in flight or fence an uncooperative launcher.
- A crash after claiming and before a durable signal can strand the transfer.
  Resolving that window requires an idempotent dispatch protocol with durable
  acknowledgement and reconciliation. The one-claim rule deliberately fails
  closed. Do not infer exactly-once delivery, partition safety or recovery
  from database loss, PID reuse or a simultaneous supervisor failure.
- The Go runner overlay and Rust `eval-parent-routing` History feature remain
  scoped to this experiment. Rust Workers use the standard binary. No shared
  poller, production routing, namespace admission or DLQ behavior changes.

## Verified January 2, 2027

[Actions run](https://github.com/auenkr/temporal-rs/actions/runs/53285774813)
passed at `08372702966453414637d925a10f86b80ba3ff34`. The follow-up applies
the same formatting patch used before compilation and adds these findings.
The [recovery artifact](https://github.com/auenkr/temporal-rs/actions/runs/53285774813/artifacts/18461177867)
includes both controller logs, process paths and exit order, three canary
histories, final SQL row (`handoff.json`) and processor and child histories.

| Worker sequence | Go History controller PIDs | Rust History controller PIDs |
| --- | --- | --- |
| Go, Go, fresh Go | 32980 then 33180 | 34246 then 34412 |
| Go, Rust, fresh Rust | 33401 then 33590 | 34658 then 34859 |
| Rust, Go, fresh Go | 33808 then 34004 | 35076 then 35271 |

All six normalized traces matched. They show ten holds including the outage,
uncertain recovery and rejected stale decisions, then fresh release and one
SQL claim. Each processor received one signal and completed in 12 events.
Port 7259 owned both workflow tasks and the successful second activity
attempt. Each child trace recorded one termination, one cancellation request
on a running child and no effect on the running abandoned child. The
[three Go History pending-retry controls](https://github.com/auenkr/temporal-rs/actions/runs/53285774813/artifacts/18461835948)
also passed on this revision.
