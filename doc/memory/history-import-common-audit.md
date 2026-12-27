# M6 common revision: supplemental History import evidence

[History import 52182902111](https://github.com/auenkr/temporal-rs/actions/runs/52182902111/attempts/1),
attempt 1, `workflow_dispatch` on `wip/m6-seven`, succeeded 2026-12-27
22:42:37–23:04:48 UTC. All four jobs and artifact records point to
`04467fbd5665f69ae740c43f29a7543a1bc8bb6a`. Each checkout logged Go
`6f1263af4e13f70502187053004d4680d582e043`. Rust tree
`5a793f9cd595a384db9e06e06052139e059b49d8` matches frozen revision
`d8558c22893520e22583e1f419bf2b47f7d91756`. Workflow blob
`6424aa851ed13897dedf9cc16b62d079d111b80e` uses import test overlay
`33874ec17ef7b645129dcf6c0703a0859dd61c73`.

## Job console evidence (UTC)

| First → second | Job | Import OK PID @ time, first → second | Passive History / retained original events at |
|---|---|---|---|
| Go → Go | 161364327518 | 16169 @ 22:57:02 → 16387 @ 22:57:13 | Go peers / 23:03:45 |
| Go → Rust | 161364327210 | 27724 @ 22:51:55 → 27947 @ 22:52:06 | Rust PID 34766 / 22:58:41 |
| Rust → Go | 161364327513 | 16671 @ 22:57:43 → 16889 @ 22:57:54 | Go peers / 23:04:29 |
| Rust → Rust | 161364327471 | 17054 @ 22:57:45 → 17269 @ 22:57:57 | Rust PID 24167 / 23:04:34 |

`evals/history-import/testdata/import_test.go:93` checks the gRPC peer
`127.0.0.1:7234` and logs the launched History PID, method and status.
Samples above are `ImportWorkflowExecution OK` from the crash fixture.
Each job independently logged exact cold nodes `[1 3 4 5]` for handler
crash, lost responses and interrupted import (lines 330, 356, 393).

Only the full fixture demonstrates `ReplicateEventsV2` (lines 1230–1287).
It targets `127.0.0.1:8234` directly, with client retries disabled. The
first batch may be retried by the readiness loop; the next batch and each
redelivery must return nil. The final marker requires current run version 1,
SQL `1|3`, started-state checks, unchanged execution and version history
across retries, and the original third batch. The independent standby uses
the second implementation (`evals/cmd/evals/global_restore.go:269`): Go
peers include History unless Rust History is launched separately. This is
launch configuration plus successful calls and state readback, not a second
peer interceptor. No Go standby PID or per-call standby status trace is
reported by this fixture.

## Actions artifact metadata

| Artifact | ID | API SHA-256 |
|---|---|---|
| history-import-go-go | 18005933115 | `2e813d665c61a636d8e8fd3e9c17ccf648cdd2887212b0a32043b48bc5d19a49` |
| history-import-go-rust | 18005866781 | `f3e8487f4faceb49dc018cc4fa8d09f4030755b4741a820c3aa0a2fdbcb0990b` |
| history-import-rust-go | 18006540993 | `20ec93b2ac2d5df63dab6e1574f37dce2a2800d92da038444b2a9497f3cf41fb` |
| history-import-rust-rust | 18005358442 | `676bba28ecca4449a07bc5259f8bcea17b3408f0287e0eb256270ba86586b916` |

The workflow uploads `logs/` for three days, not the temporary test tees.
Digests are from Actions metadata, not locally recomputed. Both methods
are supplemental only; no strict inventory change. Exclude rollback run
`52180679981` at `2caf28b3773333cd229438a8296556c90e426540`: same Rust
tree, different workflow, overlay and cluster helper.
