# History node committed before mutable state

On `16e5bf3ba` take `c3be7e772` and its manual cleanup together.
[Actions 52501166256](https://github.com/auenkr/temporal-rs/actions/runs/52501166256/job/162423185762)
passed at `c3be7e772f817cb95d79967eb95ed079fc0c489d` via a temporary
branch trigger. [Artifact 18136473633](https://github.com/auenkr/temporal-rs/actions/runs/52501166256/artifacts/18136473633)
has digest `sha256:ed75ee3fc417d5dc127a701ba6b835aa3eff26b0e2a3555c8e20556217255182`.
For public replay set CANARY_SPLIT_APPEND, CANARY_APPEND_FAULT,
CANARY_CURSOR_CRASH, CANARY_SWAP_HISTORY and CANARY_OPEN_CURSOR to true.
Keep CANARY_REVERSE_APPEND off. SQL reconciliation ran on the original
disposable databases. Retained public replay alone cannot repeat that step.

Both implementations append history before updating mutable state.
The disposable PostgreSQL trigger blocked the target request's insert
into signals_requested_sets. Backend waiters 1820 and 2160 were blocked
by the fixture lock before SIGKILL. Independent reads during the wait
and after death showed exactly one target node, no signal ID, and an
unchanged next event ID. Releasing the lock aborts any surviving writer.
No production code changed.

Rust Frontend PID 23376 stayed fixed. Requests used run ID
`01a2c15f-2e62-7093-ba81-af552db89f1c` plus -append-1 and -append-2.
Both originals returned Unavailable. Exact retries preserved all fields.

| History recovery | Node | Public events before retry → settled | Superseded transaction | Retry transaction | Next batch predecessor |
| --- | ---: | --- | ---: | ---: | ---: |
| Go → Rust | 329 | 328 → 332 | 1049435 | 2097154 | 2097154 |
| Rust → Go | 333 | 332 → 336 | 2097165 | 3145730 | 3145730 |

Each retry committed one signal ID and one logical signal. PostgreSQL
retained both physical versions of each node. The checker requires each
superseded version to match the independently recorded transaction and
bytes before and after death. Both versions must share the prior
transaction, branch, shard and signal attributes. The following batch
must reference the newer transaction. Only these two witnessed older
versions are excluded from the final SDK event comparison.

The saved cursors resumed at 57 and 142. Both arms matched pinned Go
on all 12 page lengths, events 312–336 on the final open page and 361
predecessor positions. SQL verified 18 histories, 18 executions, 12
current rows and 18 visibility rows. All 70 public, 30 ordinary SQL
and six transaction mutation checks passed. The control ran without
faults. This covers explicit retries on one branch per run. It does
not establish eventual deletion of superseded rows or database failover.
