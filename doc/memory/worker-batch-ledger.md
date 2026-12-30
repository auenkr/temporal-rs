# Recovering a fixed batch with target receipts

[Actions 52863117844](https://github.com/auenkr/temporal-rs/actions/runs/52863117844/job/163649416661)
passed on `39a5f9db3` above `1402fe71f`. Dispatch `worker-closing-checkpoint.yml`
without inputs. It retains the original page, wire and request-ID comparisons.
The first prototype run double-read a Go diagnostic as a call. Only lines
beginning with the dedicated ledger marker now enter the protocol.

## Boundary under test

The [coordinator](../../evals/worker/testdata/closing/ledger.py) freezes eleven
workflow/run pairs in a disposable SQLite database for one namespace and
job. Both Worker test executables use the real cancellation processor with
explicit targets and concurrency one. Their mocked Frontends send calls to
the coordinator. Each call must match the next persisted pair and the UUIDv5
of `job:cancel:<workflow>:<run>`. A simulated service commits a first-writer
receipt per pair separately from the accounting commit. A repeated call gets
success even if the original winner differs. Only a matching receipt earns
credit. The model trusts unique request IDs and a durable winning record.

The driver kills the Worker test process and exits its coordinator without
cleanup. A new attempt reads pending pairs from disk. In the lost-reply
case, two successes were committed, three targets had closed and only eight
were still eligible. Re-listing would give 2 + 8 = 10. The saved set instead
includes the missing target. A second recovery after completion emits no
new calls. The after-reply case means the mock flushed the reply to the pipe,
without assuming the Worker consumed it.

## Results

Each row passed Go to Go, Go to Rust, Rust to Go and Rust to Rust.

| Interruption or control | Saved | Calls across attempts | Attributed |
| --- | ---: | ---: | ---: |
| Before third effect | 2 | 12 | 11 |
| Third effect committed, reply lost | 2 | 12 | 11 |
| Reply sent before accounting | 2 | 12 | 11 |
| Accounting transaction open | 2 | 12 | 11 |
| Third accounting commit complete | 3 | 11 | 11 |
| Last accounting commit complete | 11 | 11 | 11 |
| Another caller won | 2 | 12 | 10 |
| Winning ID unavailable | 2 | 12 | 10 |

The last two cases leave one unresolved target. Ten is not a passing live
batch count. The eleven credits in the positive cases are coordinator totals,
not a repaired public Describe result. The last-commit case requires no
replacement process because the pending set is empty.

## Limits

The prototype assumes an already durable selection and a simulated winner
record. It does not test live visibility pagination, multiple simultaneous
owners, a crash during initial selection, or production History storage.
[History replay](worker-cancel-evidence.md) can lose the winner ID. A shared
implementation would need a selection boundary compatible with query
semantics, durable receipts and fenced ownership. Do not convert submitted
queries to explicit lists or infer attribution from the estimate. The
[strict live gate](worker-batch-count-parity.md) remains open. Neither
Worker runtime nor its heartbeat schema changed.
