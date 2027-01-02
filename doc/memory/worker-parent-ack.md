# Parent-close claim and acknowledgement recovery

Base `680f10177e2d03002cfbf7a48745fa9cdbd6fdf7`. Run the
[Actions workflow](../../.github/workflows/worker-parent-sequential.yml) on
`t3/worker-parent-ack`. The [previous recovery fixture](worker-parent-recovery.md)
covered loss before authorization. This experiment adds two more controller
restarts to the same pending parent transfer. The application, peer services,
SQL and trusted test supervisor survive. Go pin
`6f1263af4e13f70502187053004d4680d582e043`.

## What permits progress

| Durable evidence | Disposition |
| --- | --- |
| Claimed, `issued=0` | The gate must commit issuance before returning a send permit. After the old controller is reaped, require an absent processor, a fresh successor canary and a local namespace ID check. Resume the **same** claim under the new epoch. |
| `issued=1`, unknown result | Do not reissue, even if a workflow lookup is empty. Hold for reconciliation. A workflow ID alone cannot prove delivery. |
| `issued=1`, exact signal | Persist the processor run and signal event ID for that handoff. A repeated matching transfer receives HTTP 208. History can finish the transfer without another signal. |
| Missing or conflicting evidence | Preserve uncertainty. No timeout, stale grant or process restart resets the issuance counter. |

The [SQL controller](../../evals/cmd/evals/parent_recovery_test.go) commits
one claim in epoch 2 and holds the request before any permit is returned.
The supervisor kills and reaps it, then starts epoch 3. The new process
commits `issued=1` before HTTP 204. Both the [Go overlay](../../evals/worker-readiness/parent_fixture.py)
and [Rust feature build](../../rust/crates/temporal-worker/src/parent_close.rs)
replace the successful signal response with Unavailable inside History. This
is fault injection at the transfer boundary. It does not drop network packets.
The injected lost termination reply remains a separate activity retry.

In epoch 4 the [supervisor](../../evals/cmd/evals/parent_ack_test.go) requires
another matching denied request from History, checks that reissue fails and
reads the processor by exact run in the pinned namespace. It verifies event
continuity, start run, processor type and queue, a single signal with the
expected name and payload, parent workflow and run, and both distinct child
records including namespace name, ID, workflow, run and policy. The original
parent and expected children come from SQL. It rejects missing evidence,
a different run, a different parent and a duplicate signal in memory before
persisting a receipt from the real history. The [Rust gate client](../../rust/crates/temporal-worker/src/parent_close/routing.rs)
and Go overlay distinguish permission to send from an existing receipt.

## Boundaries

This is an eval-only protocol for one batch, one slot, one disposable SQL
store and sequential owners. The supervisor writes the verified receipt and
supplies canary evidence. The gate trusts that supervisor. The HTTP response
counter measures replies selected by the gate, not durable queue deletion.
A permit lost after issuance with no matching signal stays held. Releasing it
safely needs end-to-end request deduplication or authoritative proof that an
old sender can no longer commit. No partitioned launcher, prolonged outage,
concurrent producer, retention expiry or simultaneous database and supervisor
loss is covered. No production route, shared polling or DLQ handling changes.

## Verified January 2, 2027

[Actions run](https://github.com/auenkr/temporal-rs/actions/runs/53288632929)
passed at `c0ee8bddc006b51cef4df23617c59ee162830e32`. The follow-up commit
applies the runner's formatting patch and adds this note. The [routing
artifact](https://github.com/auenkr/temporal-rs/actions/runs/53288632929/artifacts/18463741430)
contains the four controller logs per pair, `claimed-before-send.json`,
`issued-without-ack.json`, `uncertain-no-reissue.json`, `receipt.pb`,
`handoff.json`, `after.pb`, and the application child histories.

| Sequential Workers | Go History | Rust History |
| --- | --- | --- |
| Go, Go, fresh Go | passed | passed |
| Go, Rust, fresh Rust | passed | passed |
| Rust, Go, fresh Go | passed | passed |

All six final rows recorded `claims=1`, `issued=1`, `receipt_event=2` and
`acknowledgements=1`. Each History log contained one injected lost signal
acknowledgement. All normalized traces matched, with one signal in 12 processor
events. The final Worker on port 7259 handled both workflow tasks and the
successful second activity attempt. Child histories recorded one termination,
one cancellation request on a running child and no effect on the running
abandoned child. The [three Go History pending-activity regressions](https://github.com/auenkr/temporal-rs/actions/runs/53288632929/artifacts/18463356831)
passed independently.
