# Sharded migration parent

Isolated branch from `aaa77e600`. Pinned Go
`6f1263af4e13f70502187053004d4680d582e043` registers
`force-replication-sharded`. Call `migration::sharded::parent::register`
on a private registry. The fixture supplies mock metadata, count, child
and signal outcomes. No live replication, namespace changes or startup
registration are enabled.

## Dependencies

`ab58f5ffe` reuses the child timeout and empty header defaults from
`afbe462a2` and the continuation header from `25a98cce9`. Skip that
dependency commit when both changes are already present. It contains
neither deletion workflows nor the unrelated timed query callback.

## Protocol

Validate namespace, target and minimum shard capacity before metadata.
Check the effective per-shard cap against batch size after applying
defaults. Use the target shard count to derive concurrency. Count only
when the carried total is zero. The first run waits for the user-data
child to start with ABANDON policy. A resumed parent listens for its
completion without starting it again. A drained final range cannot finish
the parent before that signal arrives. The range worker has TERMINATE
policy and only one range may run at once.

The status query includes monotone progress for the current child run.
A previous child cannot move the count or token. A completed range
replaces the live estimate with its verified total and advances the token
only if more work remains. On a continuation hint, carry that token,
the count, rates, QPS samples and user-data state to the next run.

## Comparison boundaries

The Actions overlay reuses the user-data loopback service. Go records
commands and synthesizes the corresponding history events. Rust starts
cold on each full task. Both replay the Go-derived histories without live
activity bindings. Compare JSON inputs by fields and encoding metadata,
other child and continuation attributes directly, and local markers
without their machine-specific ReplayTime. Validation and terminal
failures compare their message, typed failure information and cause.
The continuation and resumed inputs are independent fixtures. This does
not test process replacement, a real remote cluster, cancellation, metrics,
or wall-clock retries.

## Evidence

[Actions 52257841811](https://github.com/auenkr/temporal-rs/actions/runs/52257841811)
at `b2e407453d86c03ec18853f77261cebcbe4a9e2f`, job 161604176395,
artifact 18033644157, passed nine Go and Rust replay pairs, 29 ordered
commands across 20 cold Rust tasks, the workflow library tests and focused
Clippy with warnings denied. The runner's rustfmt patch was empty.

| Cases | Tasks | Result |
|---|---:|---|
| namespace, target, minimum | 3 | Rejected before metadata |
| maximum | 1 | Rejected after both local metadata markers |
| fresh | 5 | Count, start both children, wait for the user-data signal, complete |
| ranges | 4 | Ignore stale run and decreasing progress, return 10 with the prior token, start a second range after drain |
| continue | 2 | Carry count 11, continuation number 2, token 07 02 and the QPS window |
| late | 3 | Wait for the outstanding signal on a resumed run, then fail on seed error |
| rejected | 2 | Propagate child start rejection |

Run 52256290169 showed why the Go replayer must receive OriginalExecution.
The user-data workflow ID depends on the parent workflow ID. Run
52256811014 exposed eager dispatch on the Rust count command. The pinned
workflow-only Go worker has no activity poller and sends false. Keep this
flag explicit and retain full command comparison.

Five of nine migration workflow names now have isolated registration and
mock replay coverage. None have production service registration here.
