# Blocking dispatch after an ambiguous external resize

The [PostgreSQL revision fixture](worker-controller-resize-postgres.md) can
conditionally update capacity in its own transaction. The [external fixture](../../evals/worker/testdata/deployment_external_test.go)
places capacity outside PostgreSQL. It models an unconditional absolute
assignment to a service, with a separately held request or a lost response.
This is a deterministic simulation of a possible ordering. It makes no claim
about observed AWS behavior.

## What the gate protects

A committed insert claims one target before dispatch. A partial unique index
allows one unfinished operation per target. A separate primary key prevents
redelivery of an already finished operation. Namespace, workflow ID, run ID
and activity ID identify the operation across Worker changes. Each claim
uses a new database connection. No process-local mutex, open SQL transaction
or lease must survive the external call. Both Workers use the same loopback
dispatcher, and no unguarded production writer participates in this test.

The dispatcher returns an ambiguous outcome by closing the connection. The
replacement tries the same activity again, then a different activity for four.
Both must fail before dispatch. An independent target can still claim and
finish work. The unguarded control mirrors the newer assignment immediately.
The observer alone can release the delayed write or read a simulator-only
terminal record for the exact operation. It then marks that operation finished,
verifies that its key cannot be reused and signals the driver to request four
with a fresh ID. A normal successful reply also completes the matching claim.

## Recovery and availability

A pending row can mean a crash before send, an in-flight call, a lost reply
or a crash after success. A current capacity read cannot establish whether an
older request is still pending. Elapsed time, a Worker restart, an expired
lease or a client timeout alone cannot authorize release. A stale dispatcher
that can still send must also be fenced. Safe recovery needs authoritative
proof of terminal completion or cancellation for every possible outstanding
send, or provider-side conditional ordering. All writers, including registration
and operators, must honor the same target boundary. After that proof, reconcile
the latest intent and issue a fresh operation if needed.

The pinned ECS adapter supplies an unconditional desired count and no such
proof in this path. Without it the conservative policy blocks that target
indefinitely. The measured interval below includes the configured retry delay
and ends at an artificial recovery point. It is no upper bound on downtime.
This fixture does not add a production recovery mechanism or automatic queue.

## Focused evidence

[Actions 53054690440](https://github.com/auenkr/temporal-rs/actions/runs/53054690440)
passed at `75d29615cad5b1acabd2ac6a28c3f33eff8d2d7b` from `5cec8f3b3`.
Use `deployment-provider.yml` with `controller_lifecycle=validation` and
`public_delete=false`. The [artifact](https://github.com/auenkr/temporal-rs/actions/runs/53054690440/artifacts/18367606252)
contains `rust-go/resize-external.tsv`, `resize-external-7.pb`,
`resize-external-2.pb` and `provider.log`. All 16 resize histories replayed
in Go. The receipt-only control still reproduced both unseen stale overwrites.

| Handoff | Ambiguity | Unguarded | Serialized | Observed block |
| --- | --- | --- | --- | --- |
| Rust to Go | Held write for seven | Newer four overwritten by seven | Three stayed until drain, then seven, then fresh four | ≥12.035 s |
| Go to Rust | Two applied, reply lost | Four applied immediately after two | Two stayed until terminal proof, then fresh four | ≥12.003 s |

Both runs recorded `dispatch=true,false,false,true` for the original call,
replacement retry, different request and fresh post-recovery request. Times
start when the observer sees the pending retry and end after the exact claim
is released. The configured retry interval is 12 seconds.
