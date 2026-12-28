# System Worker lifecycle

Base `b11f702fdb7b13d6c0fc5026501e63dc62bc3b9d`, pinned Go
`6f1263af4e13f70502187053004d4680d582e043`. Go starts global and per-namespace
workers together. Rust previously rejected both settings together. With
`worker-batch`, set `TEMPORAL_WORKER_GLOBAL_EVAL_NAMESPACE` to a dedicated
`evals-` namespace and `TEMPORAL_WORKER_BATCH_NAMESPACE` to a different
tenant. Both managers must register before health becomes serving. A later
registration failure cancels and joins earlier managers. Shutdown joins both.

The lifecycle comparison keeps Go Frontend, History and Matching PIDs stable
on disposable PostgreSQL, replacing only Worker with the same implementation.
Each phase submits one public batch termination and one empty parent-close
signal. The Go global queue is in temporal-system; Rust uses an isolated
namespace, not production system queues. The test inspects executable paths,
process arguments, activity attempts, task identities and target termination.
It does not interrupt in-flight work or test a multi-member ring.

Run 52219899714 failed container readiness quoting. In 52219993804 both
Frontends rejected direct starts on temporal-sys-per-ns-tq. Use the public
batch operation rather than bypassing that restriction. Run 52221027744 was
superseded by the combined revision.

Run [52221317140](https://github.com/auenkr/temporal-rs/actions/runs/52221317140)
passed at `44f7595409aab44bce59d21fc45cca93ff5cc92f`. Go job 161487665386
and Rust job 161487665107 each recorded one parent-close activity and one
termination in each phase. Rust tenant identities changed from rust-worker-34152
to rust-worker-34285. The local argument test and server startup/drain test
both ran. This revision included name selection and rename but not mark.

Run [52222956981](https://github.com/auenkr/temporal-rs/actions/runs/52222956981)
passed the same gates at `0ff1a3acc7db50984123bc263dc52b301f12094b` including
the mark binding (Go 161492926132, Rust 161492926643). Later picks through
`4226caebb` add the isolated deletion sequence and sequential namespace
ownership comparison. Their evidence is separate: 52222790163 (five mock
sequences and replay plus 26 activity cases) and 52220973862 (both takeover
directions and cleanup). Neither is a lifecycle run at the combined tip.

Mark, name generation and rename are registered only on the scoped default registry
and reject non-local calls. They take one, two and three ordered strings respectively.
No rename event sink, deletion workflow or live namespace mutation is enabled
by this comparison. See worker-delete-namespace-name.md for mock parity.
Batch checkpoint, scheduler errors, replication cleanup and mixed executor
results in the other Worker notes are separate runs, not integrated coverage.
