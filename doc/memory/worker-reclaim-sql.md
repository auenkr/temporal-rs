# Scoped reclaim reads on PostgreSQL

[Actions 52503217942](https://github.com/auenkr/temporal-rs/actions/runs/52503217942)
passed at `c730a88e99f73476116f6806278b63a9b95e5fa2` over `07129a803`.
[Artifact 18138120203](https://github.com/auenkr/temporal-rs/actions/runs/52503217942/artifacts/18138120203)
contains the two independent raw traces, four full snapshots and runner
formatting applied before compilation and retained in the follow-up.

Pinned Go `6f1263af4e13f70502187053004d4680d582e043` dispatched
CountExecutionsAdvVisibilityActivity and GetNextPageTokenActivity through
its SDK test registry. Rust ran the scoped bindings via the local executor
and checked markers and completion payloads. Test adapters recorded run
IDs from the real SQL visibility managers, since the page activity itself
returns only a token. The two extra Worker dependencies are test-only.

| Namespace | Size | Count | Rows on successive pages |
|---|---:|---:|---|
| evals-reclaim-full | 2 | 6 | 2, 2, 2, 0 |
| evals-reclaim-full | 4 | 6 | 4, 2 |
| evals-reclaim-empty | 3 | 0 | 0 |

Both full scans returned run-5, run-6, run-4, run-3, run-2, run-1 exactly
once in that order. The first two tied on start time. The last two were
closed. Two rows had a non-default division. A seventh row in another
namespace was excluded.

Each initial query sets its own QueryTime. The checker required a valid,
stable timestamp per scan and compared all other token fields across
independent scans. Each peer then consumed all four raw continuation
tokens from the other, checking exact input, ordered IDs and output bytes
including QueryTime. Full final pages required an extra empty read.

The disposable PostgreSQL 17.5 database used the pinned visibility schema,
default read-only transactions and a role with SELECT on executions_visibility.
The workflow checked write privileges and compared all seven rows before
reads, after Go, after Rust and after Go resumed Rust tokens.

This covers static SQL data and registered local bindings. It does not
cover concurrent updates, live polling, production namespace resolution,
or other visibility backends. No startup wiring, deletion or activation
changed. The prior recording-provider probes cover typed errors and
rejected scopes in [counts](worker-reclaim-visibility.md) and
[pages](worker-reclaim-pages.md).
