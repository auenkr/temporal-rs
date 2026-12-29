# Guarded System Worker migration registration

Based on `5415d22a6` and Go `6f1263af4e13f70502187053004d4680d582e043`.
Use `Global::isolated(...).with_migration(classic, sharded)` only in
a dedicated `evals-migration-<suffix>` namespace. Both providers are
mandatory. No provider is constructed by the service. The default is
disabled. The runtime checks the namespace and plan before polling, and
activity callbacks check the bound namespace again before invoking a
provider. The namespace restriction does not sandbox arbitrary provider
code. Use mocks only.

| Queue | Workflow registrations | Activity slots |
| --- | --- | --- |
| `default-worker-tq` | catchup, force-replication V1 and V2, namespace-handover V1 and V2, classic user data | 13 classic and 15 sharded |
| `temporal-sys-migration-activity-tq` | none | 13 classic |
| `temporal-sys-migration-sharded-activity-tq` | sharded parent, sharded worker, sharded user data | 15 sharded |

Go's `service/worker/worker.go` retains both dedicated activity sets on
the default queue for compatibility. Its `migration/fx.go` separates
sharded workflow and activity workers on the same queue. Rust uses one
registry there with distinct pollers for each task kind. Both dedicated
queues use the preemptable caller type. The default retains its existing
background-high caller.

## Evidence boundary

The six reusable jobs exercise the same `Bindings::bind` used by
`Global::queues`. The Go fixture uses a synthetic queue named
`fixture`. Rust selects the corresponding registry for each family.
Catchup uses closed history replay with a second outcome observer.
The other eight workflows also process captured workflow tasks and
compare commands. Classic and sharded local mocks go through the
injected providers. Replay rejects unexpected provider calls.

The user-data job reflects exported methods on Go's classic and
sharded activity types, including embedded methods. A test-only
workflow drives these names as local SDK calls on each registry,
including the otherwise activity-only queue. This checks provider
selection and callback dispatch. It does not exercise network polling,
remote activity semantics, a live Global worker or cluster operations.
No migration start, replication client or handover client is installed.

## Combined verification

[Actions 52266663308](https://github.com/auenkr/temporal-rs/actions/runs/52266663308)
passed all six jobs at `86982c71b7715ec7c203a36ed393b98fd6f65a92`.
Runner formatting is retained in the notes commit. All suites ran focused
Clippy with warnings denied. The artifacts contain 67 paired closed
histories and 471 paired command records.

| Suite | Histories | Command records | Artifact |
| --- | ---: | ---: | --- |
| Catchup | 6 | replay only | 18039055952 |
| Classic V1 / V2 | 7 / 7 | 51 / 49 | 18037833480 |
| Handover V1 / V2 | 12 / 12 | 150 / 135 | 18039390285 |
| Sharded parent | 9 | 29 | 18037617660 |
| Sharded worker | 8 | 39 | 18038161791 |
| User data | 6 | 18 | 18038132228 |

Both exact handover gates and the classic V1 count gate passed. Classic
V2 checked ten local calls. User data additionally rejected five invalid
namespace choices and passed all 56 expected callback slots (28, 13, 15).
Registration coverage is nine of nine under the explicit test opt-in.
There are zero automatic migration registrations in production.
