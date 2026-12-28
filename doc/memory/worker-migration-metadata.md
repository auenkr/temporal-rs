# Read-only migration metadata

Base `1068125b8`. Go `service/worker/migration/activities.go` implements
GetMetadata with NamespaceRegistry.GetNamespace and HistoryShardCount.
The sharded provider embeds that same activity. Both constructors in
`fx.go` take the local persistence shard count. DescribeTargetCluster
has a separate remote-cluster dependency and is outside this scope.

Rust `global::migration::Metadata` takes the shared namespace registry
and positive local history shard count. It accepts only GetMetadata
and ShardedGetMetadata. The fixture binds it under the existing build
feature, environment switch and test namespace gate for requests with
the disposable data prefix or empty selector. All other activities
retain their previous mocks or rejection. No service starts by default.

## Comparison

The Go SDK driver targets the classic and sharded queues with eager
delivery disabled. A tagged overlay calls the actual pinned Go methods.
Its nsregistry reads through an adapter over DescribeNamespace, with no
background watcher. Rust uses the running service's own registry backed
by disposable PostgreSQL. The Go control receives the fixture's configured
four shards. The expected namespace UUID comes from an independent
DescribeNamespace of the newly registered data namespace.

Each method and owner gets a first lookup, repeat lookup, nonexistent
name and empty name. Check the stored input, queue, attempt, service
identity, linked terminal event and result or application error. The
second lookup checks stable results without assuming any SQL read count.
This exercise does not simulate persistence outages. Go's registry
masks persistence errors as NamespaceNotFound, while Rust deliberately
propagates other persistence failures. No real handover, replication or
namespace deletion is attempted.

## Verified dispatch

[Actions 52275169890](https://github.com/auenkr/temporal-rs/actions/runs/52275169890)
passed at `5bf9d5ef0d2c790df3135203a6f2becb697274d1` with pinned Go
`6f1263af4e13f70502187053004d4680d582e043`. Artifact `18042387082`
contains 32 protobuf histories including 16 metadata cases, 12 routing
regressions and four catchup regressions. Both queues and owners
returned four shards and namespace ID `43ff9a6c-752e-4b92-aa8d-4a62091e2918`
on both reads. Missing and empty selectors matched NamespaceNotFound
and InvalidArgument respectively, including exact messages and
NonRetryable=false. The driver limits these calls to one attempt.
Runner formatting is retained in the notes commit.
