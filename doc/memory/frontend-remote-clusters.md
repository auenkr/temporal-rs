# Remote cluster bootstrap through Frontend

Use `namespace-smoke.yml` with `global_restore=true frontend_bootstrap=true`. The focused matrix runs `evals global-restore` with `EVALS_SCENARIO=frontend_bootstrap`, `FRONTEND_IMPL=go` or `rust` and `RESTORE_RUST_PEERS=go`. The active and standby Frontends listen on `127.0.0.1:7233` and `127.0.0.1:8233`. Each starts directly on an empty PostgreSQL schema with the chosen binary. The standby config names its master so startup validation can run. Both Operator listings must initially contain only the local row. History, Matching and Worker stay on Go `6f1263af4e13f70502187053004d4680d582e043`. This is a two-cluster comparison outside the single-port `evals run` trace.

The first lookup must use the supplied gRPC address. A name-based client requires the cache entry that this operation creates. Both Rust APIs use the existing RPC factory and Admin timeout to call `DescribeCluster`. The remote supplies the cluster ID, name, HTTP address, tags, failover settings and shard count. The caller supplies the gRPC address and independent connection and replication flags. The persistence manager checks immutable fields and compares the version read before save. Admin preserves remote errors while Operator wraps connection and persistence failures. Operator removal requires a cache hit. Admin deletes an absent row successfully on PostgreSQL. Both reject removal when a live replicated namespace references both clusters.

The initial pair passed `51992400479` on `e687f3b96`. The stronger follow-up changes only the eval. It compares Workflow `GetClusterInfo` to Admin `DescribeCluster`, creates and updates through opposite APIs, reads both `ListClusters` views, removes unused links, recreates them, and verifies the replicated namespace via Workflow `RegisterNamespace` and `DescribeNamespace`. It checks `FailedPrecondition` and the retained rows after Admin and Operator `RemoveRemoteCluster`. Only invalid metadata controls use a synthetic local Admin responder. Successful `AddOrUpdateRemoteCluster` calls always target a real peer.

Scope is plaintext loopback gRPC and PostgreSQL. This does not establish client certificate behavior, audit event parity, concurrent conflicting writers, or a production failover workload.

## Paired results

Actions `51993291219` passed both jobs at `8918c7062deb8645eec22d4bb6496cf819271b0c` based on `e4a77e11c`. The job logs show the actual binaries and peer identities.

| Frontends | Job | Namespace UUID observed on both sides |
| --- | --- | --- |
| Go | 160756293600 | `bf40e4ea-dc9a-4b54-886f-0e27efcc29dc` |
| Rust | 160756294149 | `eca00831-2d9c-4c25-90c6-c5e932c05f73` |

Each namespace listed `active` as owner and both `active` and `standby` as members. The Rust clusters had distinct IDs `3e6d8f44-22ed-42dc-ace8-10d7ad7ddc08` and `184dd0f2-05de-4e33-ac8f-6a129a2ba89a`, four shards each and initial versions 1 and 2. Each API rejected a self-upsert and eight invalid peer descriptions with `InvalidArgument`. The cases changed the immutable ID, changed the increment, supplied zero or nonmultiple shards, disabled global namespaces, collided with the local initial version, reached the increment upper bound, or omitted the name. Both listings retained the original identity and policy after every rejection.
