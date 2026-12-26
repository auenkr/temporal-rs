# Remote cluster bootstrap through Frontend

Use `namespace-smoke.yml` with `global_restore=true frontend_bootstrap=true`. The focused matrix runs `evals global-restore` with `EVALS_SCENARIO=frontend_bootstrap`, `FRONTEND_IMPL=go` or `rust` and `RESTORE_RUST_PEERS=go`. The active and standby Frontends listen on `127.0.0.1:7233` and `127.0.0.1:8233`. Each starts directly on an empty PostgreSQL schema with the chosen binary. The standby config names its master so startup validation can run. Both Operator listings must initially contain only the local row. History, Matching and Worker stay on Go `6f1263af4e13f70502187053004d4680d582e043`. This is a two-cluster comparison outside the single-port `evals run` trace.

The first lookup must use the supplied gRPC address. A name-based client requires the cache entry that this operation creates. Both Rust APIs use the existing RPC factory and Admin timeout to call `DescribeCluster`. The remote supplies the cluster ID, name, HTTP address, tags, failover settings and shard count. The caller supplies the gRPC address and independent connection and replication flags. The persistence manager checks immutable fields and compares the version read before save. Admin preserves remote errors while Operator wraps connection and persistence failures. Operator removal requires a cache hit. Admin deletes an absent row successfully on PostgreSQL. Both reject removal when a live replicated namespace references both clusters.

The initial pair passed `51992400479` on `e687f3b96`. The stronger follow-up changes only the eval. It compares Workflow `GetClusterInfo` to Admin `DescribeCluster`, creates and updates through opposite APIs, reads both `ListClusters` views, removes unused links, recreates them, and verifies the replicated namespace via Workflow `RegisterNamespace` and `DescribeNamespace`. It checks `FailedPrecondition` and the retained rows after Admin and Operator `RemoveRemoteCluster`. Only invalid metadata controls use a synthetic local Admin responder. Successful `AddOrUpdateRemoteCluster` calls always target a real peer.

The initial comparison used plaintext loopback gRPC and PostgreSQL. This does not establish client certificate behavior, audit event parity, concurrent conflicting writers, or a production failover workload.

## Paired results

Actions `51993291219` passed both jobs at `8918c7062deb8645eec22d4bb6496cf819271b0c` based on `e4a77e11c`. The job logs show the actual binaries and peer identities.

| Frontends | Job | Namespace UUID observed on both sides |
| --- | --- | --- |
| Go | 160756293600 | `bf40e4ea-dc9a-4b54-886f-0e27efcc29dc` |
| Rust | 160756294149 | `eca00831-2d9c-4c25-90c6-c5e932c05f73` |

Each namespace listed `active` as owner and both `active` and `standby` as members. The Rust clusters had distinct IDs `3e6d8f44-22ed-42dc-ace8-10d7ad7ddc08` and `184dd0f2-05de-4e33-ac8f-6a129a2ba89a`, four shards each and initial versions 1 and 2. Each API rejected a self-upsert and eight invalid peer descriptions with `InvalidArgument`. The cases changed the immutable ID, changed the increment, supplied zero or nonmultiple shards, disabled global namespaces, collided with the local initial version, reached the increment upper bound, or omitted the name. Both listings retained the original identity and policy after every rejection.

## Outbound discovery trust and concurrent policy updates

The same `global_restore=true frontend_bootstrap=true` selector at `6e9b7d55aa7b79d41259d86fde79cad6dba7bd70` passed all three jobs in `52002519203`. Production code is unchanged from `d891d809a`. The runner generates one-day certificates under a private temporary directory. The active Frontend looks up the remote through a TLS gateway on `127.0.0.2` or an mTLS gateway on `127.0.0.3`. Each forwards `DescribeCluster` to the real standby. Both APIs negotiated `cluster.test` and the mutual case verified the client chain and `caller.test`. Wrong SAN, foreign CA and absent client credentials all returned `Unavailable` with zero calls reaching the handler and no change to the PostgreSQL protobuf or row version. Go and Rust transport diagnostics and handshake retry counts differ. The comparison checks wire codes and effects. The public harness connections and the gateway-to-standby hop remain plaintext. This does not test native Frontend listener mTLS or certificate rotation.

Run `52001337228` caught an unregistered gateway service. After registration, `52001900973` disproved the one-success assumption on both servers. Go's Frontend retries Internal and Unavailable handler errors. To test this deterministically, the final fixture holds the PostgreSQL standby row until two writers are blocked at `SELECT FOR UPDATE`. A disposable transactional trigger records every committed row. Admin wrote versions 7 and 8 and Operator wrote 9 and 10. Both requests in each race succeeded. Both opposing connection/replication policies were committed once each. The final full row equaled the second commit. The order varies. The standby identity stayed `026ae315-bf21-429d-8f5d-aff68b5cf9d8` for Rust and `2d5ef671-1898-4a92-93b3-fb380705c9a7` for Go. This covers updates of an existing identity, with changed IDs separately rejected.

### Paired completed RPCs

Go job `160785879565` uploaded `bootstrap-trace-bootstrap-go` (17933750893). Rust job `160785879219` uploaded `bootstrap-trace-bootstrap-rust` (17933467591). Each artifact has separate `7233` and `8233` directories with `target.json` and `calls.tsv`. The process check follows the M5/M6 proof format, verifying executable, arguments, PID and listener inode before and after. The unary interceptor checks the actual gRPC peer at completion. The rows contain `frontend_bootstrap`, the full method path and the wire code separated by tabs. Pair job `160788133487` requires identical method/code sets and paired OK for each requested method on each port. Counts below matched exactly on this run. Cache visibility retries can change counts on future runs.

| Service and method | 7233 OK per side | 7233 errors per side | 8233 OK per side | 8233 errors per side |
| --- | ---: | --- | ---: | --- |
| Operator AddOrUpdateRemoteCluster | 8 | 9 InvalidArgument, 3 Unavailable | 2 | 1 InvalidArgument |
| Operator ListClusters | 31 | none | 9 | none |
| Operator RemoveRemoteCluster | 1 | 1 FailedPrecondition, 2 NotFound | 1 | 1 FailedPrecondition, 2 NotFound |
| Admin AddOrUpdateRemoteCluster | 7 | 9 InvalidArgument, 3 Unavailable | 3 | 1 InvalidArgument |
| Admin RemoveRemoteCluster | 2 | 1 FailedPrecondition | 2 | 1 FailedPrecondition |

## Direct public gRPC listener rotation

Actions 52003865728, job 160790199050, passed on first attempt at
`9926b5ffdf96f64d812d70a32645dc61d9c792cb`. Dispatch `namespace-smoke.yml`
with `nexus_tls=true` and `global_restore=false`. The native HTTPS step
runs the production Go and Rust Frontends in turn on the same PostgreSQL
namespace database. It now covers direct public gRPC at 127.0.0.1:7233
alongside HTTP/1.1 and HTTP/2 at 7243. No gateway or remote peer is in
this path. The listener phase starts only Frontend. This is a transport
comparison, separate from the outbound discovery and multi-cluster tests.

The runner issues two one-day CA, server and client generations under
RUNNER_TEMP. A symlink rename publishes the complete replacement with a
500ms refresh interval. Each WorkflowService/GetClusterInfo call checked
h2, a verified chain, exact expected leaf DER, destination and the same
nonempty cluster ID across both processes. Initial and post-refresh calls
used the same socket (Go 53016, Rust 53078) and original leaf with redials
disallowed. Fresh and subsequent reconnects used the replacement leaf
(Go 53034 and 53074, Rust 53112 and 53144). Both rejected the wrong DNS
name and stale server trust with typed x509 errors. Omitting the client
certificate produced the certificate-required alert. Forcing the old client
while trusting the new server produced the unknown-CA alert. Read the TLS
alert before sending application data to avoid masking a TLS 1.3 rejection.
No production change was required. This covers complete valid replacements,
not partial key writes or long-lived streaming RPCs.

## Staged public listener replacement and in-flight RPC

Actions 52004765270 job 160793057093 passed first attempt on
`cdff075caef8ad88aa82478ff140291b5724c0ed` with the same `namespace-smoke.yml`
selector (`nexus_tls=true`, `global_restore=false`) against pinned Go
`6f1263af4e13f70502187053004d4680d582e043` and production Rust Frontend.
The disposable replacement leaf and CA were published with the previous
key, then the key was truncated halfway. Each stage required two new
server log entries reporting failed certificate loads before fresh gRPC
clients on 7233 verified the original leaf and cluster ID. Both listeners
rejected the replacement client with unknown CA throughout these failures.
Completing the generation restored fresh mTLS with the replacement leaf
and rejected the previous client. Established sockets retained the old
leaf (Go 56548, Rust 56658) with reconnect disabled. HTTPS checks on 7243
also passed after recovery. No runtime change was needed.

A single grpc.health.v1.Health/Watch for WorkflowService received SERVING
before staging, stayed open through both failed stages and recovery, then
ended with Canceled only after explicit client cancellation (Go 3.044s,
Rust 3.126s). This checks an outstanding server stream and concurrent
GetClusterInfo calls on the same connection. It does not measure extended
idle expiry or replication stream behavior. Keep the invalid generations
under RUNNER_TEMP and out of the uploaded logs directory.
