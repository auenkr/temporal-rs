# Scoped deployment limits and live routing changes

[Focused Actions 52952633865](https://github.com/auenkr/temporal-rs/actions/runs/52952633865) passed at `512aaa6571ad79284d24660e06504e30a8b66cd1` from `8c760ff25`. [Artifact 18323694836](https://github.com/auenkr/temporal-rs/actions/runs/52952633865/artifacts/18323694836) contains all four provider logs and normalized results. Use deployment-provider.yml with public_delete=true and interrupt=false. Go pin was 6f1263af4e13f70502187053004d4680d582e043. Four Rust component tests passed. The runner format patch was empty.

## Configuration

The [scoped registry](../../rust/crates/temporal-worker/src/components.rs) binds the selected namespace's matching.maxVersionsInDeployment property. The [deployment parent](../../rust/crates/temporal-worker/src/deployment/workflow.rs) samples it inside the same getMaxVersions mutable side effect as pinned Go for new version registration and explicit creation. Replay uses the persisted value. The scoped provider accepts 1 through 100 and rejects out-of-range values at construction and when sampled. The ceiling keeps the previous maximum. Default 100, workflow logic revision 2, disabled demotion signals, dedicated namespace and deletion opt-in remain intact. Shared polling stays disabled.

The [first run](https://github.com/auenkr/temporal-rs/actions/runs/52950799837) found a fixture issue. Appending a YAML property after the default empty mapping left Go recording 100. The corrected fixture writes one standalone namespace mapping. Both Go and Rust Workers recorded 100 with Go Frontend and 3 with Rust Frontend. The fixture intentionally pairs each setting with one Frontend and checks the nested marker payload directly.

## Routing

With real Go History and Matching, each Worker/Frontend combination promoted provider.build to current at routing revision 1. The [provider test](../../evals/worker/testdata/deployment_provider_test.go) then updated the deployment parent to ramp unversioned traffic to 25% at revision 2 and 50% at revision 3, then cleared it at revision 4. All twelve updates returned the expected previous percentage and a new conflict token. The parent retained the current version, finished propagation and matched the complete stored routing protobuf on provider-a and provider-z. Both families still reported current at revision 4 after Worker restart. Existing queue membership, deletion and controller checks passed.

These routing revisions are distinct from the workflow logic revision. The run checks persisted routing and registration under a reduced cap. It does not measure traffic distribution, live config reload, explicit creation at capacity or automatic eviction. Go tries to delete an eligible version when full. Rust still rejects that transition as unsupported. Preserve the scoped boundary until eviction, legacy workflow revisions, signal-based demotion, drainage and compatible takeover are qualified.
