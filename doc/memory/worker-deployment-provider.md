# Deployment registration through the namespace manager

Base `9500695cd`, isolated branch `wip/dec29-deployment-provider`. Take the cumulative branch delta including the manual-only workflow and runner formatting. No prior takeover fixture picks are needed.

The normal Rust server built with `worker-batch` can bind deployment workflows and real History registration and synchronization plus Matching writes and propagation checks. Set `TEMPORAL_WORKER_DEPLOYMENT_REGISTRATION_EVAL` to the exact `TEMPORAL_WORKER_BATCH_NAMESPACE` in a disposable cluster. A dedicated `evals-deployment-<suffix>` name is required. The selector alone cannot start a Worker. Registration checks revision 2, maximum 100 versions and disabled demotion signals at construction. It excludes the mock provider and checks the namespace and per-namespace queue when building the registry. No stock selector, global manager or restore wiring changed.

## Evidence

[Actions 52576854813, job 162683202103](https://github.com/auenkr/temporal-rs/actions/runs/52576854813/job/162683202103) passed on `30a815826` with [artifact 18170115589](https://github.com/auenkr/temporal-rs/actions/runs/52576854813/artifacts/18170115589). The runner formatted sources before building. The follow-up applies that patch. The manual workflow is `deployment-provider.yml`.

Pinned Go `6f1263af4e13f70502187053004d4680d582e043` supplied Frontend, Matching and History in both disposable PostgreSQL clusters. The test verified the server executables and stable PIDs. The Go and Rust Workers each began with absent canonical parent and version workflows. Two SDK workflow pollers registered inactive families with revision zero and retained the same first run IDs. Promotion from unversioned changed the conflict token. Both families reached current at revision one in Matching and completed ordinary workflow dispatch. Both parent queries returned `provider.build` at revision one. First-run histories showed completed workflow tasks without workflow task failures. Rust identities matched the Worker PID and selected namespace. A second Rust-side namespace had zero workflow and activity pollers on the per-namespace queue at the final check.

## Limits

Only SDK registration and promotion were exercised through this manager. This comparison does not establish live config reload, mixed ownership, restart, Rust peers, controller lifecycle, drainage, explicit version creation, deletion or full shared queue coverage. History deletion and controller deletion handlers remain unbound here. Keep stock startup disabled. The deployment workers in earlier takeover fixtures used separate construction.
