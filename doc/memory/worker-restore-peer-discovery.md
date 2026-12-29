# Discover restore replicas after Worker startup

Manual worker-restore-live.yml path `peer-discovery`, base be53f1a9c. [Actions 52614398734](https://github.com/auenkr/temporal-rs/actions/runs/52614398734/job/162812603217) passed on 20afa55e0 with pinned Go 6f1263af4e13f70502187053004d4680d582e043. Artifact 18185700477 contains both lifecycle logs, service logs, scope tests and the runner formatting patch. Final dispatch is manual only.

## Scope

Use TEMPORAL_WORKER_RESTORE_EVAL_DISCOVER_PEERS=true with one TEMPORAL_WORKER_RESTORE_EVAL_TARGET and the existing dedicated local control namespace. Global namespaces must be enabled. The target must already exist as a registered global namespace active here. The opt-in pins its name and UUID and permits an initial replica set containing only this cluster. Normal startup rejects a missing single target, simultaneous fixed peer, list selector and wildcard flag. Existing local and named peer modes remain separate. No stock polling, scanner or deployment changes.

Refresh already rereads namespace membership on each attempt. Before resolving a remote Admin client, the new mode checks the cached record for the pinned UUID, name, registration, global state, current and active cluster membership and requested destination. The destination also needs enabled cluster metadata and a nonempty RPC address. An unavailable or out-of-scope destination returns a retryable error so the refresh can reread membership.

## Evidence

Both arms started polling while the Operator listed one cluster and DescribeNamespace listed only active. The fixture then connected the two clusters through Operator and updated the target replica set through WorkflowService. The original process and namespace UUID remained unchanged. After four History shard acknowledgements, the three exact executions appeared in both PostgreSQL stores. Each Frontend recorded one successful refresh per tuple. Both activities finished on attempt one with three processed, zero skipped, and both Admin records completed.

* Go PID 20425 completed restore dcdd0cda-4665-4fd1-85aa-6e4302cc68a0 in the 13.61-second test.
* Rust PID 20946 completed restore a58fcde7-c67a-4f1e-8d65-788fb1924c7c in the 13.66-second test. Four invalid launches and two server scope tests passed.

The Go fixture scopes registration and parks the original system job. The Rust Worker uses normal startup with per-host placement. The live test adds one peer after polling begins and before restore submission. It does not exercise live peer removal, concurrent multiple remotes, endpoint rotation or membership changes during an outstanding RPC.
