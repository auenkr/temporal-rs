# Retrying scanner deletion against PostgreSQL history trees

[Actions 53152572484](https://github.com/auenkr/temporal-rs/actions/runs/53152572484) passed on `fa02e9f715ea913036778ef41905682182a36239` over `cfcf457072865a164ea3e4d9a3168a7d1b49aa13`. Go was pinned to `6f1263af4e13f70502187053004d4680d582e043`. [Artifact 18406842843](https://github.com/auenkr/temporal-rs/actions/runs/53152572484/artifacts/18406842843) contains the process and checkpoint logs, live.log and formatting patch. The temporary trigger was restored at `380f9705f`.

## Boundary exercised

The [previous fixture](worker-scanner-cleanup.md) supplied synthetic mutable-state decisions and an inventory index. Tree mode keeps those inputs and uses the scanner's actual branch token and shard to call Go ExecutionManager.DeleteHistoryBranch or Rust ExecutionManager::delete_history_branch. Both use the production PostgreSQL manager and store on the disposable temporal_scanner_orphans schema. The index receipt still controls the simulated reply loss. Independent AFTER DELETE triggers on history_tree and history_node record affected rows and transaction IDs. The data assertions compare both full tables against the expected survivors in both directions and read each surviving history through pinned Go, checking event IDs, versions and task IDs. The SQL tool installs the pinned schema. No production service code was edited.

The retired root supplies events 1–4. The orphan has events 5–8. Its live sibling inherits root events 1–3 and owns events 4–8. A separate sentinel tree reuses the orphan's branch ID and owns all eight events. A gate stops the deletion callback after the missing-state decision. In the fork arm the driver commits Go ForkHistoryBranch at event 7, then supplies new child events 7 and 8 before releasing the gate. The manager therefore sees the child when it reads the tree.

| Case | Removed nodes | Preserved |
| --- | --- | --- |
| Sibling only | Orphan 5–8 and root 4 | Sibling, root 1–3 and unrelated tree |
| Additional child | Orphan 7–8 | Sibling, root 1–4, orphan 5–6 inherited by child, child 7–8 and unrelated tree |

Go → Go, Go → Rust, Rust → Go and Rust → Rust each passed both cases. All eight first calls committed one metadata deletion and the expected node removals in one transaction. The fixture held back the successful result after the manager returned. It checked the original page-one heartbeat, requested worker shutdown and required successful process exit before starting the successor. Attempt two revisited the stale orphan. A fresh pass then saw 101 live inventory rows. All 24 checks across commit, retry and fresh pass had zero differences and exactly one transaction with deleted rows. An empty retry transaction is possible. This is idempotence of the storage effect, not an exactly-once invocation guarantee.

The adapters exercise different shutdown paths. The Go test adapter drains its scavenger and returns SDK ErrResultPending, leading to a heartbeat timeout. Rust cancels the activity through normal poller shutdown and reports a retryable wrapError. The sender process exits successfully in either case. These results do not compare identical cancellation APIs. No scanner storage divergence was found.

## Limits and reproduction

The manager reads references before its SQL delete transaction. A fork committed after that read could invalidate the selected ranges. This controlled ordering gives no guarantee for that race. The lost reply is injected at the scanner boundary after storage success. Network failure inside COMMIT, concurrent History owners, stock shared queues and automatic production activation are outside the test. The [scoped startup evidence](worker-scanner-cleanup.md) remains separate.

Use the existing isolated retention Actions job environment and run `SCANNER_TREE=1 SCANNER_CLEANUP=1 bash evals/scripts/scanner-owner.sh` from the checkout root. The launch commit shows the exact one-use workflow. The default scanner-owner mode and manual workflow triggers remain unchanged.
