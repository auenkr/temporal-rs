# Read-only migration listing

On `wip/dec29-8fbc44-migration-list`, apply `378b547f2` and `96e76450b` together after `b7f6fb714`. The tested commit is `96e76450bd1395d217ce45a614e1db0f3830cbab`. The reference Go revision is `6f1263af4e13f70502187053004d4680d582e043`.

## Provider contract

The worker-batch service requires an isolated global Worker namespace with a nonempty evals-migration- suffix. TEMPORAL_WORKER_MIGRATION_LIST=1 enables ListWorkflows and ShardedListWorkflows on the classic and sharded activity queues respectively, plus the default compatibility queue. TEMPORAL_WORKER_MIGRATION_COUNTS=1 remains independent. Neither binding is on by default. The read-only registry excludes migration workflows and mutation activities and rejects mixing with the full migration fixture.

Each call takes one ListWorkflowExecutionsRequest, checks the activity scope and sends one request to the existing Frontend client. It passes the query and opaque token through, uses a preemptable caller and disables cross-cluster redirection. A request must specify 1 to 1000 rows. The cap follows the pinned Go migration workflow's default. Local activities, namespace mismatches and invalid page sizes fail before the RPC. A response exceeding the requested page size fails instead of being truncated.

Execution IDs use business_id and run_id. The batcher's existing namespace division decoder supplies CHASM archetype IDs. Ordinary workflows omit the archetype for older readers. The last present close and start times are tracked independently. Empty pages have an empty execution list, null token and error, and Go zero timestamps. The caller owns pagination.

## Disposable comparison

[Actions 52456249890, job 162274075989](https://github.com/auenkr/temporal-rs/actions/runs/52456249890/job/162274075989) passed. [Artifact 18118650670](https://github.com/auenkr/temporal-rs/actions/runs/52456249890/artifacts/18118650670) contains the per-Frontend logs.

- Formatting and 22 global Worker and batcher tests passed, including mixed archetypes, malformed divisions and last-present timestamps.
- Each Frontend implementation served its own disposable PostgreSQL fixture with three completed seed workflows. The pinned Go Worker used the existing dedicated-queue namespace overlay. The driver stopped that process before starting the Rust Worker, keeping History, Matching, Frontend and the data fixed. Activity histories identified the owners, queues, scheduled and started events and exact completion payloads.
- Both methods matched on two rows, the remaining row and an empty query for each Frontend, giving twelve comparisons. Rust resumed with the original Go cursor and separately with its own cursor. Both returned the same final page. Each Frontend case also verified nonretryable rejection of sizes -1, 0 and 1001 and a different namespace.

[Initial run 52455115113](https://github.com/auenkr/temporal-rs/actions/runs/52455115113) exposed a comparison error. Independent PostgreSQL list calls stamp their tokens with different QueryTime values. The corrected fixture validates each snapshot against the test time window and compares every other cursor field and page field. Only the fixture inspects the token. The provider never rewrites it.

The integration run used both read opt-ins and dedicated queues with Go History and Matching. Separate list-only startup, default queue listing and live CHASM records were not exercised. No migration or mutation activity was started.
