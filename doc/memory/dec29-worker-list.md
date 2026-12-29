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

## List-only startup and default queue

The follow-up starts the Rust Worker with TEMPORAL_WORKER_MIGRATION_LIST=1 and TEMPORAL_WORKER_MIGRATION_COUNTS absent. The disposable Go overlay redirects its default and two dedicated pollers to the same UUID-scoped namespace. Only the Go reference routing, test driver and Actions workflow changed. No production code changed.

| Frontend | Tested commit and evidence | Result |
| --- | --- | --- |
| Rust | `0bc589883`, [job 162279682619](https://github.com/auenkr/temporal-rs/actions/runs/52457963386/job/162279682619), [artifact 18119340084](https://github.com/auenkr/temporal-rs/actions/runs/52457963386/artifacts/18119340084) | Rust lane passed. The job failed overall on the Go lane. |
| Go | `c8402c09f`, [job 162282366850](https://github.com/auenkr/temporal-rs/actions/runs/52458785619/job/162282366850), [artifact 18118702288](https://github.com/auenkr/temporal-rs/actions/runs/52458785619/artifacts/18118702288) | Targeted Go rerun passed, including 22 Rust unit tests. |

Each Frontend matched 12 Go reference pages across classic and sharded methods on their dedicated queues and default-worker-tq. Each route covered first, resumed and empty results. The fixture retained both cursor checks. Eight invalid requests per Frontend covered sizes -1, 0 and 1001 and a different namespace on dedicated and default routes.

For both count names on default-worker-tq and each on its dedicated queue, the Rust Worker returned ActivityNotRegisteredError. The fixture verified the Worker identity, linked the failed event to the scheduled and started events, and checked that supported activities included the matching list method and excluded both counts. The driver still calls Frontend's public count API directly to check seed visibility. That RPC does not dispatch a count activity.

The first Go lane returned retryable ResourceExhausted with namespace rate limit exceeded after six dedicated page comparisons. Pinned Go defaults frontend.namespaceRPS.visibility to 10. Spacing Go probes by 200 ms resolved the fixture burst without changing service limits, single-attempt policy or assertions. The Rust lane was not repeated. The final notes commit restores both Frontends for future runs. Live CHASM records remain outside this fixture.

## Live CHASM migration listing

Pinned Go 6f1263af4e13f70502187053004d4680d582e043 supplied History, Matching and the reference Worker with the namespace routing overlay. Each Frontend used its own disposable PostgreSQL databases. The driver created three standalone activities on an unpolled queue or three schedules paused at creation through the public API. The scheduler case requires evals/config/scheduler-create.yaml for CHASM creation and routing. A read-only SQL connection verified each namespace, business ID and run ID against an actual CHASM root before and after listing. DescribeSchedule confirmed all schedules remained paused with zero actions.

- At fb726dbeb, [activity job](https://github.com/auenkr/temporal-rs/actions/runs/52460105112/job/162286676062) passed both Frontends for archetype 3332429922 (artifact 18120205650). The [scheduler job](https://github.com/auenkr/temporal-rs/actions/runs/52460105112/job/162286675564) passed Go Frontend for archetype 403648407 (artifact 18120315603). The job and run failed overall when Rust Frontend returned ResourceExhausted, namespace rate limit exceeded, after eight matched pages.
- At 57e3046ed, [Rust Frontend scheduler only](https://github.com/auenkr/temporal-rs/actions/runs/52461338456/job/162290726061) passed (artifact 18119429355) after applying the same 200 ms probe spacing used for Go. No limits, timeouts, attempts or assertions changed. Both runs passed the 22 focused Rust tests. The evidence commit restores both record types and Frontends without rerunning passing cases.

Each successful case compared 12 Go and Rust Worker pages across dedicated and default queues for classic and sharded methods, including both cursor sources, open timestamps, numeric archetypes and exact persisted identities. Eight invalid requests and four disabled count activity checks passed per case. The direct visibility count is only a driver readiness check. No response mismatch remained. This covers open records on Go History and Matching only. It does not exercise Nexus, closed CHASM records, Rust History or Matching, migration writes or production startup.

## Rust History with Go Matching

The isolated follow-up sets LIST_HISTORY=rust and keeps Go as the fixture default. It retains pinned Go 6f1263af4e13f70502187053004d4680d582e043 for Matching and the reference Worker, both Frontends, the existing Go History results above, 200 ms pacing, namespace guards and read-only list bindings. No service code changed.

At 1dce685e9 [run 52462143881](https://github.com/auenkr/temporal-rs/actions/runs/52462143881) failed on both Frontends. Rust History rejected ordinary paused schedules with "unsupported scheduler creation options". Its CreateSchedule handler in rust/crates/temporal-history/src/handler/scheduler.rs requires eval-scheduler-chain, an eval-paused- ID and an isolated hourly spec for this path. Standalone activity creation persisted three roots per Frontend but the division count remained zero.

At 41fa6b09a [run 52463680501](https://github.com/auenkr/temporal-rs/actions/runs/52463680501) failed overall. Both jobs passed 22 focused Rust tests.

- [Schedule job 162298398576](https://github.com/auenkr/temporal-rs/actions/runs/52463680501/job/162298398576), artifact 18120662525, passed with the gated fixture enabled only for schedules. Each Frontend matched 12 pinned Go Worker pages, eight invalid requests and four disabled counts. Three roots per Frontend remained intact, paused with zero actions. This does not demonstrate default paused creation.
- [Activity job 162298399018](https://github.com/auenkr/temporal-rs/actions/runs/52463680501/job/162298399018), artifact 18120778856, failed before Worker startup on each Frontend. Each StartActivityExecution run ID matched a persisted CHASM root. After the unchanged 45-second readiness window the count for division 3332429922 was 0 instead of 3. A read-only unfiltered SQL check of executions_visibility in each disposable visibility database returned zero rows. The first missing prerequisite is visibility publication for open standalone activities under Rust History. Neither Worker received a list request here. This evidence does not distinguish missing task generation from processing or persistence failures. No synthetic visibility rows were inserted.
