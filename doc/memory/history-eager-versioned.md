# Build-ID eligibility for eager workflow activities

`wip/m5-eager-versioned` extends `ff79cb84c`. The existing `history_eager_peers` selector retains the four SDK scenarios and five fallback controls. Two isolated namespaces add a legacy compatibility set and an unconditional build assignment rule. Each real versioned worker submits two eager requests on its own workflow queue, first default and then compatible (`UseWorkflowBuildId=true`). Only the compatible command may return inline. The default command must reach a versioned activity poll via Matching. The worker completes both actual tokens and closes the workflow through a second versioned workflow poll.

## Evidence

- `52174941121` on `6dd5486d3` established both Go outcomes. Rust returned only the compatible task for the legacy case, then rejected the Matching start with `versioned activity poll`. Assignment failed earlier at RecordWorkflowTaskStarted with `versioned or limited workflow dispatch`.
- `dd8ef2cbc` passes worker stamps and activity redirect information to the existing mutable-state start paths and allows the existing assigned-build transfer directive for the next workflow task. Matching hides legacy build IDs during pickup. Preserve that distinction using the shared stamp helper. The eager eligibility expression itself already matched pinned Go. Deployment-version and workflow limiter guards remain. `52177028648` passed both versioned cases, but the strict checker rejected a `Workflow task not found.` response from an unversioned child_workflow call. Its cause is unproven.
- `da3586766f0e57c49d3fe93651780c514f276ada` scopes new poll stamps to workers using versioning. Actions `52178820108`, job `161351128096`, artifact `18005150491` passed formatting, release build and all eleven scenarios. Go pin `6f1263af4e13f70502187053004d4680d582e043`, PostgreSQL, one iteration per side, Go Frontend, Matching and Worker. Only History changed.

Both implementations recorded eight inline grants, seven Matching starts and fifteen completions per side. The checker joins run, activity ID, scheduled event and attempt across deliveries and completions. Each versioned case additionally checks two scheduled, started and completed events, the worker build stamp, both compatibility flags and exactly one compatible inline grant. The five original fallback controls remain opt-out, disabled, denial, malformed grant and grant RPC failure.

This covers same-queue build-ID eligibility. It does not establish deployment-based versioning, redirection chains, cross-queue eligibility, pause, crash recovery or general PEERS coverage. The dedicated role switches and checker remain independent of the strict History union.

## Combined M2 verification

[Actions 52363888545](https://github.com/auenkr/temporal-rs/actions/runs/52363888545)
passed at `e9cd92e817fe9d90a11638e23ed778129ee4ba90`, job `161962544584`,
artifact `18078164193`. All 14 scenarios ran once per History implementation
with Go peers. Both legacy and assigned build IDs granted only the compatible
activity inline. The default activity went through Matching. The reporter also
checked paused, mixed and same-task cancellation cases. Each owner recorded
11 inline grants, nine Matching starts, two pre-start cancellations and 20
completions. This focused comparison stays separate from strict RPC counts.

## Cross-queue extension

`wip/m5-eager-cross-queue` extends `8dca745aa`. Actions `52181567143`, job `161360051301`, passed on `66ae3d7cc0f7afcad0cc60f3e34df6b9e79307ba` against the same pinned Go. Artifact `18004768146` contains both `history-peers/{go,rust}/calls.jsonl` traces and listener proofs. Only History changes between sides. One dispatch ran all thirteen scenarios, including the eleven prior controls. No production change was needed.

Both queues have the same build ID installed independently. The workflow worker requests eager execution on a different, uniquely named activity queue. The trace checks the command queue against the actual Matching poll queue by run ID.

- Legacy compatibility sets reject `UseWorkflowBuildId=true` with typed InvalidArgument and exact message `BadScheduleActivityAttributes: Activity with UseCompatibleVersion cannot run on different task queue.` One workflow task failure with the corresponding cause persisted and no activity was scheduled. A separate workflow requesting the default build received no inline grant and completed through the destination poll.
- Assignment rules permit the compatible command inline (event 6). The default command in the same batch (event 5) was delivered through the destination poll. Both real tokens completed at attempt one, and the next workflow task closed the workflow.

Per side the full checker joined nine inline grants and nine Matching starts to eighteen successful completions. The single legacy rejection is tracked separately. This covers different queue names with the same build, without a deployment, build redirect, different destination build or forced Matching grant check. It does not expand the strict History union.

The M2 checker retains mixed, paused and cancellation controls alongside the
two cross-queue scenarios. Its 16 scenarios expect 12 inline grants, 11
Matching starts, two pre-start cancellations, 23 completions and one separate
legacy rejection per owner. These are combined expectations. The two runs
above verified different scenario sets.

## Different destination builds

`wip/m5-eager-destination` extends `d32506f36`. The single targeted `history_eager_peers` Actions run `52183666525`, job `161366810922`, passed at `bef09d86f2684604a13246be1d34307ad0668f7b` against pinned Go `6f1263af4e13f70502187053004d4680d582e043`. Artifact `18005693776` contains both peer traces and listener proofs. No production change was required.

The destination queue has its own default build, different from the workflow worker build. The two new cases compare actual worker identities, completion stamps and destination queues. After workflow closure the fixture links each scheduled event to its unique attempt-one start and completion and checks both worker identities. Recorded event IDs were identical on Go and Rust History.

| Case | Outcome | Schedule → start → completion |
| --- | --- | --- |
| Legacy compatible | Exact InvalidArgument, one failed workflow task, no activity scheduled | None |
| Legacy default | Destination worker through Matching | 5 → 6 → 7 |
| Assigned compatible | Source workflow worker inline | 6 → 7 → 8 |
| Assigned default | Destination worker through Matching | 5 → 10 → 11 |

Go Matching clears the legacy poll build ID before RecordActivityTaskStarted when using a compatibility set. The trace therefore requires an empty legacy poll build, the destination worker identity and the destination build on completion. Assignment rules retain the destination build on the poll. Both assigned commands target the destination queue, yet the compatible one still executes on the source worker under the default unchecked eager policy.

All fifteen scenarios together produced ten inline grants, eleven Matching starts and twenty-one completions per implementation. Two legacy compatible rejections per side cover same and different destination builds separately. No redirects, deployments or forced grant checks were added to these versioned cases.

The expanded M2 checker keeps the mixed, paused and same-task cancellation
cases. The 18 scenarios now expect 13 inline grants, 13 Matching starts,
two pre-start cancellations, 26 completions and two separate legacy
rejections per owner. Run 52183666525 verified the 15 source scenarios.

## Two-hop assignment redirects and eager fallback

On `wip/m5-eager-redirect`, targeted `history_eager_peers` run `52185882475` passed at `0002d1c1ea9b4385a14d487a603a1174d96d73a5` (job `161373963656`, artifact `18007267679`). The comparison used pinned Go `6f1263af4e13f70502187053004d4680d582e043` and changed only History to Rust in the candidate cluster. All 17 scenarios passed once per side with 11 inline grants, 13 Matching starts, 24 completions and two legacy cross-queue rejections each. No production change was needed.

Only the destination queue redirects the assigned source build through `bridge` to `terminal`. Both implementations recorded the same schedule → start → completion links and attempt-one worker identities.

- `eager-cross-redirect` kept the compatible activity inline on the source worker (6 → 7 → 8). The independent default activity went through Matching to `terminal` (5 → 10 → 11). The next workflow task kept the source build.
- `eager-cross-redirect-denied` enabled the grant check and forced a single denial in the Matching fixture. The compatible activity reached `terminal` through Matching (5 → 6 → 7). Its persisted redirect counter was one for the two-hop route. The next workflow task used `terminal` on the original workflow queue.

Both fallback paths required one stored task before polling, the original assigned build in the start request's redirect information and the terminal worker and build on completion. The controlled denial exercises fallback after a negative grant decision. It does not establish that a redirect alone causes denial.

With the mixed, paused and cancellation controls retained, M2 now expects
20 scenarios per owner, 14 inline grants, 15 Matching starts, two pre-start
cancellations, 29 completions and two legacy rejections. These are expected
counts for the combined checker. The source run covered 17 scenarios.

## Deployment workers with pinned and auto-upgrade workflows

On `wip/m5-eager-deployment`, `347252dcd` removes two unconditional Rust History dispatch failures. Deployment options can reach workflow task start with the target deployment and revision from Matching. Follow-up transfers can reach the existing workflow task directive builder with effective behavior, deployment and revision. The guards for legacy deployment series capabilities and workflow limiters remain. The blockers were identified in source. No pre-change failure run was dispatched.

Targeted PostgreSQL `history_eager_peers` run `52188554692` (artifact `18007802352`) passed both deployment behaviors with an eager activity and an explicit opt-out. Expanded run `52190351202` at `211984c48e0664092e927333d836a647c98bb180` (job `161388360368`, artifact `18008896534`) retained those cases and added a partial grant per behavior. Pinned Go `6f1263af4e13f70502187053004d4680d582e043` and the Rust History swap each passed 21 scenarios once, with 15 inline grants, 17 Matching starts, 32 completions and two legacy rejections.

The fixture seeds `blue` as current for both queue types via Matching SyncDeploymentUserData. Neither activity sets UseWorkflowBuildId. For partial grants, the Matching overlay requires both items to carry the expected deployment and build with count one, then grants only the first. The trace checks the deployment on workflow completions, Matching pickup and activity completions. Closed history on both sides linked schedule 5 → start 7 → completion 8 to the workflow worker and schedule 6 → start 10 → completion 11 to the distinct `-poller` identity, all attempt one. Both workflows also completed their follow-up workflow task on `blue`.

These cases cover a stable current version on one queue. They do not exercise a rollout, a change of deployment during execution or the production grant allocation policy.

Before rollout coverage, the M2 integration retained the mixed, paused and same-task cancellation
controls. Its 24 scenarios expected 18 inline grants, 19 Matching starts,
two pre-start cancellations, 37 completions and two legacy rejections
per owner. The 21-scenario source run did not exercise this combined set.

## Simulated current change between workflow tasks

`wip/m5-eager-rollout` extends `1984e2d8b` with fixture and Actions changes only. Targeted PostgreSQL `history_eager_peers` run `52193036995` at `1498b924ad3de193171f09006c30c432cc6bfc3c` passed (job `161397009759`, artifact `18010480354`). Go `6f1263af4e13f70502187053004d4680d582e043` and the Rust History swap each passed 23 scenarios once with 17 inline grants, 19 Matching starts, 36 completions and two legacy rejections. Earlier runs `52191852041` and `52192397184` stopped at formatting before comparison.

The isolated Actions fixture completes a workflow task on blue, updates both queue types via SyncDeploymentUserData to revision 2 with green current and blue draining, verifies the user data version increased, then signals the workflow. The persisted workflow task completions at events 4, 8 and 17 showed blue → blue → blue for pinned and blue → green → green for auto-upgrade on both sides. The initial worker has an `-initial` suffix. The post-change workflow worker handled the eager activity (schedule 9 → start 11 → completion 12). The separate `-poller` worker handled the opt-out activity (10 → 14 → 15). Both were first attempts and traces checked the deployment and build for each delivery path.

Only the expected build polls after the change. These cases verify successful routing and linked completions without testing competing build polls, deployment management workflows or a real deployment.

With both rollout cases, M2 expects 26 scenarios per owner, 20 inline grants, 21 Matching starts, two pre-start cancellations, 41 completions and two legacy rejections. The source run did not verify this combined matrix.

## History replacement after the simulated current change

`wip/m5-eager-rollout-replace` extends `7644a765b` with four fixture cases. Actions PostgreSQL `history_eager_peers` run `52195287066` passed at `92815a0c1d9919d56ffd6202c6ff851a267715b8` (job `161404227111`, artifact `18010303743`). All 27 cases passed once on each side with 21 inline grants, 23 Matching starts, 44 completions and two legacy rejections. No runtime changes were needed.

Each case starts a fresh workflow. After the blue workflow task completes and the disposable queue changes to green current and blue draining, the harness replaces History before signaling. Both pinned and auto-upgrade have an `out` case (Rust → Go in the candidate) and a `back` case (Go → Rust in the candidate). Each corresponding baseline replaces Go with a fresh pinned Go process. The harness closes the first trace window and verifies its listener before stopping History. The resumed window opens after a new listener is verified. The checker requires five distinct History PIDs per suite, unchanged Go peer PIDs, the same workflow run across both phases, and both activity deliveries after replacement.

In both directions and Go controls, workflow completion events 4, 8 and 17 recorded blue → blue → blue for pinned and blue → green → green for auto-upgrade. The post-change workflow worker handled the inline activity (9 → 11 → 12). The separate `-poller` identity handled the queued opt-out (10 → 14 → 15). Polls were sequential and only the expected build polled. This verifies continuity across a graceful replacement before the signal. It does not exercise competing polls, abrupt loss or live deployment management.

M2 adds these four replacement cases to the preceding 26. The 30 cases expect 24 inline grants, 25 Matching starts, 49 completions, two pre-start cancellations and two legacy rejections per side. The SQL comparison still covers the six original inline histories only.

## Retained deployment trace review

M2 includes the checks from `87b35e14f` alongside its six persisted identity checks. No producer or runtime changes are required. The review found that the earlier checker counted rollout workflow completions without requiring a terminal response after the activities. Stable and partial cases could omit the terminal response altogether. A duplicated initial workflow completion could mask a missing final one on some paths. Existing deployment field checks and delivery counters rejected simple mismatches and duplicates, but an internally consistent pair of activity rows could reuse another schedule event.

The added check requires the exact sequential RPC order for each of the ten deployment cases, a common run ID, the expected phase, deployment and build, one inline delivery and one queued delivery, and their distinct attempt-one schedule IDs. The final successful workflow task completion must follow both activity completions. The trace records activity commands only. It cannot distinguish a workflow close command from another empty workflow task by itself. The producer's successful workflow result and closed-history checks remain essential.

Actions replay `52198318698` used the retained `evals` artifact `18010303743` from `52195287066`. Both Python files compiled. The deployment validator accepted all ten original traces per side and rejected nine mutations per trace for the expected assertion, 180 rejections total. Mutations cover wrong deployment, wrong terminal build, missing or early terminal response, wrong terminal run, duplicated pickup, duplicated grant, repeated completion and schedule ID aliasing. The 30-case checker runs these same controls in memory. The replay exercised only the shared deployment subset from the earlier 27-case artifact. It did not produce new cluster evidence or verify a combined 30-case run. The temporary replay workflow was removed after verification.
