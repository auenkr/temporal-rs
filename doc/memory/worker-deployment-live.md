# Live deployment ramp and external signal headers

Take the net wip/dec29-deployment-live delta over 77b7ba435. The manual deployment-live workflow overlays TestDeploymentLive and reuses the takeover cluster before the unrelated schedule work. No production code or startup guard changes. The example Worker uses the isolated takeover queue in a generated evals-* namespace. The initial state supplies an existing current build at routing revision 7 and version revision 4, with one family per write. This bypasses deployment creation and poller discovery.

[Actions 52562735277](https://github.com/auenkr/temporal-rs/actions/runs/52562735277/job/162633943233) at 1111de502 passed with PostgreSQL 17.5 and pinned Go 6f1263af4e13f70502187053004d4680d582e043 Frontend, History and Matching. Artifact 18162032526 (deployment-live) retains the 16 protobuf histories, log and formatting patch applied at handoff.

Go registered two workflow queue families in reverse order. Rust set the unversioned ramp to 25%, Go changed it to 50%, then Rust cleared it. History showed two SyncDeploymentVersionUserData completions per revision with the expected Worker identity, ordered live-a then live-z. Both Matching reads matched the entire parent routing config at revisions 7 through 10, retained version revision 4 and current status, and the parent had no outstanding propagation revisions. Rust then demoted the current version by signal. Both queues settled at routing revision 11 and version revision 6 with drained status.

Both runtimes replayed nine closed parent and seven closed version histories. History recorded present empty headers on four propagation-complete signals, one demote-version and one sync-version-summary. The test rejects failed workflow tasks, terminal activity failures and failed signals. No live failure injection, server restart, Rust Matching, public deployment API or temporal-system activation was exercised.

[First run 52561297399](https://github.com/auenkr/temporal-rs/actions/runs/52561297399) observed drained state and six closed version runs but missed the summary signal in the still-open sender. Artifact upload also rejected colon-bearing workflow IDs. Wait for the summary sender's continuation before stopping the Worker. The parent can publish drained status before that acknowledgement. File names now replace colons with underscores without changing history content.

## Rust Matching

Take the net wip/dec29-deployment-rust-matching delta over fb4be476a. Select rust in the manual deployment-live workflow. [Actions 52564722785](https://github.com/auenkr/temporal-rs/actions/runs/52564722785/job/162640833335) at 111343d57 passed on disposable PostgreSQL. Artifact 18162858174 holds the two comparison files, live log and 16 Rust Matching run histories. Process checks before and after verified the Rust Matching binary and service argument at PID 33034 with unchanged Go History, Frontend and background Worker processes. Only the scoped deployment Workers changed hands.

The job fetched the successful Go baseline from 52562735277 without rerunning it. All eight comparison lines matched after stripping source locations and sorting lines. These cover the five settled routing checkpoints, two dual replay counts and exact signal counts with ordered family lists. The Go projection from the passing job is retained under evals/worker/testdata/deployment-live-go-52562735277.txt for manual comparisons after artifact expiry. The final manual workflow uses that file in place of downloading the old log.

Rust Matching accepted two single-family writes per ramp revision with the expected Rust, Go and Rust activity identities. Both families matched the parent's complete routing protobuf at each checkpoint and reached Drained at routing revision 11, version revision 6. Go and Rust replayed nine parent and seven version histories. All six external signal headers were present and empty. This compares outcomes and per-run invariants across independent clusters. It does not establish byte-identical histories, Matching restart persistence, live failure handling, Rust History or Rust Frontend behavior. The original namespace, queue and startup restrictions remain in place.

## Poll registration and first promotion

Take the net wip/dec29-deployment-poll delta over 134408a4b. Choose poll-pair in the manual deployment-live workflow. The go and rust choices retain the seeded comparisons. [Actions 52567372786](https://github.com/auenkr/temporal-rs/actions/runs/52567372786/job/162650103863) at 1e336d9d0 passed all 11 paired observations on separate disposable PostgreSQL databases. Artifact 18163693875 contains both logs, projections and 42 closed histories. Go Matching PID 34233 and Rust Matching PID 34750 each stayed fixed through their own run. Both used pinned Go Frontend, History and background Worker.

The seeded comparison bypassed Matching's first-poll registration, version creation and initial promotion. This case starts only the empty canonical parent on the takeover queue with the namespace and deployment name. It checks zero versions, unversioned current and routing revision zero. Two real pinned Go SDK workflow pollers start one at a time on live-z and live-a while the scoped Rust Worker handles the parent. Each family generated exactly one accepted register-worker-in-deployment update with the pinned Go farm fingerprint ID and one RegisterWorkerInVersion activity. The version workflow appeared through update-with-start with both families, inactive status, revision zero, batch limit 25 and no current timestamp. Registration preserved the original conflict token.

Rust promoted the version with that token. Both queues completed a workflow without a version override. The Rust, Go and Rust Workers then set 25%, changed to 50% and cleared the unversioned ramp. The default limit groups both families into one ordered activity per revision. Each completion matched its expected identity. Routing revisions 1 through 4 remained current at version revision 1. Demotion and drainage settled at routing revision 5 and version revision 3. Both replayers accepted 13 parent and eight version histories per side, including five propagation signals, one demotion and one summary with empty headers.

This closed a coverage gap without a runtime change. The parent must already be on the isolated queue, and the example History adapter directs version starts there. This leaves automatic parent creation on the per-namespace queue, concurrent first polls, activity pollers, public deployment mutation APIs and production startup unverified. No shared polling or guard changes.

## Automatic parent creation on first poll

Take the net wip/dec29-deployment-auto delta over 72536c539. Select auto in the manual deployment-live workflow. The earlier seeded and empty-parent options remain available. [Actions 52570474662](https://github.com/auenkr/temporal-rs/actions/runs/52570474662/job/162660938241) at 030a9cca5 passed. Artifact 18166736093 contains four test logs, four matching sets of 12 observations and 84 protobuf histories.

Each case used new loopback PostgreSQL databases, pinned Go Frontend and History, and a new evals-* namespace. The fixture stopped the disposable Go background Worker before namespace creation and checked its absence before selecting temporal-sys-per-ns-tq. The isolated Go or Rust example Worker polled that queue in this namespace alone. The Go activity fixture registered RegisterWorkerInVersion with the ID length provider used by the version start request. The Rust example's child queue selection matched the system client's own queue. Neither Matching implementation needed an overlay to redirect its start request.

| Matching | Initial deployment Worker | Matching PID | Closed parent + version histories |
|---|---|---:|---:|
| Go | Go | 33158 | 13 + 8 |
| Go | Rust | 33716 | 13 + 8 |
| Rust | Go | 34265 | 13 + 8 |
| Rust | Rust | 34815 | 13 + 8 |

Both canonical workflow IDs returned NotFound before the first SDK poll. The first parent history showed the matching service start, correct namespace and deployment, no initial routing or versions, and the live-z registration update in the first run. The creation request ID was _auto_create_10833596585003541936-12042746758232299745-1 in all four cases. First-run workflow completions and first-attempt activities belonged to the selected Worker. Registration of live-a followed both first continuations and preserved both first-run IDs, parent creation ID and conflict token. Each family had one accepted registration and one registration activity.

After registration Rust promoted the build. Both families delivered work and the Rust, Go and Rust ramp sequence ended drained at routing revision 5 and version revision 3. Both replayers accepted all closed histories. Each case checked five propagation signals, one demotion and one summary. The comparison verifies the expected initial owner separately before removing that label, stripping file locations and sorting observations.

These are sequential workflow polls on isolated namespaces. Concurrent first polls, activity polling, stock Worker discovery and ownership, public deployment mutation APIs, Rust Frontend and Rust History remain outside this result. No server startup, namespace guards or production registrations changed.

## Concurrent first registration and recovery

Take the net wip/dec29-deployment-concurrent delta over 0ca6a0143. Select concurrent in the manual deployment-live workflow. The auto option retains sequential registration. [Actions 52573430280](https://github.com/auenkr/temporal-rs/actions/runs/52573430280/job/162671237988) at 78340bc61 passed all four combinations of Go and Rust Matching and recovery Worker. Artifact 18167881133 contains 76 closed histories, four logs and the four identical 13-line comparisons. Each case used its own disposable databases and evals-* namespace with the stock background Worker stopped before namespace creation.

Two pinned SDK workflow pollers start from one barrier. No deployment Worker polls until both registration IDs are ADMITTED on the same original parent with no outcome. A direct poll verifies both protocol messages on attempt one and leaves that task unanswered. This simulates loss after receipt. History must record exactly one start-to-close timeout tied to that task, schedule attempt two, then record one successful completion per registration ID in the original parent run. Each family must have exactly one acceptance and one RegisterWorkerInVersion activity. The selected Go or Rust Worker owns the recovered workflow completions and first-attempt activities.

In all four cases live-a won creation, with request _auto_create_10833596585003541936-11383520720025178838-1. The gate accepts either validated family as creator. The raw log retains the winner, while the paired comparison removes the variable creator and verified Worker identity. Both SDK queues delivered after promotion. Rust, Go and Rust ramp changes settled before demotion and drainage at routing revision 5 and version revision 3.

Each side replayed 12 closed parent and seven closed version runs with both runtimes. The first-run IDs survived recovery. Listing the complete deployment namespace division through visibility yielded the exact two continuation chains, including their two open tails, for 21 runs with no duplicates or extras per case. This is an end-of-test visibility check. The exercise does not cover a killed SDK process, History restart, loss after update acceptance, competing deployment Workers, activity pollers or both possible race winners. No production or guard changes.

## Other external signal callers

Integration's [52560410199](https://github.com/auenkr/temporal-rs/actions/runs/52560410199/job/162625864928) checked the shared header change on the combined base with retained Go artifacts from 52266663308 (18038161791 sharded and 18038132228 user data). Eight sharded and six user-data histories passed, with 39 and 18 paired commands, exact header matches on one and six signals respectively, and the guarded dispatch checks. These migration checks use retained synthetic histories. No live replication was started.
