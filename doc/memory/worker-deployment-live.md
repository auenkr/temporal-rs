# Live deployment ramp and external signal headers

Take the net wip/dec29-deployment-live delta over 77b7ba435. The manual deployment-live workflow overlays TestDeploymentLive and reuses the takeover cluster before the unrelated schedule work. No production code or startup guard changes. The example Worker uses the isolated takeover queue in a generated evals-* namespace. The initial state supplies an existing current build at routing revision 7 and version revision 4, with one family per write. This bypasses deployment creation and poller discovery.

[Actions 52562735277](https://github.com/auenkr/temporal-rs/actions/runs/52562735277/job/162633943233) at 1111de502 passed with PostgreSQL 17.5 and pinned Go 6f1263af4e13f70502187053004d4680d582e043 Frontend, History and Matching. Artifact 18162032526 (deployment-live) retains the 16 protobuf histories, log and formatting patch applied at handoff.

Go registered two workflow queue families in reverse order. Rust set the unversioned ramp to 25%, Go changed it to 50%, then Rust cleared it. History showed two SyncDeploymentVersionUserData completions per revision with the expected Worker identity, ordered live-a then live-z. Both Matching reads matched the entire parent routing config at revisions 7 through 10, retained version revision 4 and current status, and the parent had no outstanding propagation revisions. Rust then demoted the current version by signal. Both queues settled at routing revision 11 and version revision 6 with drained status.

Both runtimes replayed nine closed parent and seven closed version histories. History recorded present empty headers on four propagation-complete signals, one demote-version and one sync-version-summary. The test rejects failed workflow tasks, terminal activity failures and failed signals. No live failure injection, server restart, Rust Matching, public deployment API or temporal-system activation was exercised.

[First run 52561297399](https://github.com/auenkr/temporal-rs/actions/runs/52561297399) observed drained state and six closed version runs but missed the summary signal in the still-open sender. Artifact upload also rejected colon-bearing workflow IDs. Wait for the summary sender's continuation before stopping the Worker. The parent can publish drained status before that acknowledgement. File names now replace colons with underscores without changing history content.

## Other external signal callers

Integration's [52560410199](https://github.com/auenkr/temporal-rs/actions/runs/52560410199/job/162625864928) checked the shared header change on the combined base with retained Go artifacts from 52266663308 (18038161791 sharded and 18038132228 user data). Eight sharded and six user-data histories passed, with 39 and 18 paired commands, exact header matches on one and six signals respectively, and the guarded dispatch checks. These migration checks use retained synthetic histories. No live replication was started.
