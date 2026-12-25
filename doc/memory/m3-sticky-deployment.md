# Schedule and deployment takeover on 02e681b4

[Attempt one](https://github.com/auenkr/temporal-rs/actions/runs/51713003467/job/159862620162) failed a Go scheduler task during forced continuation. Both replay engines accepted all three histories and all four deployment subtests passed. The exact buffered event was unavailable.

[Attempt two](https://github.com/auenkr/temporal-rs/actions/runs/51713003467/job/159869716587) replayed 148/88/87 events without that failure. Deployment-version line 1011 queried the version and parent after the final Go switch. Go started at 03:24:49 UTC and logged parent state at 03:24:59 as the RPC expired. The subtest took 19.76 seconds of its 100 seconds. The parent read is likely, though the combined assertion did not identify which RPC expired. Job 159862495293 separately saw a cancelled deployment-controller query after switching to Go.

Share the existing schedule read recovery with deployment queries. Log workflow ID, query and elapsed time. Retry once on deadline or stream cancellation with a live test context. Leave writes, replay, failed-task assertions and all deadlines untouched.

## Actions evidence

[Three isolated runs plus full suite](https://github.com/auenkr/temporal-rs/actions/runs/51717054458/job/159875961395) on 00039187 passed in 11.56, 21.53 and 11.53 seconds for the isolated deployment-version case and 11.48 seconds in the full suite. The second isolated run logged workflow temporal-sys-worker-deployment:rollout, query describe-deployment, RST_STREAM CANCEL after 10.000796534 seconds. One retry succeeded. This reproduces the parent read failure independently of the schedule, without identifying the original combined assertion's exact RPC. CI 51717054463 passed.

[Go control](https://github.com/auenkr/temporal-rs/actions/runs/51715747576/job/159871030562) passed with 193/101/92 events and only Go task identities. Mixed runs passed with 157/84/85 events and both worker identities. Both replay engines accepted both sets. The original UnhandledCommand did not recur. CI 51715747547 passed.

The standalone correction 2a69673e passed Worker 51716977961 and CI 51716978445 before landing. Only the bounded query recovery and diagnostics went to main. Keep the isolated test branch out of main.
