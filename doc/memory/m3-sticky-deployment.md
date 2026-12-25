# Schedule and deployment takeover on 02e681b4

[Attempt one](https://github.com/auenkr/temporal-rs/actions/runs/51713003467/job/159862620162) failed a Go scheduler task during forced continuation. Both replay engines accepted all three histories and all four deployment subtests passed. The exact buffered event was unavailable.

[Attempt two](https://github.com/auenkr/temporal-rs/actions/runs/51713003467/job/159869716587) replayed 148/88/87 events without that failure. Deployment-version line 1011 queried the version and parent after the final Go switch. Go started at 03:24:49 UTC and logged parent state at 03:24:59 as the RPC expired. The subtest took 19.76 seconds of its 100 seconds. The parent read is likely, though the combined assertion did not identify which RPC expired. Job 159862495293 separately saw a cancelled deployment-controller query after switching to Go.

Share the existing schedule read recovery with deployment queries. Log workflow ID, query and elapsed time. Retry once on deadline or stream cancellation with a live test context. Leave writes, replay, failed-task assertions and all deadlines untouched.
