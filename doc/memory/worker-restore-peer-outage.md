# Standby Frontend outage during restore

Manual worker-restore-live.yml path `peer-outage`. Base 45691a18a. [Actions 52612170750](https://github.com/auenkr/temporal-rs/actions/runs/52612170750/job/162804950026) passed both arms on 650662725 with pinned Go 6f1263af4e13f70502187053004d4680d582e043. Artifact 18183853104 contains before-outage.pb and during-outage.pb per arm, the page tokens, logs and runner instrumentation patches.

The two arms use independent PostgreSQL database pairs. Rust uses normal startup with the existing exact target, standby peer and per-host eval selectors. The Go baseline registers its restore component on the isolated queue. Disposable instrumentation holds the second visibility page, records failed refresh attempts and successful receiver calls, and parks the original Operator job. Both implementations use their real Admin clients. Worker startup and stock guards remain unchanged.

## Observed behavior

* Go Worker 19298, standby Frontend 19119 replaced by 19835, restore 859da637-f3cb-4277-be1c-65075b98a354. Test passed in 76.44 seconds.
* Rust Worker 20394, standby Frontend 20209 replaced by 20917, restore 0c8d1532-eac4-404e-80fd-824d2c2e0414. Test passed in 76.42 seconds.

After each receiver acknowledged page one and SQL held its exact 170-byte continuation token, the fixture killed the standby Frontend and released page two. The active Frontend accepted the second execution. The Worker reported at least two failed refresh calls for the same standby, namespace and run. A heartbeat persisted after those failures retained schedule 5, attempt one, the original owner, start time, page token and progress of 1/3. The active Admin record still showed the same running restore.

The replacement standby Frontend listened on the original address and acknowledged the remaining two executions. The combined old and new receiver logs matched all three expected tuples exactly once, as did the active log. The workflow preserved the start time and finished 3/3 with zero skips. Both activities completed on attempt one. Both Admin records reported the matching restore ID completed with a close time and increased config version.

This tests a real Frontend process outage while standby History, replication Workers and storage remain up. It covers application retries inside one activity. It does not establish exact retry intervals, transport-internal attempt counts, Worker loss, endpoint changes, full-cluster failure or failover.
