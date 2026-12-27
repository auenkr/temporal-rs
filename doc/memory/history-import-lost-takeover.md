# Lost final import success during History takeover

Branch `wip/m5-import-lost-response` extends `9c6fdb0c7`. History import Actions run `52145196140` passed at `d034da4d90d92dbf546025e14cb59254a48518c5`. Go pin `6f1263af4e13f70502187053004d4680d582e043`. No service or policy changes.

`LOST_IMPORT_RESPONSE` already exercises direct History with retries disabled, including a lost staging reply. `DEFAULT_IMPORT` kills the owner during an open insert. `AMBIGUOUS_IMPORT` isolates loss of the successful final token-only commit under the default Go History client during a live two-member takeover. The workflow runs all three in each job.

| Owner → survivor | Job | Physical history digest before commit and after both replays |
| --- | --- | --- |
| Go → Go | 161243094940 | b27de942e42cbdd3301526eee2518fa1 |
| Go → Rust | 161243094606 | c7ec7935a0c0ddf00e397926bb102aab |
| Rust → Go | 161243094825 | 894ccba77e6d8a335bf2bd1000df3a2e |
| Rust → Rust | 161243095050 | ac820b8ced08e47d8c6a2890a881eabd |

The production Go redirector and default retry wrapper use a static resolver seeded with 7334. The ownership hint points to 7234. Only that logical owner's transport goes through a loopback relay. The test forwards the decoded request once to the checked owner peer and withholds its empty OK. Before killing the owner and stopping the relay, independent PostgreSQL reads require one execution, one matching current row, record version 2, next event 6, write version 1 and all four staged nodes. The survivor PID stays fixed and shard 2 advances range 1 to 2.

Every caller saw two rounds of `7334/Aborted → 7234/Unavailable` and returned nil response with Unavailable. The second owner dial reached the closed relay port, so the trace labels logical destinations and the OS error names the ephemeral port. The same client then explicitly replayed the original token once after convergence. Its only additional import call reached 7334. Both it and a separate Go Frontend Admin replay returned nil response and `AlreadyExists` with `duplicate task, completing it`. Execution data and state hashes, current mapping and physical history stayed unchanged across takeover and each replay. Routed raw reads matched all four source blobs at IDs 1, 3, 4 and 5.

The rollback control had the same default exhaustion but zero execution/current rows and four staged nodes after takeover. Its two explicit retries produced one success and one duplicate. Unavailable alone cannot distinguish the two outcomes. This comparison covers one final commit on PostgreSQL with a live survivor. Dynamic client discovery, lost staging replies during takeover and other stores are outside this case.
