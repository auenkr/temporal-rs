# Standalone activity takeover before the first Matching send

Actions `52165555703` passed at `1934c90aec688ede30077da4ff53aafc0c023b86` on `wip/m5-unsent-transfer`. The fixture-only delta starts from `27279daa2`. The already-stored backlog control in `52162989457` covered a later boundary. Here the original process dies with a committed transfer and no task in either Matching store.

| History change | Job | Original → replacement PID | Transfer ID |
| --- | --- | --- | --- |
| Go → Go | 161308293158 | 23124 → 23288 | 1048588 |
| Go → Rust | 161308293254 | 23901 → 24090 | 1048577 |
| Rust → Go | 161308293194 | 23636 → 23805 | 1048577 |
| Rust → Rust | 161308292932 | 25581 → 25745 | 1048577 |

`delivery-unsent-*` uses disposable PostgreSQL clusters and pinned Go `6f1263af4e13f70502187053004d4680d582e043` for Frontend and Matching. `unsent-transfer.py` instruments the Go Matching client through a build overlay and the Rust transfer processor in the disposable runner checkout. Only isolated active History receives `TRANSFER_PHASE`. Before sending, it records the PID, unique queue and stamp, then blocks the original process. The replacement records the same boundary and continues normally.

The fixture starts a non-eager activity with maximum attempts one. Before SIGKILL it requires execution version 2, one physical activity dispatch matching the logical root task by payload, transition and offset, the expected namespace, activity, run and stamp, and zero queue rows across `tasks` and `tasks_v2`. It verifies the replacement executable and sole History listener. In each job the replacement produced one observed stamp-1 Matching row with transition 1 and preserved the scheduled CHASM rows and version byte-for-byte.

A public worker poll received the real token matching that queue reference. Its timestamp, worker and nonempty start request ID were persisted at version 3. Another worker's five-second poll returned empty OK with unchanged rows. The original token completed at version 4 with one successful Outcome and matching public result. Identical and conflicting completions returned typed NotFound with unchanged storage. This measures a single partition, one process replacement on the active database and a bounded second poll. It does not prove arbitrary future suppression, a send acknowledged before failure, or namespace promotion.

## M2 integration

[Actions 52327782791](https://github.com/auenkr/temporal-rs/actions/runs/52327782791) passed at d7bcfe98f for Go→Go (161838681065), Go→Rust (161838681398), Rust→Go (161838681617) and Rust→Rust (161838681630). Select unsent in history-validity-delivery.yml. This overrides queued options and uses the pre-send instrumentation exclusively. Existing queued and response-loss modes retain their own overlay. The Rust service source in the repository is unchanged.

## Crash while Matching holds the first successful enqueue reply

Actions `52167191821` passed at `a0eb7e03b1096b4c57da7945f3900aaa47f2e6f3` on `wip/m5-transfer-reply-crash`, a fixture-only change above `449968822`. Earlier `52124102755` injected Unavailable and waited for the original History owner to retry. The `delivery-unsent-*-reply` cases here keep the original RPC open until History dies. No error is returned to trigger an original-owner retry.

The disposable pinned Go Matching handler waits after the engine successfully enqueues asynchronously and before returning the first response. The harness checks one stored stamp-1 task, the pending physical transfer paired with its logical dispatch, and version 2. It kills History, verifies the new executable and sole listener, and checks that the original RPC was canceled. The same Matching PID must record successful replay after the replacement send marker. An early second enqueue fails the case.

| History owners | Job | History PIDs | Matching PID |
| --- | --- | --- | --- |
| Go → Go | 161313600386 | 24138 → 24307 | 24139 |
| Go → Rust | 161313600745 | 23628 → 23801 | 23629 |
| Rust → Go | 161313600746 | 23098 → 23331 | 23099 |
| Rust → Rust | 161313600806 | 18674 → 18841 | 18675 |

Every job observed two queued stamp-1 copies with the same original component reference, unchanged scheduled CHASM rows and execution version 2. A public poll delivered one attempt-1 token matching the durable start at version 3. A second worker poll with a five-second deadline returned empty OK while the activity was running, with unchanged rows. Completion using the original token wrote one successful Outcome at version 4. Identical and conflicting duplicates returned exact typed NotFound and preserved storage. This single-partition check does not establish physical queue cleanup, indefinite duplicate suppression or concurrent worker behavior.

On M2 select hold_matching_reply in history-validity-delivery.yml. It takes precedence over unsent and the queued options. The two Go fixture files and runner overlay match a0eb7e03b. The four results above cover that source revision.
