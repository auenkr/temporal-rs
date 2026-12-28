# Retry dispatch across a pre-poll History replacement

This follow-up to `history-matching-delivery.md` uses the same pinned Go and disposable PostgreSQL clusters. The sole worker poll starts after the first replacement has had three seconds beyond successful Scheduled Describe to process due tasks. A second replacement occurs after Matching receives the committed attempt-2 start but before it sees the injected Unavailable. No worker token is constructed.

## Reproduction

`a2f2df85b`, Actions `52157553352`, observed two distinct effects. Both jobs intentionally failed the initial single-row backlog assumption.

* Go → Go job `161282644973` had multiple Matching stamp-2 rows after restart. CHASM and execution version remained byte-identical, version 3 and root transition 2, with the original dispatch timestamp.
* Go → Rust job `161282644701` also had multiple stamp-2 rows. Execution version increased from 3 to 4. The root and logical dispatch changed from transition 2 to 3, and the scheduled timestamp became Go zero time (`-62135596800` Unix seconds). Public Describe still reported Scheduled attempt 2.

Pinned Go `chasm/lib/activity/tasks.go` validates the scheduled stamp and calls Matching as a side effect. Rust `dispatch_standalone_retry` instead called `enqueue_standalone_dispatch`, which replaced the scheduled logical task with an immediate transfer and persisted the changed root. This explains the extra transition and why a fresh Matching request could carry a different reference. Replaying a due dispatch may legitimately enqueue multiple copies. A single Matching row is required before takeover, and every post-takeover stamp-2 copy must preserve the original component reference. No ordinary validity selector relaxes its uniqueness assertion.

## Change

The timer executor sends the validated request directly through existing Matching dispatch. It releases the lease before the RPC and retains active ownership, version, deadline, stamp and scheduled-state guards. Pure timeout processing only expires activities. Focused tests repeat dispatch preparation and require identical requests, unchanged CHASM nodes, and no transfer insertion. The integration fixture additionally checks the exact execution version delta from lost attempt 2 to delivered attempt 3, one timeout and one start.

## Verified result

Actions `52159089455` passed at `438d4bb84e51b9c1b081c470f614a2134232acc0` on `wip/m5-queued-takeover` above `94bc063ff`.

| History owners | Job | Time between starts |
| --- | --- | --- |
| Go → Go → Go | 161287528904 | 17.004842492 s |
| Go → Rust → Go | 161287529191 | 17.004450731 s |
| Go → Go → Rust | 161287529146 | 17.009145059 s |

All three went from one queued stamp-2 entry to two with identical references, unchanged execution version 3, root transition 2 and byte-identical CHASM state. Pickup moved 3 → 4. After the injected loss, same-ID Unavailable and a fresh obsolete stamp-2 request, the original poll returned attempt 3 with prior StartToClose failure at version 6. Public completion with the actual token moved 6 → 7 with one Outcome. Both duplicate completions returned exact typed NotFound without writes. Job 161287529191 also passed all four focused Rust tests. This resolves the previously observed pre-pickup mutation and extra timeout dispatch version for these cases. The fixture exercises an active History process swap on one database, with one partition and one poll. It does not measure namespace promotion or the frequency of backlog replay.

## Combined M2 verification

Actions 52300169584 at b2c4e345f passed Go → Go → Go, Go → Rust → Go
and Go → Go → Rust. All three kept version 3 and root transition 2
through pre-poll takeover, preserved the original Matching references,
then advanced to version 4 on pickup. Attempt 3 arrived after 17.005
to 17.010 seconds. Job 161744868165 also passed all 12 standalone retry
unit tests including the newer operator and timer stamp checks.

Select queued=true in history-validity-delivery.yml for these three
sequences. The default keeps the single replacement after lost pickup.
Replay may enqueue more than one Matching copy. It must not rewrite
the durable retry deadline or the activity root.

## Rust-origin queued takeover

Actions `52160726008` at `9eb8524c7d11db62228af0557f45594399eba389` passed all three cases on `wip/m5-rust-queued-takeover`. The two Rust-origin cases start with Rust History and Go standby before eager attempt 1. They use the corrected dispatch from `438d4bb84` without further production changes. The control uses Go `6f1263af4e13f70502187053004d4680d582e043` throughout. Go Frontend and Matching remain running while History is replaced before polling and again after committing stamp 2.

| History owners | Job | Attempt 2 dispatch before and after first swap (UTC, Dec 27 2026) | Time between starts |
| --- | --- | --- | --- |
| Go → Go → Go | 161292776533 | 19:42:30.225554216 | 17.005720890 s |
| Rust → Go → Rust | 161292776189 | 19:44:03.276569181 | 17.009014075 s |
| Rust → Rust → Go | 161292776376 | 19:46:05.894247135 | 17.005096934 s |

Each deadline equaled the stored completion time plus one second and matched the logical dispatch timestamp exactly. Each replacement preserved the CHASM rows and version 3, root and Matching transition 2. Matching had one stamp-2 entry before replacement and two afterward with identical references. Pickup preserved the deadline and moved version 3 → 4. The lost response produced same-ID Unavailable and two fresh obsolete requests in every job. One real poll returned attempt 3 after StartToClose and the two-second persisted retry interval. Neither pickup preceded its deadline. Version 6 → 7 completion with the returned token produced one successful Outcome. Both duplicate variants returned typed NotFound without further writes. These observations cover the single-partition worker fixture above. Replay count and exact elapsed time are observations, not guarantees.

## M2 Rust-origin verification

Actions 52307562055 at db017dc19 passed Go → Go → Go (161769706131),
Rust → Go → Rust (161769706789) and Rust → Rust → Go (161769706700).
Each pair of queued snapshots had the same dispatch timestamp, version 3
and transition 2. Pickup advanced to version 4. Attempt 3 started after
its two-second retry deadline in every case, 17.005–17.009 seconds after
the prior start. Use queued_rust_origin=true for this matrix. It takes
precedence over queued=true, which retains the earlier Go-origin cases.

## Two competing worker polls after replay

Actions `52162477307` passed all four jobs at `0b6fc31922df8ae37c5ee8f2407168d55ec8759b` on `wip/m5-queued-poll-race`. This fixture-only delta from `3bbba2617` uses pinned Go Frontend and Matching, one partition and independent disposable databases. The `-race` selectors replace History once before polling. They omit the separate response-loss injection to isolate competing delivery of stamp 2.

| History change | Job | Token recipient | Empty poll |
| --- | --- | --- | --- |
| Go → Go | 161298397378 | race-a | race-b |
| Go → Rust | 161298397239 | race-b | race-a |
| Rust → Go | 161298397557 | race-a | race-b |
| Rust → Rust | 161298397356 | race-b | race-a |

Each job saw one stamp-2 row before replacement and two with the original reference afterward. Scheduled CHASM rows, dispatch timestamp, root transition 2 and execution version 3 stayed unchanged. Two concurrent public polls used distinct worker identities. The disposable client overlay held both requests before History invocation until the harness observed distinct request IDs, then released them together. Each winning token, worker, Matching PID, request ID, reference and start timestamp matched the durable start at version 4. The competing History request returned typed ObsoleteMatchingTask with `invalid transition from Started`.

The winner used the original worker token to persist one successful Outcome at version 5. Identical and conflicting completions both returned typed NotFound with unchanged storage. The second public poll remained open through completion and returned empty OK around 29 seconds after launch, with no additional write. The observed worker identities are incidental. This bounded check does not establish fairness or behavior after the second poll returns.

On wip/m2-seven-routes select queued_race in history-validity-delivery.yml. It takes precedence over the other queued options. Both fixture files match 0b6fc3192. The four results above cover the source revision.

## Competing polls with loss of the winning pickup response

Actions `52164007632` at `04799ceb7f6cc5602ac307c65f56cfe259fbbfce` passed four jobs on `wip/m5-queued-race-loss`. This fixture-only delta from `aa3479ada` combines the two-poll barrier with the disposable response-loss overlay. Go Frontend and Matching remain alive. History changes once before polling and again with the successful stamp-2 response held in the Matching client. Each job saw two queue copies bearing the original reference and two distinct requests at the barrier.

| History owners | Job | Held start | Worker receiving attempt 3 | Time between starts |
| --- | --- | --- | --- | --- |
| Go → Go → Go | 161303299452 | race-a | race-b | 17.004860490 s |
| Go → Rust → Go | 161303298955 | race-a | race-a | 17.005404333 s |
| Rust → Go → Rust | 161303299819 | race-b | race-b | 17.011019594 s |
| Rust → Rust → Go | 161303299349 | race-a | race-b | 17.004354348 s |

The other original request received typed ObsoleteMatchingTask before the second owner replacement. The overlay suppressed the successful response only after confirming the persisted worker, request ID, timestamp, stamp, reference and version 3 → 4. Each job then saw same-ID Unavailable and a fresh obsolete request distinct from both originally gated IDs. No worker received attempt 2. Following StartToClose and two seconds of retry backoff, attempt 3 started at version 6. These are two durable starts after the setup attempt, one for each stamp. There was one worker token across both polls. The recipient matched the persisted attempt-3 identity and could be either worker.

Completion with the actual token advanced version 6 → 7 and wrote one successful Outcome. Identical and conflicting duplicates both returned typed NotFound without writes. The remaining poll returned empty OK around 29 seconds after launch. No further recorded pickup success or stored change was observed by then. The same-ID successful replay branch was not observed. These are single-partition process replacements on the same active database, with no namespace promotion or claim beyond the two polls.

On wip/m2-seven-routes select queued_race_loss in history-validity-delivery.yml. It takes precedence over queued_race and the other queued options. The fixture and overlay match 04799ceb7. The results above cover that source revision.
