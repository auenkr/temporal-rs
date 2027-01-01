# Batch 15 integration evidence

[Batch 14](combined-handoff-waits-integration.md) was fast-forwarded to `6daab8ffb4bd5f86fafc8c099e736ecf5458eb20` after checking all eight CI lanes, the focused runs, 22 archives and seven driver checkout logs. Batch 15 branch `wip/combined-6daab8ffb` is `fa7070bd3f97ced96f928823a72f8f578e4e369f`, tree `b920c013cefb70e76c05ae77382f2037e4476cf0`, Go `6f1263af4e13f70502187053004d4680d582e043`.

## Integration boundaries

Each prior tip was an ancestor of its new tip. Applied only the following ranges over batch 14, plus its evidence note.

* History `83404b1c6..eef678053`, replication `16cba4639..126ca9e26`, Matching `bd95cd3bd..f01c22836`, Frontend `8421f1465..c49224d9a`, scheduler `531d8aee8..605f2e6db`.
* Worker lifecycle `2f1db22c5..df778b39a`, migration `b7510f05b..c4decae75`, CHASM `1295d9ed6..c3ef99784`, Cassandra `0ff4b1fe1..e13b76d6a`, visibility `df85a7cd1..b6a5dd454`, archive `a89f07623..4b2448130`.

Kept both sets of manual Evals choices and the inventory role check. No scanner race experiments, unfinished branch tips or driver triggers were added to the candidate. History clock rebuild defaults off.

[Initial preflight](https://github.com/auenkr/temporal-rs/actions/runs/53172185713) supplied runner formatting and 34 moved Matching handler locations. Removed a clone of a Copy value and combined the successful handover scope checks. [Test module order](https://github.com/auenkr/temporal-rs/actions/runs/53172878658) and [redundant timer defaults](https://github.com/auenkr/temporal-rs/actions/runs/53173483798) were corrected without suppressing lints. [Final preflight](https://github.com/auenkr/temporal-rs/actions/runs/53180394092) pinned both jobs to the candidate and reproduced its tree. Formatting, strict workspace and four Worker feature Clippy checks, Go vet and tests, role and RPC inventories and recorded CHASM comparisons passed.

## Integrated comparisons

[CHASM](https://github.com/auenkr/temporal-rs/actions/runs/53181896018) passed 44 method rows and per owner 42 cross-owner, 30 manual, 42 tracked and 24 interval records. The live interval scenario uses an isolated sender overlay. The job restored the source and built default History separately.

[History clocks](https://github.com/auenkr/temporal-rs/actions/runs/53181902515), [Nexus delivery loss](https://github.com/auenkr/temporal-rs/actions/runs/53181899338), [parallel pending work on 2 to 4 shard resend](https://github.com/auenkr/temporal-rs/actions/runs/53181905853) and [Worker namespace reclamation](https://github.com/auenkr/temporal-rs/actions/runs/53181909152) passed.

[Isolated driver](https://github.com/auenkr/temporal-rs/actions/runs/53180436492) at `ec37e46c4` used the candidate archive and Cassandra jobs, SDK fixture from `de9152d2c` and queued migration fixture from `76c81b731`. Both sides of the Worker and History comparison were built from the integrated candidate. The six SDK jobs across MySQL and PostgreSQL each required six reaped History processes and two verified update sequences. All six passed, as did migration recovery and local S3 handoff.

[Initial RF3 run](https://github.com/auenkr/temporal-rs/actions/runs/53175423938/job/164666817718) passed shard, execution and QueueV2 assertions, including reconciliation of an uncertain writer. After quorum restoration and Frontend replacement the three-event history was readable. The next task poll failed with Unavailable and “Not enough hosts to serve the request” from Matching resolution. History readability alone did not establish Matching readiness. Only the failed job was retried.

[The retry](https://github.com/auenkr/temporal-rs/actions/runs/53175423938/job/164677367247) reproduced the discovery failure. Added a 30-second bounded DescribeTaskQueue probe after each owner change, before completing the outstanding token. [Integrated RF3](https://github.com/auenkr/temporal-rs/actions/runs/53180436492/job/164682695728) observed transient Unavailable responses before the route became ready and then passed both token transfers and final history checks. No workflow command or poll was retried by the new probe.

[The first scheduler build](https://github.com/auenkr/temporal-rs/actions/runs/53175434101) exposed a mutable borrow held across CHASM validation when scheduler replay was enabled. Reborrowed the prepared start request immutably and added an explicit eval-scheduler-chain compilation to preflight. Both approval paths and the source grant checks remain in place.

[Forwarded activity](https://github.com/auenkr/temporal-rs/actions/runs/53181886307), [speculative workflow](https://github.com/auenkr/temporal-rs/actions/runs/53181889408) and [task expiry](https://github.com/auenkr/temporal-rs/actions/runs/53181892718) all passed.

[First visibility job](https://github.com/auenkr/temporal-rs/actions/runs/53181912309/job/164687351453) failed an exact activity count in the Go to Rust lost AddTasks response case. Archive 18419396880, partial_active_delete_lost_go_rust-companions.log, shows successful AddTasks replay followed by a delete of ID 0 returning “Not enough hosts to serve the request” and a second attempt. This is evidence of an unexpected retry, not proof of a duplicate committed delete. The test still requires exactly two delete attempts across the two IDs.

[Visibility attempt two](https://github.com/auenkr/temporal-rs/actions/runs/53181912309/job/164697261883) passed unchanged. Archive 18420596847 records one delete attempt per ID after AddTasks replay. Discovery timing remains a source of intermittent failure. [Scheduler timeout exhaustion](https://github.com/auenkr/temporal-rs/actions/runs/53183713993) passed both continuation permutations on the final candidate.

## Remaining limits

* History-only rebuild lacks unflushed state. Pending work resend sampled delayed cancellation with separate completion batches. It does not certify buffered completions during a running workflow task or competing owners.
* Frontend tests cover abrupt History loss in private SQL fixtures. ShutdownWorker still needs direct coverage. Scoped Worker and scheduler registration gates remain. The PostgreSQL source version checks do not establish safety under concurrent takeovers.
* Cassandra History remains a certification build with a runtime opt-in. The outage occurred between sequential History owners. Live partitions, ambiguous committed replies and separate failure domains remain open. The new probe handles fixture readiness without changing service discovery.
* Archive checks used disposable endpoints and quiescent local namespace handoffs. Timer inspection is a snapshot. Go does not enforce the Rust preflight. Live MySQL resets and multi-cluster ownership moves remain open.

## Full matrix

[CI](https://github.com/auenkr/temporal-rs/actions/runs/53181883022) passed on attempt one with workspace checks, both builds, baseline and seven Rust combinations. The [verifier](https://github.com/auenkr/temporal-rs/actions/runs/53181883022/job/164697267978) reported 23 sets of 22 passing scenarios.

Verified 25 nonempty, unexpired successful archives. Twenty match the candidate directly (ten CI, three Matching, two scheduler, one each for CHASM, Nexus, clocks, resend and visibility). The failed visibility archive was also inspected and excluded from that count. The two preflight archives belong to driver `285fe9c39` and three isolated archives to `ec37e46c4`. All twelve checkout logs recorded the candidate. Preflight jobs were 164682559063 and 164682559386. Isolated jobs were 164682695276, 164682695548, 164682695618, 164682695622, 164682695655, 164682695682, 164682695685, 164682695709, 164682695728 and 164684088443.
