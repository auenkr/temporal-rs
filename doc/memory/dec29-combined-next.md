# December 29 follow-up candidate

The new branch `wip/dec29-combined-next` starts at frozen `a53f9a8261b98e85c4651c4648f91592d166f8bb`. Test revision `2a233fca8716b9b79004518db398d2571a42815b` combines the following changes. The earlier [strict and supplemental inventory](dec29-combined-history.md) remains tied to its original SHA.

- Shutdown commits `77a788d37`, `969a14319` and `449be2079` correspond to `608e45c60`, `e386c1ba0` and `ffb2146ef`. History wakes long polls with the validated snapshot before draining gRPC. See [shutdown evidence](scheduler-history-exit.md).
- Sidecar commits `8ae7a8c05`, `f63a49515` and `00d229344` take `1faaa1129` once, `c8e1f8d55` without its temporary caller, and `a74be4147`. Do not pick the equivalent child implementation `f733ad58a` again. See [sidecar checks](history-peer-sidecars-dec29.md).
- `2a233fca8` takes the seven Worker runtime paths through `96e76450b` including `378b547f2`, plus the listing fixtures and notes from `1d8cd06d5`. The existing count provider was already present. Listing requires explicit `TEMPORAL_WORKER_MIGRATION_LIST=1` and the isolated global namespace. It serves one page of 1–1000 rows and leaves continuation to the caller. See [listing evidence](dec29-worker-list.md).

No SDK canary changes, temporary push callers, live operations or default service activation are included.

## Full CI

[Checks](https://github.com/auenkr/temporal-rs/actions/runs/52463287319/job/162297127851) and [PostgreSQL evaluations](https://github.com/auenkr/temporal-rs/actions/runs/52463287319/job/162305109312) passed on the test revision. The latter compared individual and combined swaps against all-Go, enforced the unported service and production guards, and compared the isolated Rust Worker against all eight Go Worker controls. [Artifact 18125505783](https://github.com/auenkr/temporal-rs/actions/runs/52463287319/artifacts/18125505783) contains the evaluation output. Matching acceptance, Matching coverage and timing audit were skipped. The proof refs are `wip/d29-next-ci` and `wip/d29-next-peers`.

## Integrated PEERS

[PEERS 52463289979](https://github.com/auenkr/temporal-rs/actions/runs/52463289979/job/162297139072) passed on the test revision with all scenarios, one iteration, Rust History and Go peers against pinned Go. [Artifact 18122335398](https://github.com/auenkr/temporal-rs/actions/runs/52463289979/artifacts/18122335398) retains the ordinary inventory and both sidecars.

The inventory reported 14 method names with paired successes. Each implementation verified two deletions. The wrapper reported Unknown while the wire, semantic conversion and SDK returned code 5 with NotFoundFailure. Execution and pointer counts were 0/0 and visibility was empty. Each side rejected 13 altered inputs. Each terminated child had WorkflowTaskCompleted, close event 5 and one reply. This sample did not observe rejection or termination before pickup. It cannot relabel the five earlier unmatched rows. HANDOFF and SYNC were not repeated here.

## Remaining gaps and separate evidence

The focused shutdown run returned Running with next event 3 on both stops and later Completed with next event 6. Rust stopped in 7 ms. Both 30-second scheduler SQL lookups still missed their deadlines. The change preserves the deadline and the misses.

The listing provider is read-only. The earlier successful live CHASM comparison used Go History and Matching. A separate [Rust History follow-up](https://github.com/auenkr/temporal-rs/actions/runs/52463680501) passed paused schedules with explicit scheduler evaluation gates. The activity job found three persisted roots per Frontend and zero visibility rows after 45 seconds, before Worker listing. This remains a visibility gap. The follow-up harness is outside the candidate.

The owner subsequently fixed visibility task creation and lease selection on a separate branch. For future integration review the net History changes from `7304a2790..80f41423d` and omit the temporary trigger. The owner reported passing [Rust History](https://github.com/auenkr/temporal-rs/actions/runs/52465794570/job/162305356178) and [Go control](https://github.com/auenkr/temporal-rs/actions/runs/52467762365/job/162311807525) after replacing exact timestamp equality in the control with ordered, stable timestamps. [Both graceful swaps](https://github.com/auenkr/temporal-rs/actions/runs/52468647356) passed on both Frontends after first publication. This does not cover backfill or recovery before publication. None of these later changes are in `2a233fca8`.

A separate [pre-publication crash test](https://github.com/auenkr/temporal-rs/actions/runs/52470500213) at `3a466a5b2` covered recovery with three durable tasks and zero visibility rows at the kill. The owner observed three row changes with the original versions in all four lanes and no further changes at five seconds. Backfill remains outside that test.
