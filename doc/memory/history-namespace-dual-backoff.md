# Two simultaneous namespace backoffs across cold takeover

Integrate the net range from `e15f4c352` to the tip of `wip/m2-namespace-dual-backoff`. This extends the evaluation only. No Rust change was needed. The History namespace peer workflow defaults to both lost replies. Select `dual_backoff=false` for the earlier single-failure comparison.

[Actions 52322566324](https://github.com/auenkr/temporal-rs/actions/runs/52322566324) passed at `5565ccbfea4224426248a0e2ff66285dffb0486f`. Go to Rust job 161820768299 produced artifact 18062445740. Rust to Go job 161820767768 produced artifact 18062191553. The follow-up removes the temporary push trigger.

The two loopback Go Admin receivers commit creation before the relays replace each reply with FailedPrecondition. Delaying one reply by one second creates distinct deadlines within the same 25-second backoff window. Both source peer states must be FailedRetriable at attempt one before killing isolated History. With History down, the probe reads the unchanged root, two ordered logical backoffs with unique destinations, and one physical CHASM pure timer.

Each successor delivered one second attempt per peer with the original business and run IDs before trigger replay. Both replies were Duplicate. Both peers reached Applied with original first-attempt times and failures preserved. Each receiver saw exactly six RPCs across the five modes. Per-namespace transaction triggers in all three databases verified zero shadow writes, one insert on creation, one update, and no additional writes on duplicate triggers or stale delivery.

The run covers overlapping backoffs with distinct deadlines on two pinned Go receivers. Equal deadlines, further failures after takeover, Rust receivers and terminal exhaustion remain outside this evidence. The single-failure option was preserved but was not dispatched again.
