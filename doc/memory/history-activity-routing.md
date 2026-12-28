# Versioned workflow-backed activity pickup

On top of `d05052e92`, take `7bdf01f05` and `291c0e9c4` together. The production changes are in engine/activity.rs and engine/reset_versions.rs. The latter reuses the History host's Matching client and adds a separate routing cache keyed by namespace, queue and type. Cache current and ramping data, then calculate the target per workflow ID. This follows pinned Go `6f1263af4e13f70502187053004d4680d582e043` in service/history/api/recordactivitytaskstarted/api.go. Standalone activities retain their own path.

[First comparison 52243044449](https://github.com/auenkr/temporal-rs/actions/runs/52243044449) stopped on Go. The initial fixture incorrectly expected no workflow bookkeeping change on replay. Go returns the stored activity start but commits an active workflow update even for a repeated request ID. Do not confuse this with workflow task start replay.

[Actions 52243838012](https://github.com/auenkr/temporal-rs/actions/runs/52243838012/job/161559242261) passed at `291c0e9c4`, artifact `18028198862`. Formatting job `161559241787` passed. Scenario `history_activity_routing` ran Go History then Rust History with separate disposable databases and Go peers.

- Stale stamp, stale behavior, directive build red and scheduled fallback build old returned the exact obsolete task detail and message. Missing build took precedence over stale behavior. Each rejection preserved execution info, record version, event boundary and activity.
- Modern options, legacy series and the equal revision independent activity stored the original identity, clock and both deployment representations. Replaying the same request ID with changed stamp, identity and directive preserved the activity protobuf, returned the same clock and time, and left next event ID at 6. Both owners advanced execution record 5 to 6 and state transition count 4 to 5.
- Go Matching reported green at revision 7. Blue at revision 7 started independently. Blue at revision 8 in the same series initiated a workflow transition. Blue as current at revision 7 also initiated a transition. Both transitions preserved the pending activity, scheduled workflow task 6 and returned typed ActivityStartDuringTransition. Repeating during the transition caused no additional write.
- Public pinned and auto-upgrade rollout controls retained the expected blue/blue/blue and blue/green/green histories and linked activity delivery checks.

The direct transition cases stop at the pending workflow task. This run does not cover ramp percentages, cache expiry, revision checks disabled, or pickup after the transition completes. Full workspace CI was outside this comparison.
