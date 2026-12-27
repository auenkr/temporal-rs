# Standalone activity initial dispatch

Base `7caa31420`. Apply `effdd3582` (scheduled state and durable enqueue), then `53e092b9b` (Matching sender, validity, pickup and token routing), then `4beaafa67` (paired fixture). The push-only caller targets the isolated branch. The reusable History comparison selects `history_standalone_initial` and keeps Frontend, Matching and Worker in Go.

Pinned Go `chasm/lib/activity/statemachine.go` advances Count and Stamp on scheduling, not pickup. The due retry handler should call `enqueue_standalone_dispatch(stamp, true)` in its write after checking the current scheduled attempt. No second sender is needed. Initial dispatch uses stamp 1. A physical transfer carries the root activity dispatch data; reread status and stamp and release the run lease before calling Matching, which may synchronously call History. Multiple sends are possible. Only a matching in-progress start request ID reuses the start response; pickup records StartedStamp without incrementing Count.

Go `chasm/lib/activity/attempt.go` sends no workflow execution or clock. Matching constructs the token from its task data, so the workflow run ID can be empty. The component reference carries the activity run ID. Check namespace, root archetype, path, business ID and any explicit token run ID before using the reference run ID.

The comparison requires a scheduled non-eager response, a public poll with the input, header, activity run, attempt and stamp, invalid dispatch after pickup, matching Describe identity and start time, then completion and exact returned payload. A passing pair would not establish timer behavior, retries, process restart, failover, versioned workers, or exactly-once enqueue.

Run `52116101690`, job `161149941382`, passed at `4beaafa67f9a44415361345b1be6a4973bb501ce`. Both pinned Go and Rust History logged `completed result=verified`; Rust also logged `attempt=1 stamp=1 dispatch-valid=false`. This run predates the strict checks.

Strict paired run `52116960087` passed at `f5505d827b0b859d053eee9e6c0196f50a4f38e8`. Include `5786cdfd0` for Go `chasm/tree.go` root reference semantics (no component initial transition) and the zero-delay bucket. Both owners rejected a different request ID and wrong stamp after pickup with FailedPrecondition, `activity attempt stamp mismatch` and exactly one ObsoleteMatchingTaskFailure. The original worker identity and start timestamp were unchanged, and the original token completed the activity.

For M2, apply `5786cdfd0` after the three picks above. Retry integration `f4205c6c9` already contains the two production picks; do not duplicate them. On its formatted dispatch module preserve the retry work while applying the two production changes from `5786cdfd0`: use the current execution transition without a root initial transition in the reference, and set `StartDelayBucket::None` for zero delay. Keep the strict fixture changes as well.
