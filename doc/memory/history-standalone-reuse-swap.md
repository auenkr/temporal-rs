# Standalone stale task after ID reuse

Separate from lost acknowledgement. Retain an unpolled task, cancel its run and explicitly allow duplicate ID with a fresh request, queue and input. Require both durable component references (same namespace, ID and stamp 1, different runs) before and after History-only replacement. Check direct History validity false/true, bounded retired queue silence, latest scheduled pointer, fresh pickup token and result, explicit old cancellation and run-scoped attempt audits. Different queues isolate which dispatch a worker can see. Silence does not establish physical removal.

Run 52129078509 job 161191417335 failed compilation only: `storedRun` collided with the handoff fixture type. The corrected helper is `storedReuseTask`. No runtime evidence from this run. The independent eager-token branch does not contain this helper.

Run 52129887888 at 8e36b25df reached Go restart with both stored references validated before the swap. After restart the new queue printed an empty decoded task. The old single-hex decoder could not distinguish zero rows from multiple newline-separated rows. Diagnostics now print physical keys, counts and decoded references individually, retaining the exact one-row gate. The Rust start fix from the independent eager-token baseline is a separate commit and cannot affect this Go control.

Run 52131670002 at 3066757c4 resolved the ambiguity. Go restart retained the retired /3 row and the successor root row, then showed a second successor delivery on /1. Both successor keys had numeric task ID 1, run 01a2b82d-f9fb-7dea-9127-4412e2976ae9, stamp 1 and transition count 1. This establishes physical redelivery across the observation window, not the precise acknowledgement timing or duplicate worker execution.

The follow-up requires one row per queue before replacement and exactly one unchanged retired row throughout. The original successor key and bytes must survive. Only after replacement can one additional physical key appear, with matching TaskInfo including exact component reference and stamp, allowing later creation with unchanged expiry interval. Log all keys and counts. Probe every observed successor partition while started and after completion in addition to the public negative poll, typed stale pickup rejection and committed attempt sequence. Polls are bounded; no physical cleanup claim.

Run 52132749213 at d00cbc994 reached Rust to Go and failed the retired Describe comparison: missing duration became 70,390,660 ns and absent search attributes became an empty message. Pinned Go derives duration from close minus schedule and wraps Visibility.SA even when absent. Rust omitted both projections. Pick 32bf1415f reads existing timestamps and the visibility node without writing them. The new comparison keeps both fields in exact protobuf equality, asserts the initial computed duration and empty message, and compares every retired execution and CHASM column from cancellation through takeover and successor completion. Only the previously established size estimate is logged separately.

Run 52135260132 at e9143ef58 failed Rust to Go with `old run changed: []`. Both exact retired SQL comparisons had passed before this error. The predicate compared the entire response, but the diagnostic listed only Info fields. Pinned Go fills response.run_id from the execution key; Rust populated only info.run_id. Pick 2627b6a15 copies the resolved ID, not the possibly empty query ID. The fixture additionally requires both IDs for explicit and latest queries and reports envelope, Info and outcome differences separately. No additional normalization.

Run 52137049670 at 2bd6a0bf2 isolated `long_poll_token` on Rust to Go: identical run IDs, Info, outcome and retired SQL. Pinned Go's live Describe calls `ctx.Ref(a)` even on closed runs. Only detached DescribeComponent explicitly clears it. Pick 22b39cfe3 shares the dispatch root reference builder with Describe, including the resolved run and current execution transition. The fixture checks decoded references against persisted transition history on retired and successor queries, retaining exact retired token bytes in full-response comparison.

## Verified scope

GitHub Actions 52138535039 passed at `851daa957e1f6cae1798af847e2a13729dec321c`: pinned Go restart controls and Rust→Rust, Rust→Go, Go→Rust with Go peers. The retired run stayed canceled with unchanged SQL; stale pickup was rejected and the successor recorded one start and completion. This verifies token issuance, not waiting with a supplied token, physical task deletion or unbounded absence of redelivery.

After lost-ack cancellation and guarded local reuse `65a0e8415` (equivalent to `3066757c4`, do not apply twice), take `32bf1415f`, `2627b6a15`, `22b39cfe3` in order. Integrate the workflow and eval-only delta from `50acaee7b..851daa957`, preserving other selectors. No replication or wait changes are required.

## M2 integration on 2026-12-28

[Actions 52247723978](https://github.com/auenkr/temporal-rs/actions/runs/52247723978/job/161571561907)
passed both columns at `6939c5bdf`. The existing guarded reuse change was
present once. Describe now uses the integrated activity lookup and shares
the persisted root reference builder with dispatch. Go restart controls,
Rust restart and both cross-language swaps preserved the retired SQL state
and allowed one successor start and completion. Stale pickup returned
FailedPrecondition with different messages (“invalid transition from Canceled”
on Go and “activity not scheduled” on Rust). Token transitions matched
storage. Polls were bounded and supplied-token waiting was outside this run.
The temporary integration trigger was removed after verification.
