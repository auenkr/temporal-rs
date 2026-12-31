# Replace a live worker redirect across Matching takeover

[Evals 52944561019](https://github.com/auenkr/temporal-rs/actions/runs/52944561019) passed at 688c44e6c with pinned Go 6f1263af4e13f70502187053004d4680d582e043. Select build_forward, auto services and one iteration. PostgreSQL, Frontend and History stay in place. Only Matching changes.

The former forwarding test added and deleted edges. The extended case replaces bridge → terminal with bridge → canary while a source-build task is on disk. The loaded child must match the full root user-data protobuf at version 5. After takeover the new owner must retain that version and reject the version 4 conflict token with the exact Go error. The rejected write must leave SQL bytes, version and reverse index unchanged.

Both upstream child polls must return NewerBuildExists(canary) without a token. The direct partition 1 poll for canary forwards to the root and completes the original run on attempt one. With another source task persisted, the new owner replaces the edge back to terminal at version 6. Cycle rejection, upstream statuses and terminal delivery still apply. Deletion advances to version 7 and routes a fresh run to bridge. Both edits require propagation to the already loaded child.

Three Go → Go controls plus Rust → Rust, Rust → Go and Go → Rust passed. All 18 forwarded workflows completed on first delivery, six per target. No runtime discrepancy surfaced. This covers sequential graceful owners and a loaded child on the same host as root. It does not cover overlapping writers or a partition split between hosts.
