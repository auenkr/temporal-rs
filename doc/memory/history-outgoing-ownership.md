# In-flight activity ownership on failback

M2 `1b84961dc` already had the failback fixture and classic SyncActivity conversion for the legacy queue. Use `b5d9e4d35da9b8a6c4408efe3bdde055d32649f7` on that base. It routes live SyncActivity through `replication_sync::convert` after namespace and target filtering. The earlier outgoing branch `6b0f13721` contains a separate implementation. Avoid importing both. The original [sender failure](https://github.com/auenkr/temporal-rs/actions/runs/52069873118/job/161002005485) reported unsupported non-HistoryV2 replication and the promoted heartbeat did not reach Go.

The three Go response APIs check active ownership before mutation. Rust now checks in `activity_lease` before acquiring the workflow. After native promotion and failback (versions 1 → 2 → 11), submit failure, cancellation without a prior cancel request, then completion directly to the outgoing History with one live token. Each must return FailedPrecondition with NamespaceNotActiveFailure and the correct namespace and clusters. After each response both databases must retain one started version-2 activity at attempt 1, the original heartbeat and next event 6.

## Actions evidence on b5d9e4d35

Dispatch `namespace-smoke.yml` with `global_restore=true` and the indicated `history_case`. Each PostgreSQL pair uses default namespace refresh and pinned Go `6f1263af4e13f70502187053004d4680d582e043` peers, changing only one History service.

- [activity_failback_outgoing](https://github.com/auenkr/temporal-rs/actions/runs/52081549985) passed with outgoing Rust standby History (161039307712) and all-Go control (161039309211). Go resumed ownership.
- [activity_failback](https://github.com/auenkr/temporal-rs/actions/runs/52082527375) passed with returning Rust History (161042422985) and all-Go control (161042423221). Go rejected the stale responses.

All four jobs passed the rejection and database checks. The returning owner accepted one completion and returned NotFound on replay. Before and after a 12-second duplicate poll window the returning cell had eight history events, one version-11 completion linked to schedule 5 and start 6, next event 9 and no pending activity. No extra delivery was observed. This bounds the observation to the fixture window and makes no guarantee about external side effects.
