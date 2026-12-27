# Public activity pause conflicts

Fixture-only pick `984cd6a5` on `1b84961dc`. Go `6f1263af` `service/history/workflow/activity.go:284` accepts the same request ID and rejects a different ID with FailedPrecondition and exactly `activity is already paused`. Both SDK calls now use `serviceerror.ToStatus` so success, unrelated failures and different messages fail the scenario. The workflow-level pause checks are separate and unchanged.

The `pause_handoff` pair runs Go first, then Rust History with Go peers. `pause-2` follows a successful `pause-1` replay under Go; `pause-4` follows `pause-3` replay on the original owner. Each successful assertion logs its request, code and message. Existing reset, option changes and subsequent workflow checks remain required. Only the fixture pick is needed for integration, not the isolated trigger. Paired Actions result pending.
