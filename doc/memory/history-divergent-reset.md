# Live HistoryV2 signals after a competing reset

Run `namespace-smoke.yml` with `global_restore=true` and `divergent_reset=true`.
Use separate branch refs for concurrent dispatches. The workflow cancels an
older run on the same non-main ref. The `sender` label identifies Rust on
cluster A (the new active receiver of reverse traffic), `receiver` puts Rust
on B (the former active sender), `sender-rust` uses Rust on both, and `go`
is the pinned all-Go control.

Both clusters have workflow task completion event 4 at version 2. Hold B's
signal and task schedule (events 5–6) and next signal (7) in the reverse
relay. Return ownership to A at version 11 and reset at completion 4 before
release. A terminates the old run and forks after event 3. The winning prefix
is the three shared events, reset failure, and task schedule. Require the
current run ID, identical prefix, both original signal attributes in order at
6 and 7 with version 11, and byte-equivalent decoded history after replay.
The relay withholds acknowledgments after commit, forces a replacement stream
with or without restarting A's History, then checks both the wire watermark
and persistent reader past an independent marker termination on shard 1.

## Baseline

Fixture 83ecb9af on b823593b runtime, Actions 51837696410. Both Go controls
passed. Cold job 160260975583 held tasks 1048605 and 1048608. At 19:49:01 UTC
on 2026-12-25 the relay withheld 1048609 with persisted and wire cursors at
1048601. Stream 3 replaced stream 2. At 19:49:04 both cursors reached 1048631,
past marker 1048614. Seven events and exactly two signals survived restart.
Cold Rust source with Go winner passed. The remaining warm Rust source with
Go winner was canceled by a newer dispatch. All four Rust winner jobs failed.
Job 160260975949 stopped before acknowledgment with `former-owner branch conflict`.

Initial repair 4082b3e0 reached a debug stack overflow on the active History
worker (51842693141, artifact 17871331876). The eventual frontend host error
masked this. Inspect active-history-rust.log first. Isolate the nested commit
instead of increasing runtime stack sizes.
