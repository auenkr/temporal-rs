# Offline namespace restore commands

The zero in the System Worker inventory at `0e24c1c17` describes registration.
The Rust implementation already exists in `temporal-worker/src/restore_namespace.rs`
and is used by the scheduler example. See also `m3-restore-namespace.md`.
Reuse it in a private workflow registry. Keep production registration unchanged.

Actions 52259066210, job 161608202588, artifact `restore-mock` 18035950869
verified `fb69da13a1bed3d9492d57f83e020df8c6ec895f` on `wip/m6-restore-commands`.
Go pin `6f1263af4e13f70502187053004d4680d582e043` generated five histories
against a loopback mock. Both SDKs replayed all five. Fresh Rust task processing
matched 18 ordered commands across 14 tasks. The 41 workflow library tests,
focused Clippy and both formatting checks passed.

* Success, zero stats and synthetic attempt 3 each schedule RefreshExecutions,
  upsert RestoreStats before scheduling CompleteRestore, then return stats.
  Check exact activity attributes including retry policies and job payload
  with RestoreVersion 9007199254740993, memo bytes and result bytes.
* Non-retryable NamespaceRestoreStopped during refresh prevents both memo
  and completion activity. Failure during completion leaves the memo command
  in history. Compare failure message, failure info and cause, excluding
  SDK-specific outer stack and source.

Run 52256825648 compared a Rust command before eager reservation with Go's
outgoing RPC. The workflow-only SDK has no activity slots. The Actions
checkout exposes the existing Rust reserve function and runs it with no
slots before comparing, preserving an exact eager flag check. The test
lives under tests/fixtures so ordinary builds need no private SDK access.
Run 52258130321 verified this approach before the fixture move.

For integration take the three evaluation files at the verified head together.
Commit 3c64585bf duplicates the scoped parent lint fix c3e6fdd00 and can be
omitted if present. No restore runtime change was needed. Activity starts
and outcomes are synthetic. No actual retries, persistence, live restore,
registration changes or destructive calls were tested.
