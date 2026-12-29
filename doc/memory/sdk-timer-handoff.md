# Pending workflow timers across History replacement

The [manual handoff workflow](../../.github/workflows/temporal-sdk-timer-handoff.yml)
extends the [homogeneous timer probe](sdk-timer-timeout.md). It uses the
same pinned Go SDK and terminal activity check. Frontend, Matching and
system Worker stay on Go. Only History changes, once per fresh database
pair. The gggg arm starts with Go History and the grgg arm starts with
Rust History. The application worker stays up.

1. The workflow must catch a typed StartToClose error after one activity
   attempt. It then starts a 180-second timer and a 60-second timer.
   The client publishes its barrier only after events 11 and 12 appear.
2. Before stopping History and after starting its replacement, the launcher
   checks every process identity and takes read-only SQL snapshots. The
   SDK prefix must match all persisted events through event 12, with
   next ID 13, the same run, namespace, shard, current pointer, branch
   and open visibility. Each snapshot runs five negative controls.
3. Each snapshot must also contain two distinct timer_info_maps entries.
   The decoded TimerInfo IDs and started event IDs must match the SDK
   events. Each expiry must equal its original event time plus its delay
   and still be in the future at inspection. The two deadline maps must
   match across owners. This rejects a timer that fired before replacement.
4. The 60-second timer must fire exactly once. The SDK must observe
   cancellation of the 180-second timer. The final check requires
   `StartToClose/fired/canceled`, all 18 events, unchanged history prefix,
   no pending timer rows and exact closed SQL state. Each arm also
   rejects four corrupted history variants and a stale current pointer.

The two-second activity timeout precedes the handoff. Only the workflow
timers span replacement. This is graceful replacement while timers are
pending. Expiry during downtime, cron recurrence, process crashes and
latency bounds are outside the probe. No production changes are needed.

[Actions 52522949283, job 162496729064](https://github.com/auenkr/temporal-rs/actions/runs/52522949283/job/162496729064)
passed at `215ff150a` with [artifact 18146217196](https://github.com/auenkr/temporal-rs/actions/runs/52522949283/artifacts/18146217196)
on 2026-12-29. Both arms returned `StartToClose/fired/canceled` with
18 events each, two pending timers before and after the swap, and none
at close. All 30 negative controls passed. The workflow now has only
manual dispatch. Integrate the net change from `d0a8becae` and preserve
other dedicated modes in the launcher and SQL reader.

| History | Run | Branch |
|---|---|---|
| Go → Rust | `01a2c1d8-3b47-72ca-9836-edff7f58aa8e` | `01a2c1d8-3b47-7337-bda0-f2caca3d9149` |
| Rust → Go | `b2dbe10f-5c77-4480-a5f4-3d08f4cd47a7` | `c4464df9-5949-4155-9434-4c720d0e6b12` |
