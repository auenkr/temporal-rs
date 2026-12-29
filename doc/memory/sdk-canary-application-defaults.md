# SDK application worker loss with default routing

[Actions run 52470994884, job 162322366906](https://github.com/auenkr/temporal-rs/actions/runs/52470994884/job/162322366906)
passed at `bb8022cf4143afeb8b0440b80ff1a9cb33546fed`.
[Artifact 18122958783](https://github.com/auenkr/temporal-rs/actions/runs/52470994884/artifacts/18122958783)
is `temporal-sdk-app-defaults`. On `66ba60524` pick `b9d02bd6d` and
these notes. Omit the temporary trigger and cleanup `6bbfd869a`.
The manual-only tree was restored exactly. Select `sdk_defaults=true`.
Leaving it off retains the disabled sticky and eager control verified
in [52469385146](https://github.com/auenkr/temporal-rs/actions/runs/52469385146).

The application subprocess left the Go SDK v1.51.0 sticky cache and
eager activity options at their defaults. The four Temporal services
retained their original PIDs and implementations in each arm. Only the
application worker was killed. Each fresh process executed attempt two
after the first attempt timed out with StartToClose.

| Servers | Root | Killed PID | Retry PID | Normal / sticky workflow deliveries | Activity attempts 1 / 2 |
|---|---|---:|---:|---|---|
| Go | canary-01 | 23129 | 23159 | 2 / 4 | eager / poll |
| Go | canary-02 | 23270 | 23299 | 2 / 4 | eager / poll |
| Go | canary-03 | 23416 | 23446 | 2 / 4 | eager / poll |
| Rust | canary-01 | 23796 | 23837 | 2 / 4 | eager / poll |
| Rust | canary-02 | 23954 | 23984 | 2 / 4 | eager / poll |
| Rust | canary-03 | 24101 | 24130 | 2 / 4 | eager / poll |

All six initial roots requested sticky routing and eager dispatch.
The observer bound nonempty sticky poll responses to the queue and PID
advertised by successful workflow task completions. It matched the
inline activity response to the scheduling command, then matched both
activity deliveries to callbacks by task-token fingerprint, run, PID,
activity ID and attempt. See each arm's `application/dispatch.jsonl`
and the combined `dispatch.json`. No raw task tokens are recorded.

The 18 dispatch mutations cover missing delivery, broken callback binding
and missing schedule. The original 52 rejection controls passed with
18 distinct closed runs. Each arm verified nine executions, six current
pointers, nine decoded histories, nine visibility rows and 15 SQL controls.

These counts describe successful public responses for the initial root
runs. They do not measure cache hits, failed polls, internal routing hops
or the distribution under load. The checker reports actual paths and
validates their bindings without requiring a specific scheduling mix.
The prior disabled run has no equivalent wire trace. SQL checks final
state after shutdown. Only the Go application SDK was exercised.
