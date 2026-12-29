# Successor History HTTPS with Rust Frontend HTTP callbacks

[Actions 52575117641](https://github.com/auenkr/temporal-rs/actions/runs/52575117641) passed at a943acf3dba0d5ac8607e859654866ae469ec838. Candidate job 162677160384 produced artifact 18167842150 with SHA-256 440da1f72c0347a8c426bcc8895f8eddd507a2fc67699b2525518f1ced464838. Comparison job 162682625697 verified the [Go Frontend baseline](history-nexus-successor.md) from run 52573126785, commit a8f8b3c07393823aa02f3556f7f4c9cff79711eb, artifact 18165969226, SHA-256 1a80d8758e3243b0ec02f003a8aca7f753f90e8c6edb275a212c50e38e203697. Take bf47ee0ee after dd7b12f88 and skip the temporary trigger and restoration. No runtime or scenario code changed.

## Verified scope

The stable Rust Frontend received loopback **HTTP** callbacks. History sent outbound **HTTPS** requests. Go Matching and system Worker stayed fixed. Each pair checked original and replacement History executables and required the Frontend PID to stay constant.

| History | Original PID | Replacement PID | Rust Frontend PID |
| --- | --- | --- | --- |
| Go → Go | 25073 | 25166 | 24921 |
| Rust → Go | 25784 | 25861 | 25638 |
| Rust → Rust | 26246 | 26358 | 25638 |
| Go → Rust | 26731 | 26845 | 25638 |

The four successors delivered 12 fresh HTTPS starts and four HTTPS cancellations for operations started by their predecessors. Each inherited cancellation took one attempt. SQL versions moved 3 → 5 → 6 and transitions 2 → 4 → 5 through acknowledgment and completion. Other operations moved 3 → 4 and 2 → 3. All 24 HTTP completions were accepted once. All 96 wrong-namespace, malformed and duplicate requests were rejected without changing the operation snapshot. Sibling checks and cold Go readback passed. Each of the 16 wrong-IP and foreign-issuer controls recorded one ClientHello, zero HTTP requests and backoff. The certificate cleanup step passed.

## Reproduction

The manual history-nexus-successor-rust.yml workflow compares a fresh Rust Frontend run to [44 sanitized expected lines](../../evals/nexus/successor-go.txt). These are the ordered Nexus TLS control, successor HTTPS and HTTPS outcome lines from go.trace followed by rust.trace, excluding PIDs, timestamps and tokens. The comparison verified both producer role sets and both sets of lines exactly. The optional verify_archive input rechecks the pinned Go ZIP while retained. Default runs require only the committed fixture and the new candidate. The tested push enabled archive verification.

This covers server-authenticated outbound TLS on a disposable Linux runner. Inbound TLS, mutual TLS, remote forwarding, certificate rotation, exact error body equality and cancellation in flight at replacement remain outside the comparison.
