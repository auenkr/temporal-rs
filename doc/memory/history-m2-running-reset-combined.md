# Combined running reset verification and M2 handoff

[Actions run 52302969485](https://github.com/auenkr/temporal-rs/actions/runs/52302969485)
passed all 60 jobs at `aee96ade8cd091918245a18c55527f04a42fd34f`.
The tested change was `98b8b3011` on `e0b262cf6` plus a temporary caller.
Each scenario covered Go→Go, Go→Rust, Rust→Go and Rust→Rust.

| Group | Passed | Checks |
| --- | --- | --- |
| Running reset | 40/40 | Retain and clear on failure, completion, cancellation, StartToClose and renewed Heartbeat |
| Termination | 8/8 | Root transitions 3→4 and 6→7, unchanged payloads and children, stable rows after replay |
| Retryable heartbeat | 12/12 | Two-attempt retain and clear, ordinary exhaustion with prior timeout cause |

## Picks for d91eb349f

1. `c342e99af` contains Rust and focused unit tests. It uses the root helper
   already introduced by `4512f9a28` for pending reset and termination replay.
   It preserves canceled replay, pre-pickup LastAttempt handling, deadline
   cleanup, read-only retry dispatch, worker stamps and passive timer logic.
2. `863db9111` adds the two Go fixture files and reusable workflow changes.
   The only textual conflict was adjacent inputs. Keep retry_success and
   retry_failure alongside running_reset, terminate_pending_reset and
   retryable_reset_heartbeat. Their existing outcome checks remain enabled.

These picks replace the earlier combined delta and its individual source
commits. Omit the temporary caller. The handoff on `d91eb349f` was compared
by source only. The 60 jobs cover the earlier SHA and do not establish
passive promotion, non-eager takeover or behavior on the later M2 tree.
