# Per-host Worker checkpoint

The proof revision is `4c4ff3482bfc76166d2879d975bc6425196a78fc`. It adds opt-in [per-host placement](worker-host-integration.md) and [hostname identity](worker-global-host-identity.md) over `e3132821b`. Parent-close retains the membership address. Global pollers on one OS host can share an identity, so poller rows alone do not count processes.

[Full CI](https://github.com/auenkr/temporal-rs/actions/runs/52548649842) passed [checks](https://github.com/auenkr/temporal-rs/actions/runs/52548649842/job/162584891536) and the [PostgreSQL evaluation](https://github.com/auenkr/temporal-rs/actions/runs/52548649842/job/162594837736). The single [evals artifact](https://github.com/auenkr/temporal-rs/actions/runs/52548649842/artifacts/18164165198) was 2,319,632 bytes. This workflow skipped Matching acceptance, Matching coverage and the timing audit.

## Separate Matching gates

[Matching acceptance](https://github.com/auenkr/temporal-rs/actions/runs/52549279506/job/162587067630) passed the all-Go versus Rust Matching comparison and the ten combined fixture jobs on the same revision. [Coverage](https://github.com/auenkr/temporal-rs/actions/runs/52553659196/job/162602276260) compared exact descriptor names across seven same-revision inputs. Go, Rust and paired each reported 44/44 with empty missing lists. The legacy unload distinction passed. This establishes method coverage in those traces. It does not cover every request shape, error, ordering or timing behavior.

The later combined registration, parent factory, fork and parallel CI changes are separate. These Matching results do not certify those revisions.
