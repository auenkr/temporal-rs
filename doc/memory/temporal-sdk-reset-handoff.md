# Reset after graceful History replacement

**Temporal SDK reset after History replacement** is a separate
[manual workflow](../../.github/workflows/temporal-sdk-reset-handoff.yml).
Run it without inputs. It uses the [static reset](temporal-sdk-reset-signals.md)
application, the Go SDK v1.51.0 and server pin
`6f1263af4e13f70502187053004d4680d582e043`. Arm names describe
the starting stack. Frontend, Matching and system Worker remain Go.
The SDK client and application worker stay alive.

1. Query the running workflow, commit A and save the task completion at
   event 8. Commit B and observe task completion 12 and running visibility.
   Save the public history under `live/committed.json`. The SDK publishes
   its run ID and waits for the launcher to release it.
2. Check the executable paths and PIDs of all four services. Take a
   read-only SQL snapshot of the open execution, current pointer,
   history and visibility. Stop History gracefully, wait for its old
   membership to disappear, start the opposite implementation and repeat
   both checks. Require identical open proofs including branch ID, shard,
   next event ID 13 and deterministic history digest.
3. Query the same run after release. Compare `live/recovered.json` with
   the committed history and the original run's first 12 final events.
   Reset at the original event 8 without resending A or B. Send C by
   workflow ID only after the new run answers `ready/A/B`.
4. Reconcile the entire original and reset histories with the stored
   branches after shutdown. Require the open branch to be the original
   branch of the final tree. Check the new branch's ancestor and fork
   boundary, original reset link, new base link, current run, execution
   states, visibility and result. See `branches-ARM.txt`, `sql-ARM.txt`
   and `summary.txt` in the artifact. Replay public checks with
   `check-sdk-reset.py RESULTS --handoff` and the source server paths.

The two open reads are independent samples. They cannot prove continuous
visibility during the outage or atomicity between databases. This covers
a single graceful replacement before reset, with a signal-only open
top-level workflow. It leaves abrupt loss, in-flight reset interruption,
child and activity handling, repeated forks and multi-host routing open.

## Verification

[Actions 52516042085, job 162473382122](https://github.com/auenkr/temporal-rs/actions/runs/52516042085/job/162473382122)
passed at `4b5926c7c542198874e3ce0efddd8f87360ca1fb`.
[Artifact 18142522332](https://github.com/auenkr/temporal-rs/actions/runs/52516042085/artifacts/18142522332)
is `temporal-sdk-reset-handoff` with seven-day retention and digest
`sha256:096b17c7f082127d482453f48fe0a99ac36e6894d4afed7a6454999dcd09e4df`.
On 902d20460 take **c7a49e537** and this note. Skip the temporary
verification trigger. Preserve unrelated mode handlers when merging
the launcher. CANARY_RESET_HANDOFF applies only to gggg and grgg.

| History and PID | Original run and tree ID | Reset and current run |
|---|---|---|
| Go 24140 → Rust 24311 | 01a2c1b1-8a8e-73a3-9a23-f9a1671956f7 | 1685c06c-c32f-4a50-a8d1-3dcad7c926e4 |
| Rust 24495 → Go 24657 | 42c9c0f7-9334-4bc0-97f4-4c07f202c95d | 2fa2a04f-818c-49bc-812f-087c388d9af2 |

| Arm | Original branch before and after replacement | Reset branch |
|---|---|---|
| gggg | 01a2c1b1-8a8e-741f-a6ce-2ca18156c77b | 92c92aaa-ba89-48d0-a133-6d529939d278 |
| grgg | 3b15bcc7-83f9-4bd2-8204-c6d989cba3a4 | 55221ee4-10d1-43ad-a9f0-e917dd3a9090 |

All four open samples showed running visibility and next event 13.
Both originals terminated at 13. The new runs inherited events 1–7,
recorded reset failure at 8, reapplied B once at 9, received C at 13
and completed at 17 with `ready/A/B/C`. Each arm passed eight public
mutations, six handoff mutations, ten held SQL mutations, two stopped
SQL mutations and one SQL summary mutation. All 54 checks passed.
