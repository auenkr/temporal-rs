# History progress snapshot, 28 December 2026

Go pin `6f1263af4e13f70502187053004d4680d582e043`. This is an evidence reconciliation, with no new runs. References below are commit-specific because these branches differ. M2 integration means the shared development line, with no claim about main.

## Method coverage

Reuse M2 `c62e1ffbc` doc/memory/history-rpc-windows/README.md and M6 `1fd31eed2` history-seven-supplemental.md. Pinned HistoryService has 78 unary methods and one stream. All 79 have Rust overrides on frozen `be268a7e4`. Its strict capture 52227056439 had 40 paired OK, one rejection-only and 38 unseen. The expanded probes on `7398d4ca8` used the identical Rust tree and Go pin with changed eval configuration. [52230438135](https://github.com/auenkr/temporal-rs/actions/runs/52230438135) recovered 30 successes and one rejection. This measures probe reach.

- **70/79 (88.6%)** matched OK signatures in the expanded strict windows. Payloads, every owner phase and uncommon options remain outside this count.
- **2/79** paired rejections only. Go lacks a registered InvokeStateMachineMethod target and the system CancelNexusOperation success path on this pin. CHASM cancellation is separate.
- **7/79** absent in strict capture. Earlier revision `04467fbd5` has separate successful probes for CompleteNexusOperation, CompleteNexusOperationChasm, ImportWorkflowExecution, ReapplyEvents, ReplicateEventsV2, ReplicateWorkflowState and StreamWorkflowReplicationMessages. See the six supplemental runs and attribution limits in M6's note. Thus 77 distinct methods have some positive evidence across suites. No claim of 77 strict successes or a fresh 79-method run on M2.

## Integrated and branch evidence

- Frozen CI 52222541464 passed. On the later M2 shared line, `866566f24` passed all four import owner pairs (52242188206) with explicit redirects, rollback and competing commits. Scheduler drain through `d4714555d` passed 52244912497 for successful and failed blockers with ordered targets. These are focused checks. M2 reuse tip `6939c5bdf` adds Describe and stale pickup changes beyond them. No verification credit here for that tip.
- Outside the 79, rechecking the 14 gaps identified in M2's frozen history-production-routing audit against `6939c5bdf` shows **6/14** now have concrete Activity handlers (Poll, Delete, Pause, Unpause, Reset, UpdateOptions). This is source coverage only. **8/14** still lack routes or implementations there. In temporal-server services/history.rs the absent services cover Worker.RecordHeartbeat and NamespaceReplication.TriggerNamespaceMutation. In temporal-history handler/standalone.rs TerminateActivityExecution is stubbed. Scheduler lacks UpdateSchedule and ListScheduleMatchingTimes. Nexus lacks Describe, Terminate and DeleteNexusOperation. This denominator is the original gap list, not the entire endpoint.
- Verified separately, reconcile before rewriting. Namespace mutation recovery `3d2f30b6f` records eight cases. Delayed displaced termination `ccc61c3f1` passed 52224916664. Completion pagination `79b1e936d` passed all four replacement directions (52229875229), including buffer loss and single durable completion. Versioned workflow and activity pickup passed 52241026599 and 52243838012. Ramp follow-up `91f8237af` passed four deterministic builds in 52245638995. M2 reuse still rejects enabled later completion pages and versioned activity polls in engine/workflow_task_completion.rs and engine/activity.rs.

## Production priorities and effort

1. Protect history across failover. At the shared base engine/replication.rs still guards former-owner reset/continuation, signal redrive, competing branches and partial batch overlap. Exercise valid Go histories separately from malformed inputs. Check poll conversion independently of native stream replay.
2. Close the eight endpoint gaps above after checking isolated picks, then verify their durable effects through Go callers. Reconcile pagination and versioning with concurrent changes. Versioned child starts and cross-queue continuation still have explicit guards.
3. Untested in the cited comparisons are automatic redirect under partition, competing wrong-build pollers, routing-cache expiry, traffic distribution and the complete combined swap matrix. A successful focused run cannot certify those properties.

Planning estimate for the named work only, assuming existing fixtures and picks remain usable, one experienced engineer and normal Actions availability. Allow 2–4 engineer-weeks for integration and retests, 4–8 for remaining endpoint and versioning cases, 5–12 for replication conflicts and recovery, and 2–4 for combined fault and swap verification. **13–28 engineer-weeks** total with low confidence. This excludes new Go pins, backend expansion, capacity qualification and newly discovered families of failures. No defensible percentage for total production readiness follows from RPC counts.
