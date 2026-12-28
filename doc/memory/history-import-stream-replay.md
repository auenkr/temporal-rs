# Shared supplemental validator: independent retained archives

[Actions 52196430946](https://github.com/auenkr/temporal-rs/actions/runs/52196430946)
passed both jobs on 2026-12-28 UTC. Workflow-only commit `c64750b023a0ff2a2759d6779f701e1a3f05abc1`
checked out validator `ca61c1bfad6f78228d156fcfa6b8e601fe9c3051` explicitly.
Both jobs logged script blob `786a908f6f080a140582b824daab5dff430b21b0`.
Each separately checked out its producer revision and pinned Go submodule.
Each report artifact contains `supplement.json` and `replay.log`.

## Import

Job `161407885497` accepted `ImportWorkflowExecution` and `ReplicateEventsV2`
from attempt 1 of `52189393741` at `3f9c19b592d04f2d5e8aa9cb4b4a4fc3b4b2edc9`.
The four matrix archives were `18009480514`, `18008067108`, `18008731906`
and `18008372205`. The external replay checked the completed verifier,
structured calls, digests and standby transcripts. All 12 controls failed
as intended: missing input, revision and both owners' peer, listener inode,
PID topology, executable and transcript PID mutations.
Report `18010652126`, Actions ZIP SHA-256
`9ebeeea75f3c4cd8fabcf2e660e4c2c6338d6884f0a7b671bd28a8811ef5f666`.

## Native stream

Job `161407885858` accepted `StreamWorkflowReplicationMessages` from
attempt 1 of `52182898960` at `04467fbd5665f69ae740c43f29a7543a1bc8bb6a`.
Pair `18005976782`, Go source `18005354175`, Rust source `18006490558`,
both with Go standby. All 48 negative controls were rejected: 12 archive
origin/digest mutations, 17 per lane covering capture, identity, owners,
replay, delivery and progress, plus completeness and revision.
Report `18010102569`, Actions ZIP SHA-256
`2706626f1f1ecdee876c151992dccb6c4bf9cbe202643b1be09badab1e98894d`.

This verifies the shared validator, not producer execution at its SHA.
No producer reruns, pooled coverage, strict changes or integration edits.
Keep the existing M2 picks; the replay workflow is not an integration pick.
