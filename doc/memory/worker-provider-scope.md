# Deployment and restore with one disposable Worker binary

Pick `31f88466f` on consolidated Worker `4d8484fce`. Keep both workflow
edits with the restore fixture because its mock is now private. Adapt the
deployment workflow push selector to the receiving branch if needed.

Unconditional restore injection supplied a provider without a global worker
for deployment-only startup. The fixture now returns None for batch only,
Some(Mock) for global only and an error for ambiguous or empty selection.
Production build still passes None. The original provider, namespace and
queue guards remain in force. The production service can still support
distinct batch and global namespaces, outside this single-mode fixture.

[Actions 52354769273](https://github.com/auenkr/temporal-rs/actions/runs/52354769273)
passed at `31f88466f8166f916e8de26403b388990c9e8da0`, job 161931263766,
artifact 18073819142. Both fixture modules were injected only on Actions.
The Worker SHA-256 matched between scenarios with separate PostgreSQL
databases and pinned Go peers at `6f1263af4e13f70502187053004d4680d582e043`.

- Deployment with no global namespace passed four startup probes, 13 reads,
  four expected controller failures and 21 excluded histories with zero
  pollers. Worker PIDs were 37412 and 37584.
- Restore with no batch namespace passed success, early refresh failure
  and late completion failure before and after restart. Worker PIDs were
  38042 and 38179. Restore output is under restore/ in the artifact.
- Ten component and global tests, formatting and Worker Clippy passed.

These are sequential isolated launches, with restarts between workflows.
No simultaneous provider dispatch, live side effects or in-flight recovery
were tested.
