# Queued batch execution across Worker and History replacements

The eight `production-matrix.sh isolated-worker` controls vary Frontend, History and Matching. Each uses a fixed History implementation and replaces the Rust Worker with another Rust process. `TestWorkerCLI` also fixes History and interrupts the Rust candidate during a paginated batch. Keep those controls. The additional `worker_history_executor` selector exercises a different boundary on disposable Actions PostgreSQL with Go Frontend and Matching.

`TestWorkerHistoryExecutor` starts one of four Worker/History pairs, signals an unpolled target through a query batch, stops the system Worker and submits a second job. It rereads the target before and after changing History while Worker remains offline. It starts the opposite Worker on the same namespace and storage, then checks ordered phase payloads and exactly two signals. No SDK worker polls the target or the batch queue.

Each phase checks service role arguments and executable inodes through `/proc`. Frontend and Matching retain their original PIDs. History and Worker must each change PID. All batch workflow starts and the single first-attempt activity start must match the expected namespace identity. Rust embeds its PID. Go uses the hostname, so Go attribution additionally relies on exclusive process ownership and the offline observation. The wire checker verifies request linkage and one success with zero failures. This covers a dedicated namespace with queued work. It does not establish global queue ownership, in-flight activity migration or concurrent polling.

## Actions evidence

Run `52219706244` passed 4/4 on `28e5b26885f3deae545011fb9e300285318997cf` from `b11f702fd` with Go `6f1263af4e13f70502187053004d4680d582e043`. Each of eight jobs submitted to the batch service recorded two workflow starts and one activity start. All four targets went from one to two ordered signals. The initial workflow attempt `52219619236` failed before testing because Docker parsed the PostgreSQL health command incorrectly. Pick `d8dbf33c7` and `28e5b2688` together. The branch push filter is specific to the evidence branch. Use manual dispatch on integration.

| Worker / History before → after | Actions job | Artifact | Rust Worker PID |
| --- | --- | --- | --- |
| Go / Go → Rust / Rust | 161482504278 | 18020740198 | 27411 |
| Go / Rust → Rust / Go | 161482503962 | 18019387749 | 27141 |
| Rust / Go → Go / Rust | 161482504311 | 18019942453 | 26979 |
| Rust / Rust → Go / Go | 161482504229 | 18020580862 | 28548 |
