# History import picks for M2

Source audit: `wip/m2-eager-takeover` at `8c47d4de2f56093d01d1a6ced94aa4934a8e2dfc` versus `t3/history-import-dynamic-concurrent-replay` at `085a550b0`. M2 already matches `dde761298` on the import workflow, fixture, Rust handler and import notes. Skip `9b997c5cf`, `25336cd77`, `dde761298` (M2 equivalents `be07ba46a`, `415d12c18`, `d0c3f8611`).

Missing range: `dde761298..085a550b0`, oldest first. Use the range **or** the rows below, not both. Each row includes its evidence notes last.

| Order | Scope | Picks in order |
| --- | --- | --- |
| 1 | Lost replies and Go record version | `5d870e550` `ceb725fc5` `166ccd2ca` |
| 2 | In-handler crash | `378cd7959` `b601dc86d` |
| 3 | Concurrent publication and Rust lease recheck | `f33043dae` `f7e1c24ea` `669db5572` |
| 4 | Second History peer, health probe and transfer | `602b6c391` `7ff23b7a4` `b8769a6f7` `d79274d96` |
| 5 | Bounded routing then default exhaustion | `dab82dce7` `4cbf6e742` `685928629` `9c6fdb0c7` |
| 6 | Static lost OK and routed raw reads | `92c833834` `d034da4d9` `bcdd773a3` |
| 7 | Ringpop overlay then live default policy | `28ea5fb7b` `dd9beead0` `cba30a77b` `11929bd3c` |
| 8 | Live lost OK then concurrent duplicate replay | `3d2519410` `e68e67d4d` `771728074` `085a550b0` |

No overlapping edits found on the nine changed paths. `f7e1c24ea` is the only missing Rust delta: recheck current ownership after acquiring the target lease. Keep M2’s `RecoverHistory` extraction in `cluster.go`; the range adds `import_peer.go` separately. The Go pin remains `6f1263af4e13f70502187053004d4680d582e043`. Keep the workflow and fixture together: the discovery constructor overlay and first `-mod=mod` invocation precede later windows. The final four-way result (52159485303) covers the source branch, not an integrated M2 build. No new suite dispatched.
