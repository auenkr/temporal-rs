# Direct ReapplyEvents with cold Rust History

Actions `52187830241` at `877818353007647aac8720347754509342bef77d`
ran only the missing successors on disposable PostgreSQL. Go pin
`6f1263af4e13f70502187053004d4680d582e043`. Both jobs passed first attempt.

| Owner | Job | History PID | Trace artifact |
| --- | --- | --- | --- |
| Go → Rust | 161380268117 | 23486 → 23633 | 18007097392 |
| Rust → Rust | 161380268996 | 23120 → 23308 | 18007586658 |

`history_direct_reapply` with `ACTIVE_REAPPLY_RESTART=true` and
`REAPPLY_SUCCESSOR=rust` replaces only active History. The workflow selects
this on `t3/history-direct-reapply-cold-rust`; other branches default to Go.
Each phase checks the active executable and direct peer 127.0.0.1:7234,
missing workflow NotFound, local-version no-op, duplicate remote batch and
single warm replay. Each call is followed by SQL and full history checks,
including event IDs, versions and signal attributes.

Both lanes observed signal counts 0/0/1/1 then 1/1/2/2 and record versions
2/2/3/3 then 3/3/4/4. Range advanced 1 → 2; requested IDs remained zero.
Rust retained the original signal and committed the same remote batch once
more after replacement, not once per duplicate. Warm replay added nothing.
This matches Go → Go and Rust → Go in retained `52182905125` at
`04467fbd5665f69ae740c43f29a7543a1bc8bb6a`; no runtime fix needed.
These are separate revisions, not strict pooled evidence. The earlier
Go-successor validator does not validate these Rust-successor artifacts.
