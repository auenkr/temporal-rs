# Direct ReapplyEvents supplement

Actions `52187553767`, job `161379377902`, validated both existing archives on
`67a12a5fd79be1f0ed5e1c4b6daa7eec6d1a5629`. Output `18006627926`, SHA-256
`fc54f16c964ee304f07213e80c7f26a1d9d8cba6589b4006f165940bc2be0613`.
No producer rerun. Supplemental `targets` input:

```json
[{"family":"reapply","revision":"04467fbd5665f69ae740c43f29a7543a1bc8bb6a","run":"52182905125","go":"18005222855","rust":"18006415232"}]
```

The older combined replication report covers phase zero only. These direct
traces show NotFound, local-version OK, duplicate remote batch OK and warm
redelivery OK on each owner at 127.0.0.1:7234. Both lanes show signals
0/0/1/1 then 1/1/2/2, DB versions 2/2/3/3 then 3/3/4/4, zero requested IDs
and range 1 then 2. Only History changes PID. Warm redelivery adds nothing;
the same remote batch after cold takeover adds one more signal. Phase one
is always Go and is reported separately, never credited to Rust.

All 13 controls rejected missing evidence, broken sequence, wrong executable,
batch size, requested IDs, three signal-count errors including warm and cold
replay, version, range, unchanged owner PID, swapped artifact ID and wrong SHA.
Run, attempt, revision and digests are bound externally via Actions metadata;
the traces contain process arguments and RPC peers, not listener inodes or
embedded revisions. Event payload equality is asserted by the pinned producer,
not independently reconstructed here. No strict inventory changes.
