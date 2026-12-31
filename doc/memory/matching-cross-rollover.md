# Cross-language Matching takeover with pending V1 tasks

[Actions 52929848761](https://github.com/auenkr/temporal-rs/actions/runs/52929848761) passed on 5c1e9f17c70e92dfd06419f5135c8033536ae5e5 with pinned Go 6f1263af4e13f70502187053004d4680d582e043. Artifact restore-live 18317595316 contains the lifecycle logs.

Dispatch worker-restore-live.yml with path=matching-replace-paired, rollover=true and cross_rollover=true. The new flag defaults off and requires paired rollover. The original [rollover](matching-restore-rollover.md) restarted the same implementation after the second SIGKILL. The new mode switches it while retaining the successor's normal config and checking both executables.

| Owners in order | Pending writer PID → receiver PID | Distinct completions |
| --- | --- | --- |
| Go → Go → Rust | 23648 → 23913 | 64 |
| Go → Rust → Go | 28366 → 28631 | 64 |
| Rust → Go → Rust | 33274 → 33550 | 64 |
| Rust → Rust → Go | 38157 → 38394 | 64 |

All 64 inserts per arm were present above ack before the second kill and offline across root and partitions 1–3. Each poll consumed a unique expected run and workflow at started event 3. All completions succeeded. After 75 seconds of sampling, each 12-second follow-up poll yielded no extra task. All 16 partition observations ended at range 3 and ack 200000, covering the prior lease block. The initial acknowledged rows passed the existing cleanup gate.

No runtime difference surfaced. This checks sequential ownership and bounded worker-visible delivery on PostgreSQL. It does not establish behavior with overlapping owners or physical deletion of every fresh row.
