# Namespace peer integration on M2

On `a1f7b1eda7b3720af868e84385378f3fe60832d6`, pick `3ea694709520f91473eb688c161e9fc01f5d1dee` and this note. Skip the temporary CI matrix and its retirement. This single integration commit contains the net peer changes through `2934c4004`. Do not also pick the earlier fan-out, multi-peer, cold or dual branches.

M2 already registered the service, supplied metadata and replication clients, and handled local tasks. The handler still rejected nonempty peer lists. The pick adds per-peer state, outbound Admin delivery, generation checks and durable pure backoff timers with the older Rust timer reader. It retains the worker-group timer arm, standalone dispatch changes, scheduler callback handling and other replication fixtures from M2.

[Actions 52351973951](https://github.com/auenkr/temporal-rs/actions/runs/52351973951) passed at `2b4071fbcca16eda9f3b457b5553ff1bf0b60a7c`. Only the temporary workflow matrix differs from the integration commit. Each job used disposable loopback clusters and two pinned Go receivers.

| Source takeover | Lost creation replies | Job | Artifact |
| --- | --- | --- | --- |
| Go to Rust | standby | 161921673061 | 18073852770 |
| Go to Rust | both | 161921673017 | 18075465881 |
| Rust to Go | standby | 161921672608 | 18074776207 |
| Rust to Go | both | 161921673082 | 18074881257 |

Each source crash left one physical timer and the expected one or two peer backoffs. The successor retried only unresolved peers with unchanged business and run IDs. Each retry returned Duplicate. All four jobs passed shadow match and mismatch, creation, update, stale delivery, replay and exact committed write counts on three databases. They also passed the History and server formatting check.

Scope excludes Rust receivers, identical deadlines, retry exhaustion, and failures before source backoff persistence. No other M2 route was evaluated here.
