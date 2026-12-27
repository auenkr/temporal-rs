# Live History discovery during import takeover

Actions 52148546403 passed the complete History import matrix at 28ea5fb7b4b21644a37c55ec3e814a664877655a (base bcdd773a3). `DISCOVER_IMPORT=true` reuses the automatic in-flight finalization case, not a separate import implementation.

| Owner → survivor | Job | Winning caller | Recovery |
| --- | --- | --- | --- |
| Go → Go | 161253832608 | 1 | 8.946 s |
| Go → Rust | 161253832277 | 0 | 9.186 s |
| Rust → Go | 161253832572 | 0 | 7.868 s |
| Rust → Rust | 161253832511 | 1 | 7.537 s |

All four observed shard 2, range 1 → 2. Two independent pinned Go History clients shared one live production Ringpop resolver. With two History members both sent directly to 7234. The owner died during the open insert (zero replies, zero executions, four staged nodes). Both saw Unavailable and finished on 7334 without an application retry or a resolver swap. The same resolver then reported one member and owner 7334. One empty OK, one AlreadyExists (`duplicate task, completing it`), one durable execution/current row and unchanged cold nodes `[1 3 4 5]` after duplicate replay. No Rust change indicated.

The test overlay only exports the pinned private resolver constructor. The observer joins the cluster-specific ring via Go Frontend membership port 6933; this is a gossip bootstrap address, not a History routing seed. The test does not exercise database bootstrap of a full monitor, a Rust caller, or default-policy survival: it uses the existing 90-second caller budget and extended retry policy. Static cases remain separate controls for ownership hints, default exhaustion and lost acknowledgments. The first Actions test uses `-mod=mod` for the observer dependencies in the disposable checkout only.
