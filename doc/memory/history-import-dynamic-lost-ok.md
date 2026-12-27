# Live discovery after a lost import success

The static ambiguous case seeded 7334 and followed ownership hints. Both prior live discovery windows killed 7234 during an uncommitted insert. Neither tested discovery after a visible commit with its reply withheld.

`DISCOVER_IMPORT=true AMBIGUOUS_IMPORT=true` uses the original Go client and Ringpop resolver with the default retry policy. Require owner OK and SQL `1|4` before losing the reply, two direct Unavailable results, a higher shard range and discovery of only 7334. Compare all four raw batches and nodes `[1 3 4 5]` on the cold survivor before replay and again after History and Frontend return duplicate AlreadyExists. Check the original token, execution version and hashes, current pointer and physical history throughout. Unavailable alone does not distinguish this commit from rollback.

Actions 52156338827 passed at 3d251941082540aea52c885a4d678caec84a2439 (base 11929bd3c).

| Owner → survivor | Job |
| --- | --- |
| Go → Go | 161278793517 |
| Go → Rust | 161278793830 |
| Rust → Go | 161278793366 |
| Rust → Rust | 161278793666 |

Every job logged the live discovery cold read before replay at line 450 and the single commit after replay at line 474, both with exact nodes `[1 3 4 5]`. This verifies a withheld successful final import response in the fixture, not arbitrary transport failures or a Rust caller. No production policy changes.

## Concurrent duplicate replay

Actions 52159485303 passed at 771728074f3aa9039c5acad821b659964d97f3aa (base e68e67d4d). Each job logged `concurrent lost OK replay History=AlreadyExists Frontend=AlreadyExists unchanged nodes [1 3 4 5]` at line 500.

| Owner → survivor | Job |
| --- | --- |
| Go → Go | 161288806348 |
| Go → Rust | 161288806308 |
| Rust → Go | 161288806090 |
| Rust → Rust | 161288806382 |

The verified postcommit case replayed sequentially; earlier concurrent clients raced to publish an uncommitted import. The new check runs in the existing live lost-response window before the sequential controls. It holds both client calls in their outbound payload callbacks until one History and one Frontend payload are observed with neither result delivered. This proves overlapping client calls, not simultaneous SQL execution. Require nil responses and the exact duplicate AlreadyExists message on both paths, one direct survivor call, unchanged durable snapshot and all four original raw batches before proceeding to sequential replays.
