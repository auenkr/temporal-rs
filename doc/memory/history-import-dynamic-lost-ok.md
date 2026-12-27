# Live discovery after a lost import success

The static ambiguous case seeded 7334 and followed ownership hints. Both prior live discovery windows killed 7234 during an uncommitted insert. Neither tested discovery after a visible commit with its reply withheld.

`DISCOVER_IMPORT=true AMBIGUOUS_IMPORT=true` uses the original Go client and Ringpop resolver with the default retry policy. Require owner OK and SQL `1|4` before losing the reply, two direct Unavailable results, a higher shard range and discovery of only 7334. Compare all four raw batches and nodes `[1 3 4 5]` on the cold survivor before replay and again after History and Frontend return duplicate AlreadyExists. Check the original token, execution version and hashes, current pointer and physical history throughout. Unavailable alone does not distinguish this commit from rollback.

Four-direction Actions verification pending. No production policy changes or Rust caller coverage.
