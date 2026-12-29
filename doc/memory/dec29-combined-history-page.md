# Combined forward History pagination validation

The candidate `wip/dec29-combined-history-page` pins `145cf76476de3fd521091c59344fe04162fa7b14` on `bffe90552`. The documentation branch is separate. Only one full CI dispatch was requested after checking the remote head and prior runs.

## What changed

Forward History reads now continue across superseded storage transactions until the public page is full or the cursor is exhausted. The engine change `d19bfb654` takes `80767b680` once. Skip equivalent changes in `7c41fcb58` and `ccfd5c385`. The four [focused regression cases](history-full-page.md) from `4b9b13812` are included as `6f843b14a`.

The manual SDK suite through `30e3daca9` adds six-page batch chains, reverse and split append boundaries and cold readers. Later reset, local activity, search, archive, reclaim and reverse/raw test branches remain separate. No production service defaults changed.

## Full CI result

[Run 52518447440](https://github.com/auenkr/temporal-rs/actions/runs/52518447440) passed on the pinned revision. GitHub listed one run for this SHA at completion.

- [Checks](https://github.com/auenkr/temporal-rs/actions/runs/52518447440/job/162481507356) passed. The test log explicitly reported success for skipping consecutive superseded pages, stopping with only superseded rows left, filling short reads without splitting batches, and returning the short tail after an exact limit.
- [PostgreSQL evaluations](https://github.com/auenkr/temporal-rs/actions/runs/52518447440/job/162488837865) passed the all-Go baseline, individual and combined service swaps, production and unported-service guards, and isolated Rust Worker comparisons against all eight Go Worker controls.
- [Artifact 18147244362](https://github.com/auenkr/temporal-rs/actions/runs/52518447440/artifacts/18147244362) has GitHub-reported digest `sha256:16c4a6e06b2f6e2c81a37d4773605fddef0f67262976b3ccccb495c668fb017b`.

Matching acceptance, Matching coverage and timing audit were skipped. The pagination regression tests use an in-memory shard store. The cold database comparison below is separate evidence.

## Independent source evidence

[Negative controls](https://github.com/auenkr/temporal-rs/actions/runs/52506946736/job/162442800127) reproduced three failures with the old single read. Exact-limit behavior passed with both implementations. [Retained SDK replay](https://github.com/auenkr/temporal-rs/actions/runs/52506982407/job/162442919518) rejected the original empty intermediate pages and accepted the corrected archive with 18 closed runs and 82 controls. See [cold SQL and page counts](temporal-sdk-split-cold.md). These runs predate combined CI. Full CI does not invoke the fourteen manual canary workflows.
