# Cold replay after interrupted history and mutable-state writes

On `56c947633` take `3fc4fa9ed`, `ccfd5c385` and the manual cleanup
together. For retained public checks add CANARY_VERIFY_COLD=true to
the split append flags. CANARY_COLD_READ applies only to the two reader
launcher invocations. No new namespace, workflow start or worker poll
is needed for replay.

The [initial run](https://github.com/auenkr/temporal-rs/actions/runs/52503166233/job/162429957870)
at `3fc4fa9ed` returned the correct events and replayed both histories.
At size one Rust returned empty intermediate pages 200 and 204 while
Go skipped the superseded rows. The initial checker allowed those two
empty reads. Go uses ReadFullPageEvents in the public history path.
Rust now uses the equivalent existing read_full_page_events helper
to read through filtered rows. The final checker rejects empty intermediate
pages and compares the entire vector of page lengths for each size.

[Actions 52505142754](https://github.com/auenkr/temporal-rs/actions/runs/52505142754/job/162436727431)
passed at `ccfd5c38571269109856cc7975bb8920325c0420` via the temporary
branch trigger. [Artifact 18137358631](https://github.com/auenkr/temporal-rs/actions/runs/52505142754/artifacts/18137358631)
has digest `sha256:9f548ce99930ca969237956546c3becabd60c4717deaba2f5f09ba135d3bad73`.

After retry and closure the launcher stopped the original cluster.
Fresh all-Go then all-Rust clusters and separate SDK processes used
the same PostgreSQL databases. All service PIDs changed. Public reads
at sizes 1, 3 and 17 took 220, 74 and 14 pages respectively on both
implementations. Sizes 1 and 17 ended with an empty terminal response.
Every page sequence and fresh iterator matched all 361 original events
for `01a2c172-e941-75bf-b8ac-38ed136ebbe4`. Both official SDK replays
succeeded and the successor returned `canary-01/attempt-2/child/continued`.

| Node | Superseded transaction | Selected transaction | Next batch predecessor |
| --- | ---: | ---: | ---: |
| 329 | 1049446 | 2097154 | 2097154 |
| 333 | 2097165 | 3145730 | 3145730 |

SQL reports agreed before restart and after each reader stopped. Each
older batch remained byte-identical to the interrupted write and differed
from the selected batch. The selected events matched the public ledger.
All 82 public controls passed, including 12 changed-event checks. Each
split SQL check passed 15 ordinary and six transaction controls.
PostgreSQL itself stayed running. This does not establish cleanup timing,
database restart behavior or multi-branch recovery.
