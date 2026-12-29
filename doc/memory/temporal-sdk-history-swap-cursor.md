# Open SDK cursor during History replacement

On `f082af208` take `299b331b3` and the manual-only cleanup together.
[Actions 52478463017](https://github.com/auenkr/temporal-rs/actions/runs/52478463017/job/162346859840)
passed at `299b331b37b4174b44101bfa96e5c072b8ecfea4` via the temporary
branch trigger. [Artifact 18127102875](https://github.com/auenkr/temporal-rs/actions/runs/52478463017/artifacts/18127102875)
has digest `sha256:8b204155c066b95dc28c6830da08ade13da9fe8893714420e905695908d9f1b7`.
Use CANARY_OPEN_CURSOR=true and CANARY_SWAP_HISTORY=true for retained checks.

The official Go SDK v1.51.0 application ran first against pinned Go
`6f1263af4e13f70502187053004d4680d582e043`. A fresh PostgreSQL pair then
served the entire transfer arm. Go Frontend PID 24996, Matching 24977
and Worker 24997 stayed fixed. Each replacement waited for the previous
History process to exit and leave membership before reusing its address.

| After page | Append committed by | Replacement | Settled events | Resumed event |
| --- | --- | --- | ---: | ---: |
| 2 | Go 24995 | Rust 25827 | 332 | 57 |
| 5 | Rust 25827 | Go 25946 | 336 | 142 |

Both arms started at 328 settled events. Each cursor survived the append
and replacement unchanged. At requested size 17 both traversals returned
12 identical page lengths. The last page covered 312–336, including the
eight appended events once each. The finish signal followed exhaustion.
Run `01a2c0de-cbf1-7a0d-bda5-94a95ab711f6` continued as new to
`a666b111-0dc6-4bff-a10e-64f16afd603e`.

All 361 predecessor event positions, types, event references, signal
names and inputs, timer and activity IDs and attempts matched the Go
control. Within each arm the checker verified full open prefixes against
the final SDK history. Read-only PostgreSQL reconciliation matched every
persisted event across 18 histories, 18 executions, 12 current rows and
18 visibility rows. All 54 public and 30 SQL mutation controls passed.

This covers graceful replacement with settled writes. Go History served
the final page. Abrupt loss, writes racing shutdown, long polling and
growth beyond a gap fetch remain outside scope. Existing Frontend modes
remain available and were not rerun.
