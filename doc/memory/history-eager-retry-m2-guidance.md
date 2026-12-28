# M2: workflow eager retry takeover integration

Source audit: `main` at `b11f702fd` and the consolidated eager base
`3bcc86d44` lacked the owner fixture. The latter already includes the
runtime on `c026d6b94`; do not add `ff79cb84c`'s runtime chain again.
The lost-response selectors at `0ccac062d` and mixed grants at `aeaf403f7`
do not stand in for these checks.

* With no owner fixture on the consolidated eager base, pick `bb7d0e35e`
  once. It contains the original three owner selectors, Rust restart opt-in,
  both retry windows and their evidence notes. No runtime changes.
* With the original owner matrix already present, skip the consolidated pick.
  Add only missing pairs in order: `6e8859e02` / `e9a2c6b90` (Rust restart),
  `8cef2ab5f` / `33ea9a459` (backoff), `f58e49be3` / `d5dd5e30f` (started).
  If both retry gates are present, no further evaluation pick is needed.

Applying `3818417db` directly to `3bcc86d44` conflicted in `history-delete.yml`
immediately before the timeout check. The consolidated resolution retains
`history_eager_takeover` (renewed attempt one), then the owner marker step,
then `history_eager_timeouts`. Preserve all three and the separate CLI
selectors. Neither double replacement is in the Rust-only restart allowlist.

On the source branch, the owner fixture and its three wrappers match `d5dd5e30f` byte for byte.
Backoff run `52183116162` (artifact `18006216914`) recovered a scheduled
retry before its due time. Started run `52185763118` (artifact `18007306081`)
recovered an already issued retry token. Each passed Go→Go→Go, Rust→Go→Rust
and Go→Rust→Go with one terminal completion and stale/duplicate NotFound.
Those runs tested the retry windows separately.

## Reconciled verification

Actions `52187612304` passed all four jobs at `2c3221037f4629dc91d4372d01a2f626279446ea`.
Only the matrix wrapper was added to `c185c9530`; it invoked the reconciled
reusable workflow unchanged for each selector.

| Selector | Result | Job | Artifact |
| --- | --- | --- | --- |
| `history_eager_takeover` | Passed | `161379563567` | `18008060392` |
| `history_eager_retry_started` | Passed | `161379563891` | `18007601312` |
| `history_eager_retry_backoff` | Passed | `161379563958` | `18007273104` |
| `history_eager_timeouts` | Passed | `161379563959` | `18006764518` |

This verifies both retry windows alongside the preserved attempt-one
heartbeat renewal and terminal Heartbeat/StartToClose timeout gates on one
revision. It does not rerun the Rust-only restart or mixed-grant suites.
After `bb7d0e35e` and `c185c9530`, pick `2c3221037` for the reusable matrix
caller and this note for evidence. Do not stack the individual fixture picks.

On `wip/m2-seven-routes`, the individual fixtures are already integrated.
The owner fixture and both retry wrappers match the tested revision. The
owner caller and four-job matrix use manual dispatch without source-branch
push triggers. Run `52187612304` covers the source revision only.
