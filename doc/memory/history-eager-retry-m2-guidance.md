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

The owner fixture and its three wrappers match `d5dd5e30f` byte for byte.
Backoff run `52183116162` (artifact `18006216914`) recovered a scheduled
retry before its due time. Started run `52185763118` (artifact `18007306081`)
recovered an already issued retry token. Each passed Go→Go→Go, Rust→Go→Rust
and Go→Rust→Go with one terminal completion and stale/duplicate NotFound.
These are separate runs, not verification of the reconciled tree. No new run.
