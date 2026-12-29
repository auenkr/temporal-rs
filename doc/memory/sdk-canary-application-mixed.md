# SDK application worker loss across mixed servers

[Actions run 52472788340, job 162328224615](https://github.com/auenkr/temporal-rs/actions/runs/52472788340/job/162328224615)
passed at `5c07e37eb0c9867572e73459e208c46bd89ae521`.
[Artifact 18124404732](https://github.com/auenkr/temporal-rs/actions/runs/52472788340/artifacts/18124404732)
is `temporal-sdk-app-mixed`. On `fc023c1f0` pick `feee93dfe` and these
notes. Omit the isolated trigger and its removal `dfb38c39f`. The
restored manual-only tree matches `feee93dfe`.

Select `mixed=true` in SDK application worker crash recovery. This
enables Go SDK v1.51.0 defaults. With mixed off, the original pair of
homogeneous configurations still uses the separate sdk_defaults flag.
For retained mixed report replay set `CANARY_APP_MIXED=true` and keep
`arms.txt`. The checkers independently enumerate all four-letter
combinations ending in g. Roles are Frontend, History, Matching and
system Worker in order, g for Go and r for Rust.

## Correctness

All eight configurations passed three rounds each. Every first application
worker was reaped with SIGKILL after a started attempt. A different PID
handled attempt two after StartToClose. The callback, history identity,
task links and result matched. The server processes stayed unchanged,
including the Go system Worker. Ordered application outcomes matched
gggg. The SDK checks covered 24 recoveries, 72 distinct closed runs and
208 rejection controls. The dispatch checks rejected 72 mutations.

Every arm's post-shutdown PostgreSQL check matched nine executions, six
current pointers, nine decoded histories and nine visibility rows.
Totals were 72 executions, 48 pointers, 72 histories, 72 visibility rows
and 120 SQL rejection controls. See `summary.txt`, `sql-summary.txt`
and each arm's `sql-check.txt`.

## Routing observations

The eight rows in `dispatch.txt` for gggg, ggrg, grgg, grrg, rggg, rgrg,
rrgg and rrrg each reported the same counts across three initial roots.
All three requested sticky routing and eager execution. Each arm had
three eager first deliveries and three polled retries, with six normal
and twelve sticky workflow task deliveries. See `dispatch.json` for
per-root evidence and `application/dispatch.jsonl` for response and
callback fingerprints.

The checker verifies delivery bindings without requiring these exact
counts. Public responses do not establish cache hits or internal routing.
This matrix keeps the system Worker on Go and the application on the
Go SDK. It does not cover live server swaps or SQL at the time of death.
