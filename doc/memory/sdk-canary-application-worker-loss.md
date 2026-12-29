# Application SDK worker loss during a started activity

[Actions run 52469385146, job 162317096450](https://github.com/auenkr/temporal-rs/actions/runs/52469385146/job/162317096450)
passed at `1387ed94bc481be74760e28ecb0b10ef8220a23f`.
[Artifact 18122438473](https://github.com/auenkr/temporal-rs/actions/runs/52469385146/artifacts/18122438473)
is `temporal-sdk-app-loss`. Go server pin was
`6f1263af4e13f70502187053004d4680d582e043`.

The same official Go SDK v1.51.0 client drove all-Go and all-Rust
Frontend, History, Matching and system Worker configurations. Each arm
retained all four server PIDs, executable paths and implementations.
Only the application subprocess polling workflows and activities died.
The client, isolated PostgreSQL pair and server processes stayed up.

| Servers | Root | First PID reaped by SIGKILL | Attempt two PID |
|---|---|---:|---:|
| Go | canary-01 | 22528 | 22556 |
| Go | canary-02 | 22727 | 22757 |
| Go | canary-03 | 22873 | 22904 |
| Rust | canary-01 | 23230 | 23267 |
| Rust | canary-02 | 23378 | 23407 |
| Rust | canary-03 | 23520 | 23550 |

Each first callback wrote its workflow, run, activity, attempt and PID
and blocked. Public Describe required a single started Retry at attempt
one. The driver waited for kernel SIGKILL status before spawning the
new worker. Its callback, started event and completion identity agreed.
History linked the schedule, start and completion, with a 10-second
start-to-close timeout configured and StartToClose as the retry reason.
The decoded activity result was `<root>/attempt-2`, followed by child
completion and continuation to `<root>/attempt-2/child/continued`.

The two arms matched on query, results and ordered application events.
Each closed nine distinct runs. The 52 SDK rejection controls include
four per crash for wrong death signal, reused PID, wrong initial attempt
and wrong timeout type. Each arm's post-shutdown SQL checker verified
nine executions, six current pointers, nine decoded histories and nine
visibility rows, rejecting 15 mutations. See `application/` inside each
arm for process evidence and `sql-check.txt` for SQL results.

On `16a1eba83`, take `c481f1d2d` and these notes. Skip the one-run
trigger and cleanup `c770b9803`, which restored the manual-only tree.
Use the separate SDK application worker crash recovery workflow. Existing
modes leave CANARY_APP_LOSS unset. Sticky caching and eager activity
dispatch were disabled for this case. This checks server compatibility
with a Go SDK application, without mixed-role swaps, Rust SDK workers,
lost completion replies, pending SQL snapshots or simultaneous failures.
