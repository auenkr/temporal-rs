# M2 producer compatibility for rejection replay

This audit describes the isolated P0 references below. On M2 at `702a446a5`, the named swap wrapper uses `workflow_dispatch` and has no push trigger. Dispatch still depends on default-branch availability. The same-revision evidence requirements apply unchanged.

Source audit only. `wip/m2-retry-twenty` at `666fac346` has the generic
`history-delete.yml` uploader, not either named producer. P0 `b308423c2`
supplies the strict producer and checker. M6 reference `84abe090c` includes
them but not the swap wrapper. Add `bad959ee2` only if the rejection fixture
is absent (see `history-rejection-p0.md`). The resulting reference has both
formats. Do not merge the reconstructed parent or duplicate those picks.

| Replay input | Producer and retained metadata | Required archive root |
| --- | --- | --- |
| Strict | `history-rpc-evidence.yml`, run `52189118720`, head `04467fbd5665f69ae740c43f29a7543a1bc8bb6a`, artifact `18008016384` named `history-rpc-evidence` | `evidence.json`, `methods.tsv` |
| Swap | `history-rejection-swap.yml`, run `52195104232`, head `7182decea6a1bf31b46eda49b8f5e2fdf479bd00`, artifact `18010820711` named `history_rejection_swap` | `go.trace`, `rust.trace` |

Portable replay `52197974649` job `161412878791` already verified these
distinct historical heads, paths, successful conclusions, run/artifact
bindings, names, retention at read time, root files and pinned Go gitlinks.
These are not a same-SHA integrated result. The run ID, workflow path, head,
conclusion, artifact ID, name and expiry come from Actions metadata, not
fields that the fixture must append to the traces.

The strict workflow and checker on the composed reference match `04467fbd5`.
The checker writes `revision`, `go`, `counts` and `methods`; evidence rows
carry `test`, `caller`, `code`, `message` and source IDs. Keep default and
legacy DLQ HANDOFF, SYNC and traced `all` PEERS. Pass the full candidate SHA
and three explicit successful input runs with discovery off. The checker
itself must run at that SHA, not just check out that SHA under `tested/`.

The wrapper and scenario match `7182decea`. The reusable workflow differs
only in unrelated partitioned lost-ack conditions. It uploads `results/*.trace`
and `results/*.json` under the scenario name for seven days. A direct run of
`history-delete.yml` is not equivalent: replay verifies the caller path.
An upload alone is insufficient since the upload step also runs on failure.

No missing producer field or format patch was found. Trigger availability
is separate: the swap wrapper is push-only on `t3/history-rejection-swap`
with path filters. A normal M2 push does not trigger it. Strict and replay
manual workflows were absent on `main` at `b11f702fd`; do not assume manual
dispatch is available. Without both successful named runs at the same SHA,
the explicit five-input replay is blocked. Do not mix historical IDs with a
new head, substitute a generic caller or change gates. No producers rerun.
