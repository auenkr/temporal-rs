# Workflow eager takeover integration

Use this combined pick **instead of** the individual fixture picks in the
three historical notes. Base `ff79cb84c` includes `3c0ec687a` and `ba01e8bbc`
above `c9290f8c8`. Equivalent workflow eager runtime is sufficient; M2
`c026d6b94` alone lacks it, while the mixed-grant candidate `3bcc86d44`
includes it. Do not reapply the runtime on that candidate. No mixed grant
overlay, same-task cancellation, lost reply or standalone takeover is needed.

The scenario source and selector registration are unchanged from `1d8e7b7fb`.
Preserve other registrations in `evals/cmd/evals/main.go`, particularly
`history_eager_peers`, `history_eager_lost` and standalone `history_eager_takeover`.
Add only the workflow activity verification step to `history-delete.yml`;
keep existing standalone gates and peer pin checks. The combined wrapper
calls the reusable workflow once per selector with distinct artifacts and
isolated PostgreSQL services. No separate per-selector trigger is necessary.

| Selector / artifact | Prior isolated run | Required outcome per direction |
| --- | --- | --- |
| `history_eager_owner` | `52175232180` | Original token completes once, duplicate NotFound, final backlog zero |
| `history_eager_heartbeat_cancel` | `52176737769` | Checkpoint, flags false/false/true, one cancellation, duplicate NotFound, final backlog zero |
| `history_eager_heartbeat_retry` | `52178190275` | Checkpoint on attempt two, heartbeat cause, stale and duplicate NotFound, one terminal completion |

Each selector requires Go→Go in `go.trace` and Rust→Go then Go→Rust in
`rust.trace`, with pinned Go peers. Isolated passes are not a combined
result. No Rust→Rust or strict PEERS coverage claim.

## Combined verification

Actions `52179871853` passed at `3818417dbe90c0c2d6dbc32810badc029222bb9d`
with pinned Go `6f1263af4e13f70502187053004d4680d582e043`. All nine markers
were confirmed: each row below passed Go→Go, Rust→Go and Go→Rust.

| Selector | Job | Artifact ID |
| --- | --- | --- |
| `history_eager_owner` | `161354503223` | `18003923566` |
| `history_eager_heartbeat_cancel` | `161354502980` | `18002974459` |
| `history_eager_heartbeat_retry` | `161354503240` | `18004503425` |

Pick `3818417db` once on the prerequisite runtime, followed by the evidence
note. Do not stack it on the individual selectors. The run tested this
fixture on `ff79cb84c`, not the merged M2 or mixed-grant tree.
