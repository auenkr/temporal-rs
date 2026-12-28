# Workflow eager takeover integration

The integration branch already had the three individual scenarios and the
eager runtime. Its scenario source matches `1d8e7b7fb`. Manual dispatch of
`history-eager-owner.yml` runs the three selectors in separate jobs with
isolated PostgreSQL services and distinct artifacts. The individual heartbeat
workflows remain available for targeted checks. Standalone takeover, mixed
grants and lost replies have separate selectors.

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

This run measured the fixture on `ff79cb84c`. The integrated M2 revision has separate provenance.
