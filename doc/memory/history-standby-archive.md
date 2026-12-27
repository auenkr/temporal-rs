# Supplemental standby archive replay

The frozen `04467fbd5` import workflow checks completion, not explicit
standby ownership. Its original archives lack the new test tee. Separate
producer `51c875ede` (run 52186084166) checks the live listener and
executable but its workflow grep only needs one matching peer prefix.
Do not credit either the frozen run or strict inventory with this replay.

[Actions replay 52188147501](https://github.com/auenkr/temporal-rs/actions/runs/52188147501)
at `185ebbe67` passed on 2026-12-27 without launching services. The
standalone `evals/scripts/history-standby-archive.py` checked both ZIP
SHA-256 digests before reading one `import.log` each: Go `18006567999`
(PID 32677), Rust `18007421206` (PID 32451). Each required five matching
successes at `127.0.0.1:8234` with the pinned owner, PID and executable
path, then the retained-events marker and successful test completion.

After digest verification, in-memory edits independently changed the peer,
one PID, all PIDs, executable, owner, delivery count, state marker and
completion. Both originals passed and all 16 mutations were rejected.
This verifies recorded fields, not a fresh socket or `/proc` observation:
the producer emits them after live checks. The archives have three-day
retention, and these expectations are specific to that producer run.
