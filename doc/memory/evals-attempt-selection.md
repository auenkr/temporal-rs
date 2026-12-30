# Partial reruns of the service matrix

[SQL and retention integration](sql-retention-integration.md) exposed a
same-name collision on run 52757465333. The verifier downloaded the failed
baseline 18245006521 instead of passing retry 18244788917. The newer upload
had a smaller artifact ID. Neither ID order nor a same-name download
identifies the producing attempt.

Each lane uploads evals-<control>-attempt-<number>, even after a failure.
The upload step records the same number in its display name. The final
job reads the current attempt's paginated Jobs API with actions: read.
Carried jobs have the new run_attempt value but retain their original step
names. The single successful upload step of each successful lane identifies
the required artifact. This also catches an entirely missing newer artifact,
which sorting available directories alone cannot detect.

The verifier rejects conflicting newer directories and missing or ambiguous
producer records. It selects before reading result status, never combines
files across attempts and checks the commit against GITHUB_SHA. It retains
the matrix result, every required file, status, nonempty scenario list,
per-scenario status, Rust service identities and common sorted scenario
names. A missing or expired required artifact needs a fresh run of its lane.
Older artifacts are retained for diagnosis. Changes only apply to runs
started on a revision with the new upload and verification steps.

## Regression proof

Dispatch Evals attempt proof manually. Its first baseline deliberately
fails after writing a failed worker result. Rerun failed jobs once on that
run. This fixture uses synthetic JSON, the real artifact actions and the
same verifier as full CI. It does not start Temporal services.

[First attempt](https://github.com/auenkr/temporal-rs/actions/runs/52764013090/attempts/1)
at 1a12bed00 rejected the failed baseline. The branch-only push trigger
was replaced with manual dispatch after the proof.
[Attempt 2 verifier](https://github.com/auenkr/temporal-rs/actions/runs/52764013090/job/163312033208)
accepted baseline attempt 2 and seven attempt 1 lanes. It then made the
older baseline green in a disposable download and confirmed rejection of
a missing retry directory, missing worker file, failed report, failed
scenario, empty or changed scenario list, wrong service, wrong SHA, failed
job and failed matrix. A final fixture selected attempt 10 over a failed
attempt 2. No artifacts were modified on GitHub.

## Full combined verification

[CI 52764305725](https://github.com/auenkr/temporal-rs/actions/runs/52764305725)
passed on 107c1c9634bb6bc0e6f42f0f553f5dec88b1a95a above 74d5beb0d.
The CI API returned zero matching runs before one full=true dispatch.
Attempt 1 took 21m45s on 2026-12-30 from 13:54:56 to 14:16:41 UTC.
Twelve jobs passed. Only the affected selector was skipped by design.
[Verifier 163325257579](https://github.com/auenkr/temporal-rs/actions/runs/52764305725/job/163325257579)
selected eight distinct attempt-1 directories and checked all 23 reports
with 22 scenarios each across 16 service combinations. Both baseline
configurations passed ten queue_executors iterations. The earlier
persistence deadline did not recur. This verifies the combined candidate
with the SQL and retention changes, without changing the earlier run.

| Job | Job ID | Seconds | Artifact ID |
| --- | --- | ---: | --- |
| check | 163312702154 | 810 | none |
| Build Go | 163312702686 | 153 | 18245578783 |
| Build Rust | 163312702690 | 678 | 18247941225 |
| rust_matching | 163319182214 | 567 | 18248441703 |
| rust_frontend | 163319182263 | 540 | 18247634357 |
| rust_history_matching | 163319182280 | 539 | 18248700127 |
| rust_frontend_matching | 163319182291 | 607 | 18247039243 |
| rust_frontend_history | 163319182315 | 565 | 18248031571 |
| baseline | 163319182347 | 372 | 18248211782 |
| rust_history | 163319182460 | 528 | 18246788735 |
| rust_together | 163319182554 | 551 | 18248785585 |
| All combinations passed | 163325257579 | 11 | none |
