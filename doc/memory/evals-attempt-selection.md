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
