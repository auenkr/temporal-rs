# Ensure retries with Rust History

[Actions 52512922945](https://github.com/auenkr/temporal-rs/actions/runs/52512922945)
passed at `294b58f7540f42a07f1a9f403cfea19e743a1013` over `c14cf7823`.
[Artifact 18142067067](https://github.com/auenkr/temporal-rs/actions/runs/52512922945/artifacts/18142067067)
retains the baseline, new traces, service logs and visibility snapshots.
Only the workflow and evaluation driver changed. No runtime fix was needed
over the existing [heartbeat checkpoint](worker-ensure-heartbeat.md).

The runner verified the successful [Go History baseline](worker-ensure-live.md)
at `841d9cf944644edc40d6dfe676be1df80145e737` and compared its two
retained traces before reusing them. No Go History trials were repeated.
The live process check verified Rust History PID 32036, Go Matching 32020
and Go Frontend 32037. Go pin was `6f1263af4e13f70502187053004d4680d582e043`.

| History | Go activity Worker | Rust activity Worker |
|---|---|---|
| Go, retained run 52511507357 | 7 retry reads, NoProgress at 8 | 7 retry reads, NoProgress at 8 |
| Rust, run 52512922945 | 7 retry reads, NoProgress at 8 | 7 retry reads, NoProgress at 8 |

All four outcome traces were byte-identical. In each new case, Frontend
and the persisted ActivityInfo agreed on count 6, heartbeat time and
retryable ExecutionsStillExist for pending attempts 2 through 8. Heartbeat
times advanced strictly within each run. Worker identities and times were
checked separately from the cross-run comparison. Both histories linked
one schedule, final start and non-retryable failure. Pending state and
the SQL activity row cleared. The separate SELECT-only visibility fixture
remained unchanged.

Only the isolated eval namespace and count activity ran. No stock Worker
or deletion workflow was started. History replacement, Worker turnover,
Rust Matching and Rust Frontend remain outside this matrix. Repeating the
Rust comparison depends on availability of the retained baseline artifact.
