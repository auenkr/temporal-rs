# Full evaluation after Nexus dispatch correction

[Corrected run](https://github.com/auenkr/temporal-rs/actions/runs/52582556859) on `80e1864a95f11f33be05e44dfa5e90ef5de21126` passed all 13 jobs including [checks](https://github.com/auenkr/temporal-rs/actions/runs/52582556859/job/162705759933) and [artifact comparison](https://github.com/auenkr/temporal-rs/actions/runs/52582556859/job/162736742796). The patch grouped borrowed Matching, endpoint and HTTP dependencies at the dispatch call and applied the runner's formatting. The deadline calculation and caller inputs stayed unchanged.

Both predecessor runs failed formatting and Clippy despite passing their full evaluation matrices. The [scoped comparison](https://github.com/auenkr/temporal-rs/actions/runs/52578841989/job/162707518800) used `9500695cd`. The [main comparison](https://github.com/auenkr/temporal-rs/actions/runs/52579762138/job/162715712476) used `b4d3a0548`. Each column lists the eight nonempty artifacts verified for that run.

| Artifact | Scoped | Main | Corrected |
| --- | --- | --- | --- |
| evals-baseline | 18169758955 | 18172041187 | 18173942135 |
| evals-rust_frontend | 18170941748 | 18172496060 | 18174225692 |
| evals-rust_history | 18171277387 | 18172941950 | 18174581429 |
| evals-rust_matching | 18171790511 | 18171581772 | 18174332836 |
| evals-rust_frontend_history | 18169609032 | 18171503023 | 18174935742 |
| evals-rust_frontend_matching | 18168894875 | 18170702972 | 18173412171 |
| evals-rust_history_matching | 18171796340 | 18172168530 | 18173450903 |
| evals-rust_together | 18171596685 | 18173130391 | 18173894871 |

These results apply to the configured matrix and isolated Worker comparison. Later schedule, batch, restore, deployment and replication changes require their own checks.
