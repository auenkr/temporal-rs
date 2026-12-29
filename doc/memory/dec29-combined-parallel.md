# Parallel Go and Rust evaluation checkpoint

[Full CI on 0934954ff](https://github.com/auenkr/temporal-rs/actions/runs/52561455882) passed [checks](https://github.com/auenkr/temporal-rs/actions/runs/52561455882/job/162629592527), both builds, all eight PostgreSQL lanes and the [final comparison](https://github.com/auenkr/temporal-rs/actions/runs/52561455882/job/162644553543). The comparison checks scenario results, scenario sets and service assignments across the downloaded artifacts. All eight artifacts were nonempty and unexpired at inspection.

[Earlier CI on 97ede9a8c](https://github.com/auenkr/temporal-rs/actions/runs/52558722653) failed [Clippy](https://github.com/auenkr/temporal-rs/actions/runs/52558722653/job/162620083201) despite passing both builds and the [matrix](https://github.com/auenkr/temporal-rs/actions/runs/52558722653/job/162634787568). The only correction removed the redundant default update from a fully populated StartActivityExecutionResponse in standalone.rs. The workflow gates stayed unchanged.

| Artifact | Earlier ID | Corrected ID |
| --- | --- | --- |
| evals-baseline | 18161492276 | 18162971957 |
| evals-rust_frontend | 18162163033 | 18163397220 |
| evals-rust_history | 18163195499 | 18162053490 |
| evals-rust_matching | 18161778523 | 18163558149 |
| evals-rust_frontend_history | 18161887140 | 18163961703 |
| evals-rust_frontend_matching | 18163465482 | 18164225527 |
| evals-rust_history_matching | 18162926592 | 18161189623 |
| evals-rust_together | 18162262382 | 18161968381 |

This covers the configured service combinations and isolated Worker comparison. Production Worker activation remains guarded. Separate focused runs and subsequent scanner, restore, deployment, retry, failover and Nexus changes require their own evidence.
