# Repeated Worker turnover with Rust History

[Rust History run 52467178933](https://github.com/auenkr/temporal-rs/actions/runs/52467178933)
passed all six cases at `eb2338b7541f170ca3322ad04d2f2b99bbceace4`.
The [Go History baseline](global-worker-lease-turnover.md) came from
[52463022575](https://github.com/auenkr/temporal-rs/actions/runs/52463022575)
without another dispatch. The evaluator and Rust code were identical.
All six new jobs verified the Rust History executable and service arguments.
Frontend and Matching remained on Go `6f1263af4e13f70502187053004d4680d582e043`.
Select `peers=turnover` and `turnover_history=rust` to reproduce the new cases.

Each cell gives the observed delay in milliseconds after the persisted
deadline for three killed Workers followed by one gracefully stopped Worker.
Values are rounded. Poll timing and runner scheduling affect these samples.
They support the 30-second expiry check, not a performance ranking.

| Worker sequence | Go History | Rust History | Rust run artifact |
|---|---|---|---|
| Go → Go → Go → Go | 1012, 63, 986, 38 | 409, 122, 403, 31 | 18124026041 |
| Rust → Rust → Rust → Rust | 207, 82, 147, 48 | 116, 975, 48, 34 | 18121799344 |
| Go → Rust → Go → Rust | 119, 487, 353, 44 | 260, 1010, 109, 28 | 18123706346 |
| Rust → Go → Rust → Go | 651, 603, 215, 50 | 550, 510, 224, 40 | 18124026098 |
| Go overlay → Rust → Go overlay → Rust | 295, 348, 465, 33 | 607, 251, 390, 51 | 18123612902 |
| Rust → Go overlay → Rust → Go overlay | 508, 125, 149, 43 | 202, 178, 104, 44 | 18123925684 |

Each History implementation passed 48 persisted renewals across 24 Worker
generations. Each generation kept three distinct instance keys and a stable
group during both 55–65 second renewals. Replacements used fresh groups,
runs and keys. SIGKILL preserved Running snapshots and graceful stop produced
ShuttingDown snapshots. All 24 roots per implementation expired in place
with no remaining logical timers. At the final check all 72 keys per run
were absent from ListWorkers and DescribeWorker returned NotFound.

Stock cross-language cases alternate namespaces. Only the CI Go Worker
overlay shares the guarded evals-global-crash namespace with Rust. History
stayed up throughout. This covers Worker replacement with each History
implementation separately and makes no claim about live History swaps,
Rust Matching eviction or production system namespace takeover.
