# Combined gateway and PostgreSQL checks

Run 52618915769 tested 0f710e2da with only a disposable workflow added
at 5aaae324d. Job 162828086725 passed TestRustVisibilityCamelCursor on
postgres12 and postgres12_pgx. Job 162828087242 passed the Go, original
Rust and updated Rust timestamp comparison, two query timestamp tests,
three cursor tests and formatting. Artifacts were 18185533160 and
18184769247. The later store name change was outside this run.

Earlier full runs 52607663258 (efdb8d159) and 52611594179 (f1007bc50)
passed 13 jobs each including aggregates 162820592721 and 162828609990.
Each published eight nonempty evaluation artifacts. On 77fc0f226 the
aggregate 162821083808 passed but run 52603563873 failed Clippy on two
unneeded clones in the schedule test. The correction is in efdb8d159.
