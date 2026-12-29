# Reconciled fork evidence after b7e67b45a

Only pick `a4aa94176` for the producer workflow and checker. The
`a4abb6df9` cases were already present. Its per-mode evidence loop was
missing. Keep the newer stale-third and superseded-finalize checks,
rollback variants, bounded routing and inline supplemental verification.
No Go fixture or Rust service changes were necessary.

[Retained audit 52450432815](https://github.com/auenkr/temporal-rs/actions/runs/52450432815/job/162254958013)
passed on `bc8967fdc`. The separate audit workflow at `7de91644d` plus
`bc8967fdc` pins successful attempt 1 of [producer 52445164917](https://github.com/auenkr/temporal-rs/actions/runs/52445164917)
at `b26db56d85032f2b7eb1dc16dd3e140d2e8a59f9`. Run 52450222223 stopped
on CLI color handling before validation. The fix permits escape sequences
in redirected log downloads.

Jobs 162237563900, 162237564091, 162237563633 and 162237564000 covered
Go to Go, Go to Rust, Rust to Go and Rust to Rust respectively. Each
passed all six retained test blocks and the same checker against their
individual reconstructed logs. Mixed and divergent required SQL 6|11|11,
nested and sibling 6|21|21, third-fork and stale-third 6|31|31. Each
required preserved rejections and exact cold nodes [1, 3, 4, 5]. The
third forks use the sibling middle marker. Only the sibling race has the
seven-node lease marker. Stale-third requires both the five-physical-branch
marker and unchanged replacement after AlreadyExists.

The audit rejected altered SQL rows, duplicated node markers, omitted
middle reads and a missing superseded-finalize marker. The retained parser
uses the pinned producer's first six test blocks in order to exclude grep
echoes. Future producer runs read named files directly. This is a retained
evidence check, with no new service run or strict common-revision claim.
