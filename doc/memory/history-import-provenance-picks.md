# M2 import recovery and native stream provenance — ordered picks

For the audited `wip/m2-retry-twenty` base `666fac346a32952c7aa26e4553443c2d8d32107a`
with no shared isolated validator, M2 can take these two commits in order
from `t3/history-import-provenance-picks` (not a branch merge):

1. `9566494f46b2e6209734501a60e7f8a52bec2ba0` — native producer only.
   Skip if `04467fbd5`, equivalent provenance or later M7 receiver support
   is already present. Do not stack `7dd7fc3ff` or replace namespace-smoke.
2. `ca61c1bfad6f78228d156fcfa6b8e601fe9c3051` — import recovery workflows,
   overlay, proofs and reconciled supplemental validator. Replaces the
   individual import picks through `2f6648f9c` and shared validator picks
   through `ee011e2ea` including `e541ab94c`. Do not apply those again.
   If already partially integrated, compare paths instead of adding the
   entire stack. Neither pick modifies Rust, the Go pin or strict checker.

The producer workflows are disjoint. Git comparisons found four native
paths identical to `04467fbd5`, five import-specific paths identical to
`2f6648f9c`, and `history-isolated-evidence.yml` identical to `ee011e2ea`.
Two conflicts in `history-isolated-evidence.py` required keeping the exact
skipped `native / bootstrap-pair` filter alongside import verifier handling,
and both import digest checks and `stream_origin` provenance validation.
The same-run exception is restricted to the matching import verifier;
retained runs require success. M7 receiver/post-ack/takeover producer
extensions are separate, not rolled back or bundled here.

Source reconciliation only. No integration writes or CI dispatch. Earlier
evidence remains revision-specific: `52189393741` integrated import,
`52192743235` successor commit, `52194270465` commit-only loss,
`52182898960` native producer and `52189971288` retained stream validation.
None establishes an execution pass on this combined tree.
