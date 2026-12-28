# Standalone retry return after pickup

Unlike `52185486902` (both swaps during backoff) and `d5dd5e30f` (workflow
activity), replace History during standalone backoff, poll attempt two and
then replace History again. Use 40s attempt windows and 40s retry delay.
Both timeout kinds carry an actual checkpoint. Require stored 2/2/2 stamps
and original dispatch time while down, unchanged CHASM rows, original start,
checkpoint and prior timeout on the returning owner before expiry. Reject
the first completion during backoff and again while attempt two is running.
Require maximum-attempt timeout with full cause chain, rejection of terminal
completion and five seconds without extra delivery.

Actions `52187515014` passed 4/4 at `839121a6b60ad41794e7bf8083033654ec274eed`
with Go peers pinned to `6f1263af4e13f70502187053004d4680d582e043`.

| History owners | Heartbeat job | StartToClose job |
| --- | --- | --- |
| Rust → Go → Rust | `161379254402` | `161379254810` |
| Go → Rust → Go | `161379254732` | `161379254766` |

All four returning owners observed the started retry before its deadline.
The original token returned NotFound while attempt two was live, and the
second token returned NotFound after exhaustion. No Rust fix was needed.
This does not test successful completion or unbounded duplicate suppression.

M2: apply `839121a6b` after `cfa78cf45` or equivalent. Keep the manual caller
without its verification push trigger. Preserve the single backoff takeover
marker plus the distinct started-return marker; do not enable both round-trip
modes together. These four jobs are separate from `52185486902`.
