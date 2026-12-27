# Standalone retry return after pickup

Unlike `52185486902` (both swaps during backoff) and `d5dd5e30f` (workflow
activity), replace History during standalone backoff, poll attempt two and
then replace History again. Use 40s attempt windows and 40s retry delay.
Both timeout kinds carry an actual checkpoint. Require stored 2/2/2 stamps
and original dispatch time while down, unchanged CHASM rows, original start,
checkpoint and prior timeout on the returning owner before expiry. Reject
the first completion during backoff and again while attempt two is running.
Require maximum-attempt timeout with full cause chain, rejection of terminal
completion and five seconds without extra delivery. Verification pending.
