# Return to a canceled standalone retry

The twenty-case failure fixture cancels after restart; `52178369790` does
likewise after timeout. Neither replaces History again after cancellation.
`0791a6f30` covers workflow activity, not standalone. This isolated caller
uses only failure-driven cancellation, with two initial × two middle owners.

Return to a fresh initial owner before the 80s retry is due. Check the same
closed run, time, reason, identity, outcome, previous failure and 2/2/1 stamps.
Compare CHASM rows across replacement before replay. Rebaseline rows after
each same-ID replay, not across replay. Reject stale failure and poll through
due +7s, including the duplicate timer at +2s. No physical deletion claim.

Actions `52192623064` passed 4/4 at `77427860b2ad68be585903fd99a2c21055cc1795`
with pinned Go `6f1263af4e13f70502187053004d4680d582e043` and Go peers.
Jobs: `161395681580`, `161395681919`, `161395682044`, `161395682077`.
Go → Go → Go, Go → Rust → Go, Rust → Go → Rust and Rust → Rust → Rust
all recovered the canceled run before eligibility. No retry reached the poller
through due +7s. This does not cover cancellation racing pickup or a second
replacement after timeout-driven cancellation.

M2: apply `77427860b` after `ad3e65170` or equivalent. Keep the caller
manual-only by removing the verification push trigger. Only `cancel_return`
selects the four cancellation jobs; retain the default cancel/exhaust matrix
and both timeout round-trip gates. No Rust change was needed.

M2 Actions 52377585645 stopped at harness compilation before eager comparison. The integrated restart helper scopes its owner locally. Both return traces read the explicit RETRY_RESTART matrix value directly. The manual callers already supply it for all four combinations.
