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
Actions verification pending. Remove the branch push trigger on integration.
