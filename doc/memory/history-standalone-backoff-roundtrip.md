# Standalone timeout backoff round trip

`52183116162` covered workflow activities. `52182771451` included one
standalone swap; `52158633472` restarted once after non-eager pickup.
This separate caller starts a standalone activity eagerly, records a checkpoint
for either timeout kind and replaces History twice within the same 80s backoff.
StartToClose measures from start, not heartbeat. Each replacement must see
the original deadline, scheduled attempt 2, timeout and checkpoint. Compare
CHASM rows per hop and end to end before due. Retain stamp-two delivery,
checkpoint inheritance, terminal failure chain, stale completion rejection
and bounded duplicate poll. No workflow, failover or exact latency claim.

Actions `52185486902` passed 4/4 at `cfa78cf459ff0d5943587a17fdcaa0e784f1093b`
with pinned Go `6f1263af4e13f70502187053004d4680d582e043` and Go peers.

| History owners | Heartbeat job | StartToClose job |
| --- | --- | --- |
| Rust → Go → Rust | `161372672475` | `161372672183` |
| Go → Rust → Go | `161372672384` | `161372672389` |

All four passed both pre-deadline takeover checks and returned the original
checkpoint on attempt two, with no early delivery. The second attempt exhausted
the retry policy; no extra delivery was observed in the five-second poll.

M2: apply the `cfa78cf45` fixture and workflow changes after the twenty-case
base (`a54c63020` or equivalent). Remove the caller's verification push trigger.
If `550cdf740` is present, use its `swapTimeoutOwner` with a nil final argument
for both backoff hops. Preserve single-hop, cancellation and pre-expiry budget
gates. These four cases are separate from the twenty; no Rust change needed.
