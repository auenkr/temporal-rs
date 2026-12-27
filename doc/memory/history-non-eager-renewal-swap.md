# Non-eager Matching pickup → renewal takeover

Isolated from pending `1b32d3b12` (`52128199725`), not part of the verified
eager or budget handoff. Two independent directions, pinned Go peers. No
eager start, synthetic timer insertion or swap during retry backoff.

Require the first Matching token and Started attempt before stopping History.
Check both executables, unchanged CHASM rows and the original started time
with zero heartbeats after replacement. Renew using the original token at
least twelve seconds after pickup, before the forty-second heartbeat expires.
Three seconds past the original deadline, verify the same attempt is running
with one checkpoint before the renewed deadline. Retain retry due time,
stamp-two Matching pickup, checkpoint, exhaustion/cause, stale-token and
bounded duplicate checks. Observing the window does not prove physical
execution of a stale timer if the backend removed it. Actions pending.
