# M2 SDK checkpoint integration

Pick `99bea09b` (stale timer on `3a4f423d`) first unless already present, then this combined SDK commit. Do not also pick `046cb004` or `6d184d28`: both scenario files are included, without the isolated workflow. Keep the existing build, artifact upload, strict argument checks, executable checks and takeover checks. No trigger changes.

After `reset_timer` (six records, isolated partition settings) and `reset_token` (eight records, three takeovers), each SDK mode uses its own databases and matrix config with one Go takeover. Retention and clearing require four and five records respectively: verify stopped writers, original versus absent progress on replacement, then decode `2:replacement` after takeover. Expiry requires seven records: a paused started attempt unchanged beyond its heartbeat deadline, two actual HEARTBEAT retries, both deferred resets preserved across takeover before either unpause, and SDK results `1:original` versus `1:absent`.

Hold verification pending isolated retention `52075747348` and clearing `52076130929`. Expiry and the combined candidate have not been dispatched. The stale timer pass `52074873299` is not evidence for these SDK modes.
