# Second History replacement during workflow eager retry backoff

Base `e9a2c6b90`. Earlier checkpointed eager retries replaced History only
before heartbeat timeout. This selector runs Go→Go→Go, Rust→Go→Rust and
Go→Rust→Go. The mixed cases use separate workflows with a Go setup swap
between them. Matching, Worker and Frontend stay Go.

Keep the attempt-one checkpoint and crash checks. After heartbeat timeout,
wait for SQL to show attempt two with no start, the same activity, schedule
and checkpoint, a heartbeat failure and a future 30-second retry deadline.
Crash History again. Require a new PID, expected binary, stable peers,
scheduled attempt two with the same next attempt time and unchanged SQL
bytes before the due time. Poll Matching, reject early delivery and require
the original checkpoint. Reject the first token while attempt two is live,
accept the second once, reject its duplicate, and require one linked
completion with no terminal timeout, cancellation or failure.

Actions `52183116162` at `8cef2ab5f7be2da8bf0547700b59b84a982c0b06`
passed job `161365019016`, artifact `18006216914`. Go→Go→Go, Rust→Go→Rust
and Go→Rust→Go each logged `recovered checkpoint timeout=Heartbeat attempt=2 stale=NotFound duplicate=NotFound terminal=1`
exactly once. All three recovered the pending retry before its persisted
deadline. The retry retained the checkpoint and produced the only terminal
activity event. No production change was needed.

M2: pick `8cef2ab5f` after `e9a2c6b90` or equivalent, then this evidence
note. Keep `history_eager_retry_backoff` separate from the single-restart
matrix. Only this selector ran; no Rust→Rust→Rust, mixed-grant or exact
timer latency claim.
