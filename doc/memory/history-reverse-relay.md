# Reverse cursor relay and replay

At origin/main b9de5c6df the paired history_reverse scenario handed off only
the first cursor. Both later pages ran on the same host. The synthetic tests
in history-reverse-raw-pages.md used fixed page sizes.

Keep the second cursor after reading [3] and present its original bytes as
the first direct reverse read after the next swap. In the mixed lane the
issuer → advancer → finisher sequences are Rust → cold Rust → Go and cold
Rust → Go → Rust. Both must return [2,1] without a token. Go-only swaps
provide the control.

Replay the first cursor on each replacement with the matching explicit run
and size 2 after draining it at size 1. The singleton [3] falls short of
the limit, so the whole [2,1] batch must follow in the same response.
Check complete events against the forward-verified baseline and require
exhaustion. Look for relayed=true in phases 2 and 3. This covers closed
single-branch PostgreSQL history only.

[Actions run 53033242228](https://github.com/auenkr/temporal-rs/actions/runs/53033242228)
passed at 442b420c5. Both lanes logged relayed=true in phases 2 and 3
and exhausted=true on all three resized reads. No runtime change was needed.
The temporary push trigger was removed after verification.
