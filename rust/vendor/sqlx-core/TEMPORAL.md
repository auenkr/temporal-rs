# SQLx core 0.8.6

The crates.io archive SHA-256 is `ee6798b1838b6a0f69c007c133b8df5866302197e404e8b6ee8ed3e3a5e68dc6`.
Only `src/pool/mod.rs` and `src/pool/inner.rs` differ from upstream.
`Pool::acquire_fail_on_refused` passes a per-acquisition flag through the
normal permit, idle connection and connect paths. It returns the original
ConnectionRefused error so Temporal can apply its own retry and ownership
policy before opening a history branch. Normal pool acquisition, background
maintenance, timeouts and all other connection errors retain upstream behavior.
