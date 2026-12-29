# Reversed in-flight append boundaries

On `c48902727` take `129d67e69` and its manual cleanup. Select reverse
in Temporal SDK in-flight append recovery. The default direction is unchanged.
[Actions 52484667839](https://github.com/auenkr/temporal-rs/actions/runs/52484667839/job/162367537390)
passed at `129d67e693eb337485291088c2acf7276708a62a` via a temporary push
trigger. [Artifact 18130046464](https://github.com/auenkr/temporal-rs/actions/runs/52484667839/artifacts/18130046464)
has digest `sha256:d31fcf0e327bc29b9f17cc3487a06cfe8f202fa61f12560e5b7b28a3c33641ac`.
Retained validation adds CANARY_REVERSE_APPEND=true to the original flags.

The exact retry request IDs were run `59e9ecf1-3dd0-4a88-9755-d953c427715f`
plus the suffixes below. Both original calls returned Unavailable.
Rust Frontend PID 23798 stayed fixed.

| Suffix | SIGKILL and recovery | Next ID at death | Request rows / nodes | Events before retry → settled |
| --- | --- | ---: | --- | --- |
| -append-1 | Rust 23797 → Go 24667 | 329 | 0 / 0 | 328 → 332 |
| -append-2 | Go 24667 → Rust 24789 | 335 | 1 / 1 | 336 → 336 |

Backend 1976 blocked before node 329. Only Go's retry added the first
signal. The relay withheld Go's COMMIT response after node 333 and the
second signal ID became visible. Rust deduplicated the explicit retry.
Before and after each death independent PostgreSQL reads agreed.
Each settled ID had one row. The original and retry requests matched.

Cursor resumption started at events 57 and 142. The 12 pages, open
boundaries 328, 332 and 336 and 361 final event positions matched pinned
Go. Final SQL verified all 18 histories and 100 rejection checks passed.
The interval between node and mutable-state commits requires a distinct test.
