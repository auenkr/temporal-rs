# Closing targets: isolate the page boundary

At `88e097ff3` (Go `6f1263af4`), `page.done` and `recordCompletedPages`
in `go/service/worker/batcher/activities.go` and Rust `Pages::record` both
require a complete prefix. Even if the third success reaches the result
handler and the resulting progress is saved immediately, the checkpoint
still contains two successes and the token after page one. Neither a lost
heartbeat nor a failed count is necessary to explain this outcome.

The paired tests feed three successes across two two-row pages, discard
the pages, then collapse the retry list into one page. Eight eligible rows
give ten reported successes; nine give eleven. These are characterization
checks, not acceptance of ten as correct. Membership is supplied, not
measured. See [live evidence](worker-batch-count-parity.md) for the missing
target and the still-failing eleven-history gate. A target closing for an
unrelated reason could leave identical progress and retry membership, so
the estimate alone cannot recover attribution. No runtime change proposed.

Actions runner only, from the repository root with Go checked out:

```sh
(cd go && go test -overlay=../evals/worker/testdata/closing/overlay.json ./service/worker/batcher -run '^TestClosingTargetCheckpoint$' -count=1)
(cd rust && cargo test -p temporal-worker --lib closing_target_checkpoint)
```

Require one executed test per command. Neither command was dispatched here.
