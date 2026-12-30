# Lost child completion RPC response after parent commit

Select `child_response=true` alone in History direct ReapplyEvents.
Base `291708a0d` includes the separate [queue acknowledgement case](history-reset-child-ack.md).
In that case the source sender observed success. Here the receiver holds
its successful return until SIGKILL. Only disposable Actions builds get
the Go overlay and Rust instrumentation. No service source changes ship.

[Job 162928622541](https://github.com/auenkr/temporal-rs/actions/runs/52648790398/job/162928622541)
at `f70c70cc2` passed all four comparisons and formatting.
[Artifact 18198223957](https://github.com/auenkr/temporal-rs/actions/runs/52648790398/artifacts/18198223957)
has eight send markers, four source commit markers and only four reply
markers, all NotFound on replacements.

| Recorded parent | History replacement | Original task | Source PID | Replacement PID |
| --- | --- | --- | --- | --- |
| Retained | Go to Rust | 2097240 | 12683 | 12763 |
| Retained | Rust to Go | 3145746 | 12763 | 13274 |
| Deleted | Go to Rust | 4194396 | 13274 | 14191 |
| Deleted | Rust to Go | 5243031 | 14191 | 15057 |

After two parent resets, arm a gate for the child run. The sender records
its task ID before the RPC. The Go handler waits after engine success.
Rust waits after persistence and lease release. Require the child result
at parent event 11, parent version 4 observed, next ID 12, no pending child,
the original SQL transfer and no sender reply. Check for a source reply
again after verified SIGKILL and replacement. The replacement must send
the same task and receive NotFound before releasing its normal queue path.

The parent history, execution info, state and version stayed identical
through retry and cleanup. Child history stayed identical. Transfer SQL
showed zero rows for the task or child run within 32 seconds of replay
reply in this job (90-second gate). Explicit duplicate and unrelated reuse
controls run after automatic recovery. The deleted cases use public deletion.

The sender and receiver share one History process. This demonstrates
failure before a response can be returned and retry by a replacement.
It does not exercise a packet drop with a surviving sender. Integrate the
net diff from `291708a0d` to exclude temporary activation.
