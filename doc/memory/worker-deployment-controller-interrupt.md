# Controller replacement after provider commit

Use the cumulative delta from `edf10bdeb` on `wip/dec30-controller-interrupt`. Select controller_interrupt in the manual deployment-provision-live workflow. It enables private controller switching and scaling. The [uninterrupted controls](worker-deployment-controller-switch.md) remain selectable separately.

[Actions 52624021783, job 162845449513](https://github.com/auenkr/temporal-rs/actions/runs/52624021783/job/162845449513) passed at `ac975ecd6`. [Artifact 18189382084](https://github.com/auenkr/temporal-rs/actions/runs/52624021783/artifacts/18189382084) includes live.log, six controller histories, two effect records and the runner formatting patch. The Go revision was 6f1263af4e13f70502187053004d4680d582e043. The Go controller ran pinned workflow revision 3. Rust owned the parent and version. Go served Frontend, Matching and History with disposable PostgreSQL.

Both controller workers ran as separate processes on eval-controller-switch. The fixture took one public scaling request per change. Its Unix socket provider exclusively created and synced a local effect file keyed by the change note, then killed the calling worker before replying. The replacement submitted the same note with a new run ID. Exclusive creation rejected the second write and the provider verified that the first run ID remained before acknowledging the retry.

| Change | Killed worker | Replacement | Failed history | Successful retry history |
| --- | --- | --- | --- | --- |
| Add activity group | Go | Rust | lost-add.pb | rust-switch-patch.pb |
| Patch provider details | Rust | Go | lost-patch.pb | go-switch-remove.pb |

The registration activity allows one attempt. Each killed call produced one 30-second start-to-close timeout, a failed controller update and a continuation with unchanged spec and validation status. The failed run emitted no validation signal. The replacement still exposed the previous spec while the duplicate call awaited acknowledgment. The version workflow's UpdateWorkerControllerInstance activity completed on attempt two. Each scaling change published one scaling summary. Add, patch and subsequent removal left two, two and one groups respectively. Both replay engines accepted all six closed runs, including the failed updates.

Each interrupted operation delivered twice. The simulated provider supplied idempotency. This demonstrates why a real provider needs its own durable deduplication key across controller runs. The fixture uses distinct add and patch notes within one disposable namespace. It does not establish exactly-once delivery, arbitrary provider interoperability or real capacity changes. No production registration, queue guard or startup changes were required.
