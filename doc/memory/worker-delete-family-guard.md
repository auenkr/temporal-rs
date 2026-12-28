# Offline namespace deletion family registration

Branch `wip/m7-delete-family-guard` starts at `7aa076092f45214662b7c74cdd455338403f40ea` from `wip/m6-delete-exec-chain`. Picks in order are `350bc039637d61124a53fe2c4a1907d5c11f1dff` and `12fb6e08b0f6965b5399f590aa8415f711ada9b0`. [Initial run](https://github.com/auenkr/temporal-rs/actions/runs/52277630661/job/161669718402) and [final verification](https://github.com/auenkr/temporal-rs/actions/runs/52279015992/job/161674339588) passed. Go pin was `6f1263af4e13f70502187053004d4680d582e043`.

The nondefault Cargo feature `delete-namespace-eval` exposes delete_namespace::guarded::OfflineFamily. Its constructor requires the exact workflow namespace `temporal-delete-family-eval` and explicit in-memory MockProviders. The private registry only yields offline Run instances. Registration itself issues no calls. No default startup, shared worker registration, server configuration, poller, remote activity implementation or real provider is included.

The pinned Go component registered three workflows and eleven local activity names into a recording registry. Rust matched those names. The final job checked formatting and listed the default test build to confirm the guarded fixture was absent. The explicit feature test rejected absent providers, empty/default/system/unrelated workflow namespaces and nonfixture targets for each workflow before any mock calls.

The Rust harness supplied the synthetic selector fixture. It fed the parent command's workflow type, ID and payload into reclamation, synthesized the five-second refresh timer firing and fed the resulting child command to execution deletion. Both commands targeted the dedicated eval namespace and used the expected tombstone ID suffix. Nine local mock calls ran. Mark and rename were recorded no-ops. The harness inspected exactly one unsent DeleteExecutionsActivity command for abcde123 and fixture-deleted-abcde with page size 1000 on the dedicated activity queue.

Go supplied registration names only in these jobs. Connected dispatch used synthetic Rust workflow tasks. No server, real deletion, namespace writes, activity delivery, child completion, terminal cleanup or live Go/Rust handoff was exercised. Keep production registration disabled.

## Synthetic page completion and terminal outcomes

On top of `f78179a21`, pick `d3b7e99c795282615907fbfd25415f8d205f5009` then `0f96e2babc575dca980c6d10dc9c9bc1190002f8`. [First two cases](https://github.com/auenkr/temporal-rs/actions/runs/52280471390/job/161679243759) and [final three cases](https://github.com/auenkr/temporal-rs/actions/runs/52281692827/job/161683292973) passed on the same Go pin. Default feature exclusion, explicit provider and namespace guards, registration names and target checks remained in place. Only the fixture, eval and Actions workflow changed.

The Rust parent returned abcde123 and fixture-deleted-abcde after the reclamation start event alone. Both child tasks consumed the respective start command's type, workflow ID and payload. The harness correlated synthetic activity starts and completions to the actual scheduled commands. The execution child's completion payload fed reclamation, which passed the error count to EnsureNoExecutionsAdvVisibilityActivity. The Go SDK test environments consumed the Rust command inputs as typed parameters, checked page and child arguments, and compared results. Each Go workflow ran separately with explicit mocks. The parent used a successful child-start stand-in in all cases, including the case where the separately tested reclamation failed.

| Page success / error | Visibility mock | Reclamation outcome | Final cleanup mock calls in Rust |
| --- | --- | --- | --- |
| 5 / 0 | Clear | 5 / 0, NamespaceDeleted true | 1 |
| 4 / 1 | Clear | 4 / 1, NamespaceDeleted true | 1 |
| 4 / 1 | Blocked | Retryable NoProgress with message blocked and detail 1 | 0 |

The blocked Go trace's zero-valued result variable is unused on failure. The asserted terminal outcome is the application error. Counts and NamespaceDeleted are synthetic workflow values. No real activity was delivered, no namespace or execution was mutated, and no worker or server started. This covers one page per case and compares decoded payloads, not binary identity, live retry timing or server-driven parent and child delivery.

## Isolated service dispatch

After `2ceac40eb`, pick `feb70ab14e696d3d274cd0727db245d8d67faa42` then `14fa55000fe25ad562ac1cfed23c53f69690c165`. [Final Actions 52284625382, job 161692952480](https://github.com/auenkr/temporal-rs/actions/runs/52284625382/job/161692952480) passed formatting, default exclusion, pinned Go registration and typed terminal comparisons, and the Rust service test. M7 retains shared wiring. The test is inside the private guarded module under cfg(test), requires the delete-namespace-eval feature and explicit ignored-test selection, and checks GITHUB_ACTIONS. It creates its own loopback frontend on an ephemeral port, with no configurable external destination.

The direct driver exported 27 task/response pairs to runner temporary storage. Three invalid targets failed through the service before any local call. Each of the three terminal scenarios then supplied eight workflow tasks to the Rust workflow poller. The separate activity poller handled the emitted page and visibility commands using mock replies only. The test checked namespace, token correlation, command equality and both queue shutdown reports. It compared each returned activity result or failure to the fixture and inserted it into the following workflow history. All six mock activity replies matched. The blocked case omitted the final local cleanup call.

[First run 52283400494](https://github.com/auenkr/temporal-rs/actions/runs/52283400494) exposed an expected difference at the visibility command. The direct runtime requests eager execution. The worker clears the flag because the destination differs from the workflow queue. The final check asserts both values explicitly. It normalizes the wall-clock ReplayTime field in local markers. No worker routing changes were required.

This exercises the Rust SDK-compatible worker poll and response path against a scripted WorkflowService. The task stream and child events originate in the offline fixture. Go compares registration and typed terminal results separately. There is no live frontend, History, Matching, persistence, real deletion, production startup, worker election or service registration in this test.
