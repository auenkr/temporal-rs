# Standalone external Nexus History delivery

[Actions 52559220898](https://github.com/auenkr/temporal-rs/actions/runs/52559220898) passed at a5eea603e, job 162621682555, artifact 18161915892. The Go peer was pinned to 6f1263af4e13f70502187053004d4680d582e043. This extends [worker routing](history-nexus-cross-namespace.md) from 9b6ca0f4b and addresses its external-target gap for the cases below. The manual workflow is history-nexus-external.yml. Apply the net branch delta after 9b6ca0f4b or take 1a2f7bd1e, 07f03d10b and 78da7dff3 together. Skip temporary triggers and restorations.

## Routing and limits

A registered external endpoint can reach History through the same public start API as a worker endpoint. Existing endpoint validation remains in the Frontend. History accepts structurally populated targets, reads the endpoint again by ID on delivery, and selects HTTP only for the external variant. The worker path continues through Matching. The external start requires nexusoperation.callback.endpoint.template and renders NamespaceName and NamespaceID from the operation source. An unavailable template defers dispatch. The fixture enables refresh on read and uses a loopback callback URL.

The Rust client encodes standalone requests without synthesizing a workflow event link. It uses the existing redirect-disabled, proxy-disabled HTTP client, rejects URL credentials and invalid authorities, and caps response reads at 2 MiB. Token and result limits come from namespace settings. The existing History delivery budget caps attempts at ten seconds. The pinned Go executor derives its budget from task deadlines and a state-access buffer. Exact deadline parity remains open.

## Verified on disposable Actions only

Go → Go, Rust → Go, Rust → Rust and Go → Rust each used a fresh loopback HTTP receiver with a path prefix. Each observed one async start, one cancellation carrying the original token and control header, one synchronous JSON result and one HTTP 307. The redirect destination received zero requests. The fixture checked callback namespace and ID, decoded the callback token, and required the original business ID and run. Cancellation was acknowledged once before PID replacement. SQL versions were 3 → 5 → 6 → 7 and transition counts were 2 → 4 → 5 → 6. Replay produced no extra HTTP delivery during the observation window. The successor accepted completion via History, rejected duplicate completion, and matched cold Go terminal readback.

Three Rust client tests passed. Two recording-dependent tests were ignored. No real external service was contacted. The fixture exercises direct History completion using the captured token. Inbound callback HTTP, TLS, remote authentication, lost acknowledgment, retry timing and exact failure payload parity remain unverified. The test requires redirect failure and zero follows. It does not compare error text. No production config was changed.

The first workflow revision failed YAML validation before runner allocation. Run 52558569312 stopped at a fixture name collision with a Matching helper. Both issues were corrected before the passing run. The final workflow differs from the tested revision only by removal of its branch push trigger.
