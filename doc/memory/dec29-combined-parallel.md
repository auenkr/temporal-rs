# Parallel validation candidate

`wip/dec29-combined-parallel` starts at frozen `4c4ff3482`. The seven CI and planning files match `01a45d30b` exactly. The earlier Matching acceptance and descriptor audit apply to the base revision only.

## Integrated deltas

- `c36f3f6db` carries [both Worker validators and the parent factory](dec29-landing-risks.md) through `6415acc62`. `20a66a3f5` adds [live metadata and scoped reads](worker-global-live.md) from `290c201f1..a1fb8a87e`, without repeating registration. Parent address, global hostname, namespace checks and default placement are preserved.
- `aafc436df` adds [reverse and Admin pagination tests](history-reverse-raw-pages.md). `0d81705cc` includes [former-owner inputs](history-former-inputs.md) through `9032bdb3d`. `c0f4b831d` adds [standalone policies](history-standalone-start-policies.md) through `bf04a5eb6`.
- `6bee8587f` includes [restore completion, refresh and pages](worker-restore-pages.md) through `ca9c09c26`. `16b13e494` includes [synchronous deployment ramp batches](worker-deployment-batch.md) through `c921f9ee9`. These checks do not establish live restore transport or asynchronous deployment behavior.

No stock queue activation or Nexus follow-up is included. The full dispatch should produce eight evals artifacts, one per control combination. The completion job checks the service implementations, scenario sets and status in the control and isolated Worker results. Manual scenario comparisons remain separate.
