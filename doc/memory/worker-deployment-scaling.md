# Live deployment scaling updates

Take the cumulative delta after `4fbabbc3d` on `wip/dec30-deployment-scaling`. The manual deployment-provision-live workflow selects scaling by default. Clear that input to run the earlier parent provisioning and rollback fixture.

Only the explicit scaling registry enables the version update handler. The Rust driver routes the version start onto its private parent queue and uses the SDK status reader for bootstrap. The controller stays on the disposable Go service's namespace queue. No stock startup selector or global registration changed. Creation still rejects removals and masks. The scaling client accepts full local test groups, a provider.details mask and group removal. It rejects other providers, Nexus endpoints and alternate scalers.

The version workflow checks deletion and history limits, serializes compute updates separately from routing, invokes UpdateWorkerControllerInstance, persists the returned summary and modifier identity, then signals the parent. Failed activity results are handled before changing version state.

[Actions 52604028901, job 162777024834](https://github.com/auenkr/temporal-rs/actions/runs/52604028901/job/162777024834) passed at `c4dcdd3a2` with [artifact 18180154388](https://github.com/auenkr/temporal-rs/actions/runs/52604028901/artifacts/18180154388). Pinned Go was 6f1263af4e13f70502187053004d4680d582e043. The rollback-only fault in the Go fixture was not triggered. Rust guard tests and Clippy passed.

Both parent/version pairs received public UpdateWorkerDeploymentVersionComputeConfig calls through Go Frontend. They added a secondary activity group, changed its test provider payload using a field mask and removed the group. The live controller, continued version state, parent projection, create request ID and original workflow chains agreed. Each operation had one completed update activity with the expected Worker identity and one scaling summary. Group counts were 2, 2 and 1.

Run 52602696275 exposed a fixture error on both sides. Validation bootstrap and validation signals also publish summaries. The corrected check accounts for every such event, checks the prior configuration before activity completion and the resulting configuration afterwards, and requires one additional publication. Both arms reported three total summaries for add and two each for patch and remove.

This covers test-invoke and no-sync only. No capacity was provisioned externally. General field masks, concurrent updates, live failure recovery, Rust controller hosting and production admission remain outside this evidence.
