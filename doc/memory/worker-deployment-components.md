# Per-namespace deployment startup probes

Branch `wip/m6-deployment-components` from d2403fd22 through
`8c0969c3b7f2cdc4c0f4be84061f9ee3e47f63ce`. Actions 52276003910,
job 161664332142, artifact 18041509068 passed four dispatch cases,
four component tests including namespace guards, formatting and Worker Clippy.

Components::new leaves deployment disabled. The explicit
with_mock_deployment_starts builder accepts a provider implementing both
typed start callbacks and requires a dedicated evals-deployment- namespace.
The component list matches the configured namespace exactly. Registration
also checks the plan namespace and temporal-sys-per-ns-tq. The Actions build
injects the client-free mock into build_batch on the runner. No default
service path starts deployment polling. Revision 1 exercises both start
directions. See worker-deployment-parent.md for the remaining dependencies.

Pinned Go Frontend rejected public starts on the internal queue in 52271895765.
Keep that assertion. The server's workerdeployment/client.go submits directly
to History, which the probe does with synthetic workflow IDs, mock inputs
and a bounded lifetime. It never submits a real deployment management request.
Run 52273778709 verified this path before adding the final control checks.

With Go Frontend, Matching and History PIDs unchanged, Rust Worker PIDs 7981
and 8125 each processed both workflows. The parent create update scheduled
one StartWorkerDeploymentVersionWorkflow and continued with request-1.
The version scheduled one StartWorkerDeploymentWorkflow and continued with
the parent-started bit. Activity attempt and workflow task identities matched
the selected namespace and process. Each successor processed its first task
without scheduling another activity. Identical IDs on the same queue in a
second eligible-looking namespace remained at workflow start and task scheduled.
Both workflow and activity poller lists there were empty before and after
restart. The final check reread all four excluded histories.

The restart separates independent pairs. This does not prove in-flight
handoff, live effects, routing, drainage, eviction or controller management.
