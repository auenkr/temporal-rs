//! Mock-only service probe. Never construct a migration client here.
use async_trait::async_trait;
use std::sync::Arc;
use temporal_common::primitives::DEFAULT_WORKER_TASK_QUEUE;
use temporal_proto::temporal::api::common::v1::Payloads;
use temporal_worker::global::{Global, migration::Activities};
use temporal_workflow::{ActivityContext, Error, value};

pub(super) fn bind(global: Global) -> Result<Global, String> {
    global.with_migration(Arc::new(Probe), Arc::new(Probe))
}

struct Probe;

#[async_trait]
impl Activities for Probe {
    async fn execute(
        &self,
        name: &str,
        ctx: ActivityContext,
        input: Option<Payloads>,
    ) -> Result<Option<Payloads>, Error> {
        let info = ctx.info;
        let invalid = || Error::application("unexpected migration probe", "Fixture", true);
        let body: serde_json::Value =
            value::from_json(value::first(input.as_ref())).map_err(|_| invalid())?;
        if info.is_local
            || info.workflow_type != "catchup"
            || info.task_queue != DEFAULT_WORKER_TASK_QUEUE
            || body["Namespace"] != "mock-tenant"
        {
            return Err(invalid());
        }
        match name {
            "EmitNamespaceMigrationWorkflowLifecycle" if info.attempt == 1 => Ok(None),
            "WaitCatchup" if body["CatchupCluster"] == "mock-west" => {
                match (body["TargetCluster"].as_str(), info.attempt) {
                    (Some("retry"), 1) => Err(Error::application("retry once", "RetryOnce", false)),
                    (Some("retry"), 2) | (Some("success"), 1) => Ok(None),
                    _ => Err(invalid()),
                }
            }
            _ => Err(invalid()),
        }
    }
}
