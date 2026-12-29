//! Read-only counterpart of migration.activities.CountWorkflow, including the
//! promoted sharded method. No replication or namespace changes are registered.
use super::*;
use temporal_proto::temporal::api::workflowservice::v1::{
    CountWorkflowExecutionsRequest, workflow_service_server::WorkflowService,
};
use temporal_workflow::value;
use tonic::Request;

struct Counts(Arc<dyn WorkflowService>);

impl Bindings {
    pub(in crate::global) fn counts(
        namespace: &str,
        frontend: Arc<dyn WorkflowService>,
    ) -> Result<Self, String> {
        let reader = Arc::new(Counts(frontend));
        let mut bindings = Self::new(namespace, reader.clone(), reader)?;
        bindings.counts_only = true;
        Ok(bindings)
    }

    pub(super) fn count_queues(&self, default: &mut Registry) -> [(&'static str, Registry); 2] {
        [
            (MIGRATION_ACTIVITY_TASK_QUEUE, "CountWorkflow"),
            (
                MIGRATION_SHARDED_ACTIVITY_TASK_QUEUE,
                "ShardedCountWorkflow",
            ),
        ]
        .map(|(queue, name)| {
            let mut registry = Registry::new();
            self.activity(default, name, &self.classic);
            self.activity(&mut registry, name, &self.classic);
            registry.run_activities_as(CallerInfo::background("", caller_type::PREEMPTABLE));
            (queue, registry)
        })
    }
}

#[async_trait]
impl Activities for Counts {
    async fn execute(
        &self,
        name: &str,
        ctx: ActivityContext,
        input: Option<Payloads>,
    ) -> Result<Option<Payloads>, Error> {
        let invalid =
            || Error::application("invalid migration count scope", "InvalidArgument", true);
        let [arg] = input.as_ref().map_or(&[][..], |p| p.payloads.as_slice()) else {
            return Err(invalid());
        };
        let body: CountWorkflowExecutionsRequest =
            value::to_message(Some(arg)).map_err(|_| invalid())?;
        if ctx.info.is_local
            || !matches!(name, "CountWorkflow" | "ShardedCountWorkflow")
            || body.namespace != ctx.info.namespace
        {
            return Err(invalid());
        }
        let caller = CallerInfo::background(&body.namespace, caller_type::PREEMPTABLE);
        let mut request = Request::new(body);
        caller.apply(request.metadata_mut());
        let response = self
            .0
            .count_workflow_executions(request)
            .await
            .map_err(|status| crate::service_error(&status.into()))?
            .into_inner();
        Ok(Some(value::single(value::json(&serde_json::json!({
            "WorkflowCount": response.count
        })))))
    }
}
