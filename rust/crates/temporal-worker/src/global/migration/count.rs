//! Opt-in read-only migration bindings. Counting and listing are independent.
use super::*;
use temporal_proto::temporal::api::workflowservice::v1::{
    CountWorkflowExecutionsRequest, workflow_service_server::WorkflowService,
};
use temporal_workflow::value;
use tonic::Request;

struct Reader(Arc<dyn WorkflowService>);

impl Bindings {
    pub(in crate::global) fn reads(
        namespace: &str,
        frontend: Arc<dyn WorkflowService>,
        reads: Reads,
    ) -> Result<Self, String> {
        let reader = Arc::new(Reader(frontend));
        let mut bindings = Self::new(namespace, reader.clone(), reader)?;
        bindings.reads = Some(reads);
        Ok(bindings)
    }

    pub(super) fn read_queues(&self, default: &mut Registry) -> [(&'static str, Registry); 2] {
        if let Some(provider) = &self.local_v2 {
            self.activity(default, "VerifyReplicationTasks", provider);
        }
        [
            (
                MIGRATION_ACTIVITY_TASK_QUEUE,
                "CountWorkflow",
                "ListWorkflows",
                "GetMetadata",
            ),
            (
                MIGRATION_SHARDED_ACTIVITY_TASK_QUEUE,
                "ShardedCountWorkflow",
                "ShardedListWorkflows",
                "ShardedGetMetadata",
            ),
        ]
        .map(|(queue, count, list, metadata)| {
            let mut registry = Registry::new();
            let mut register = |name: &str| {
                self.activity(default, name, &self.classic);
                self.activity(&mut registry, name, &self.classic);
            };
            if matches!(self.reads, Some(Reads::Counts | Reads::CountsAndLists)) {
                register(count);
            }
            if matches!(self.reads, Some(Reads::Lists | Reads::CountsAndLists)) {
                register(list);
            }
            if let Some(provider) = &self.watermarks {
                let name = if queue == MIGRATION_ACTIVITY_TASK_QUEUE {
                    "GetMaxReplicationTaskIDs"
                } else {
                    "ShardedGetMaxReplicationTaskIDs"
                };
                self.activity(default, name, provider);
                self.activity(&mut registry, name, provider);
            }
            for (provider, classic, sharded) in [
                (
                    &self.generation,
                    "GenerateReplicationTasks",
                    "ShardedGenerateReplicationTasks",
                ),
                (&self.waits, "WaitReplication", "ShardedWaitReplication"),
                (&self.handover, "WaitHandover", "ShardedWaitHandover"),
                (&self.catchup, "WaitCatchup", "ShardedWaitCatchup"),
                (
                    &self.state,
                    "UpdateNamespaceState",
                    "ShardedUpdateNamespaceState",
                ),
            ] {
                let Some(provider) = provider else { continue };
                let name = if queue == MIGRATION_ACTIVITY_TASK_QUEUE {
                    classic
                } else {
                    sharded
                };
                self.activity(default, name, provider);
                self.activity(&mut registry, name, provider);
            }
            if let Some(provider) = &self.metadata {
                self.activity(default, metadata, provider);
                self.activity(&mut registry, metadata, provider);
            }
            if queue == MIGRATION_SHARDED_ACTIVITY_TASK_QUEUE {
                if let Some(provider) = &self.seed {
                    self.activity(default, SEED, provider);
                    self.activity(&mut registry, SEED, provider);
                }
                if let Some(provider) = &self.target {
                    self.activity(default, "ShardedDescribeTargetCluster", provider);
                    self.activity(&mut registry, "ShardedDescribeTargetCluster", provider);
                }
            }
            registry.run_activities_as(CallerInfo::background("", caller_type::PREEMPTABLE));
            (queue, registry)
        })
    }
}

#[async_trait]
impl Activities for Reader {
    async fn execute(
        &self,
        name: &str,
        ctx: ActivityContext,
        input: Option<Payloads>,
    ) -> Result<Option<Payloads>, Error> {
        if matches!(name, "ListWorkflows" | "ShardedListWorkflows") {
            return super::list::page(self.0.as_ref(), ctx, input).await;
        }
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
