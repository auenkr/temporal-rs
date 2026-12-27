use super::*;
use crate::workflow::mutable_state::standalone::archetype;
use temporal_persistence::{
    PersistenceError,
    types::{CreateWorkflowMode, WorkflowKeyRequest},
};
use temporal_proto::temporal::api::workflowservice::v1 as wf;
use temporal_proto::temporal::server::api::token::v1::Task;

impl WorkflowApi {
    pub(crate) async fn start_standalone(
        &self,
        namespace: &str,
        start: wf::StartActivityExecutionRequest,
    ) -> Result<wf::StartActivityExecutionResponse> {
        let shard = self.shard()?;
        let ns = Self::active_namespace(&shard, namespace).await?;
        let id = start.activity_id.as_str();
        if id.is_empty()
            || start.request_id.is_empty()
            || start.activity_type.is_none()
            || start.task_queue.is_none()
        {
            return Err(Error::invalid_argument(
                "missing standalone activity start fields",
            ));
        }
        if !start.request_eager_execution
            || !start.completion_callbacks.is_empty()
            || !start.links.is_empty()
            || start
                .start_delay
                .is_some_and(|d| d.seconds != 0 || d.nanos != 0)
            || start
                .heartbeat_timeout
                .is_some_and(|d| d.seconds != 0 || d.nanos != 0)
        {
            return Err(Error::NotPorted(
                "standalone activity requires immediate eager dispatch without callbacks, links or heartbeat timer",
            ));
        }
        let pointer = self
            .cache
            .acquire(
                WorkflowKey::new(namespace, id, ""),
                archetype(),
                Priority::High,
            )
            .await?;
        match shard
            .get_current_execution(WorkflowKeyRequest {
                namespace_id: namespace.into(),
                workflow_id: id.into(),
                run_id: String::new(),
                archetype_id: archetype(),
                shard_id: shard.shard_id(),
            })
            .await
        {
            Ok(current) => {
                let key = WorkflowKey::new(namespace, id, &current.run_id);
                let mut lease = self.any_run(&shard, &key, archetype()).await?;
                let same = lease
                    .state()
                    .expect("loaded")
                    .execution_state()
                    .create_request_id
                    == start.request_id;
                lease.release()?;
                pointer.release()?;
                if !same {
                    return Err(Error::NotPorted("standalone activity ID conflict policy"));
                }
                return Ok(wf::StartActivityExecutionResponse {
                    run_id: current.run_id,
                    started: false,
                    ..Default::default()
                });
            }
            Err(Error::Persistence(PersistenceError::NotFound(_))) => (),
            Err(err) => return Err(err),
        }
        let run_id = uuid::Uuid::new_v4().to_string();
        let mut state = MutableState::new(
            shard.clone(),
            (self.settings)(namespace),
            ns,
            id,
            &run_id,
            shard.now(),
        );
        let task = state.create_standalone(start)?;
        let mut lease = self
            .cache
            .acquire(state.workflow_key(), archetype(), Priority::High)
            .await?;
        lease.install(state)?;
        let write = Write::Create {
            mode: CreateWorkflowMode::BrandNew,
            previous_run_id: String::new(),
            previous_last_write_version: 0,
            check_run_already_exists: false,
        };
        lease
            .persist(
                shard.as_ref(),
                write,
                TransactionPolicy::Active,
                None,
                WriteEffects::default(),
            )
            .await?
            .release()?;
        pointer.release()?;
        Ok(wf::StartActivityExecutionResponse {
            run_id,
            started: true,
            eager_activity_task: Some(task),
            ..Default::default()
        })
    }

    pub(crate) async fn describe_standalone(
        &self,
        namespace: &str,
        query: wf::DescribeActivityExecutionRequest,
    ) -> Result<wf::DescribeActivityExecutionResponse> {
        let shard = self.shard()?;
        let key = WorkflowKey::new(namespace, &query.activity_id, &query.run_id);
        let mut lease = self.any_run(&shard, &key, archetype()).await?;
        let info = lease
            .state()
            .expect("loaded")
            .standalone_info(query.include_heartbeat_details)?;
        let outcome = if query.include_outcome {
            lease.state().expect("loaded").standalone_outcome()?
        } else {
            None
        };
        lease.release()?;
        Ok(wf::DescribeActivityExecutionResponse {
            info: Some(info),
            outcome,
            ..Default::default()
        })
    }

    pub(crate) async fn update_standalone(
        &self,
        token: Task,
        update: crate::workflow::mutable_state::standalone::Update,
    ) -> Result<()> {
        let shard = self.shard()?;
        let key = WorkflowKey::new(&token.namespace_id, &token.activity_id, &token.run_id);
        let mut lease = self.any_run(&shard, &key, archetype()).await?;
        let state = lease.state().expect("loaded");
        let ns = shard
            .services()
            .namespaces
            .by_id(&token.namespace_id)
            .await?;
        let version = state.last_write_version()?;
        let owner = if version > ns.failover_version() {
            shard.cluster_name_for_failover_version(ns.is_global(), version)
        } else {
            ns.active_cluster_name().to_owned()
        };
        let cluster = shard.current_cluster_name();
        if owner != cluster {
            lease.release()?;
            return Err(ServiceError::namespace_not_active(ns.name(), &cluster, &owner).into());
        }
        state.apply_standalone(&token, update)?;
        lease
            .persist(
                shard.as_ref(),
                Write::Update(UpdateWorkflowMode::UpdateCurrent),
                TransactionPolicy::Active,
                None,
                WriteEffects::default(),
            )
            .await?
            .release()?;
        Ok(())
    }
}
