//! State changes are issued from a distinct, pinned control namespace.
//! Frontend fences ordinary activity traffic on the subject during handover.
use super::*;
use serde::Deserialize;
use temporal_common::primitives::DEFAULT_WORKER_TASK_QUEUE;
use temporal_proto::temporal::api::{
    enums::v1::{NamespaceState, ReplicationState},
    replication::v1::NamespaceReplicationConfig,
    workflowservice::v1::{
        DescribeNamespaceRequest, UpdateNamespaceRequest, workflow_service_server::WorkflowService,
    },
};
use temporal_workflow::value;
use tonic::Request;

pub struct State {
    pub control_id: String,
    pub target: String,
    pub target_id: String,
    pub active: String,
    pub remote: String,
    pub frontend: Arc<dyn WorkflowService>,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Change {
    namespace: String,
    new_state: i32,
}

fn invalid() -> Error {
    Error::application("invalid migration state scope", "InvalidArgument", true)
}

impl State {
    pub(in crate::global) fn validate(&self, control: &str, remote: &str) -> bool {
        let uuid =
            |s: &str| uuid::Uuid::parse_str(s).is_ok_and(|id| !id.is_nil() && id.to_string() == s);
        let isolated = |name: &str| name.strip_prefix("evals-migration-").is_some_and(uuid);
        isolated(control)
            && isolated(&self.target)
            && control != self.target
            && uuid(&self.control_id)
            && uuid(&self.target_id)
            && self.control_id != self.target_id
            && self.remote == remote
            && self.active != remote
            && !self.active.is_empty()
    }

    pub(super) async fn check(&self, control: &str, target: &str) -> Result<i32, Error> {
        if target != self.target {
            return Err(invalid());
        }
        for (name, id, global) in [
            (control, &self.control_id, false),
            (target, &self.target_id, true),
        ] {
            let mut req = Request::new(DescribeNamespaceRequest {
                namespace: name.into(),
                ..Default::default()
            });
            CallerInfo::new(name, caller_type::API, "").apply(req.metadata_mut());
            let desc = self
                .frontend
                .describe_namespace(req)
                .await
                .map_err(|e| crate::service_error(&e.into()))?
                .into_inner();
            let info = desc.namespace_info.ok_or_else(invalid)?;
            if info.id != *id
                || info.name != name
                || info.state != NamespaceState::Registered as i32
                || desc.is_global_namespace != global
            {
                return Err(invalid());
            }
            if global {
                let config = desc.replication_config.ok_or_else(invalid)?;
                if config.active_cluster_name != self.active
                    || !config
                        .clusters
                        .iter()
                        .any(|c| c.cluster_name == self.remote)
                {
                    return Err(invalid());
                }
                return Ok(config.state);
            }
        }
        Err(invalid())
    }

    async fn change(&self, control: &str, change: Change) -> Result<(), Error> {
        if !matches!(
            ReplicationState::try_from(change.new_state),
            Ok(ReplicationState::Normal | ReplicationState::Handover)
        ) {
            return Err(invalid());
        }
        if self.check(control, &change.namespace).await? == change.new_state {
            return Ok(());
        }
        let mut req = Request::new(UpdateNamespaceRequest {
            namespace: change.namespace,
            replication_config: Some(NamespaceReplicationConfig {
                state: change.new_state,
                ..Default::default()
            }),
            ..Default::default()
        });
        CallerInfo::new(self.target.clone(), caller_type::API, "").apply(req.metadata_mut());
        let response = self
            .frontend
            .update_namespace(req)
            .await
            .map_err(|e| crate::service_error(&e.into()))?
            .into_inner();
        if !response
            .namespace_info
            .is_some_and(|info| info.name == self.target && info.id == self.target_id)
            || !response.replication_config.is_some_and(|c| {
                c.state == change.new_state && c.active_cluster_name == self.active
            })
        {
            return Err(invalid());
        }
        Ok(())
    }
}

#[async_trait]
impl Activities for State {
    async fn execute(
        &self,
        name: &str,
        ctx: ActivityContext,
        input: Option<Payloads>,
    ) -> Result<Option<Payloads>, Error> {
        let queue = match name {
            "UpdateNamespaceState" => MIGRATION_ACTIVITY_TASK_QUEUE,
            "ShardedUpdateNamespaceState" => MIGRATION_SHARDED_ACTIVITY_TASK_QUEUE,
            _ => return Err(invalid()),
        };
        let [arg] = input.as_ref().map_or(&[][..], |p| p.payloads.as_slice()) else {
            return Err(invalid());
        };
        if ctx.info.is_local
            || ctx.info.activity_type != name
            || (ctx.info.task_queue != queue && ctx.info.task_queue != DEFAULT_WORKER_TASK_QUEUE)
        {
            return Err(invalid());
        }
        let change = value::from_json(Some(arg)).map_err(|_| invalid())?;
        tokio::select! {
            biased;
            ()=ctx.cancel.cancelled()=>Err(Error::canceled(None)),
            result=self.change(&ctx.info.namespace,change)=>result.map(|()|None),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use temporal_proto::temporal::api::{
        namespace::v1::NamespaceInfo, replication::v1::ClusterReplicationConfig,
        workflowservice::v1::DescribeNamespaceResponse,
    };
    use tonic::{Response, Status};
    struct DescribeOnly;
    const CONTROL: &str = "evals-migration-11111111-1111-4111-8111-111111111111";
    const SUBJECT: &str = "evals-migration-22222222-2222-4222-8222-222222222222";
    const CID: &str = "33333333-3333-4333-8333-333333333333";
    const SID: &str = "44444444-4444-4444-8444-444444444444";
    #[async_trait]
    impl WorkflowService for DescribeOnly {
        async fn describe_namespace(
            &self,
            req: Request<DescribeNamespaceRequest>,
        ) -> Result<Response<DescribeNamespaceResponse>, Status> {
            let caller = CallerInfo::from_metadata(req.metadata());
            let name = req.into_inner().namespace;
            assert_eq!(caller.name, name);
            assert_eq!(caller.kind, "api");
            assert!(matches!(name.as_str(), CONTROL | SUBJECT));
            let global = name == SUBJECT;
            Ok(Response::new(DescribeNamespaceResponse {
                namespace_info: Some(NamespaceInfo {
                    name,
                    id: (if global { SID } else { CID }).into(),
                    state: NamespaceState::Registered as i32,
                    ..Default::default()
                }),
                is_global_namespace: global,
                replication_config: Some(NamespaceReplicationConfig {
                    active_cluster_name: "active".into(),
                    state: ReplicationState::Normal as i32,
                    clusters: vec![ClusterReplicationConfig {
                        cluster_name: "standby".into(),
                        ..Default::default()
                    }],
                }),
                ..Default::default()
            }))
        }
        async fn update_namespace(
            &self,
            _: Request<UpdateNamespaceRequest>,
        ) -> Result<
            Response<temporal_proto::temporal::api::workflowservice::v1::UpdateNamespaceResponse>,
            Status,
        > {
            panic!("unexpected state mutation")
        }
    }
    #[tokio::test]
    async fn same_state_and_stale_identities_never_write() {
        let mut provider = State {
            control_id: CID.into(),
            target: SUBJECT.into(),
            target_id: SID.into(),
            active: "active".into(),
            remote: "standby".into(),
            frontend: Arc::new(DescribeOnly),
        };
        assert!(provider.validate(CONTROL, "standby"));
        assert!(!provider.validate(SUBJECT, "standby"));
        assert!(!provider.validate(CONTROL, "other"));
        assert!(!provider.validate("temporal-system", "standby"));
        let change = |state| Change {
            namespace: SUBJECT.into(),
            new_state: state,
        };
        provider
            .change(CONTROL, change(ReplicationState::Normal as i32))
            .await
            .unwrap();
        assert!(provider.change(CONTROL, change(99)).await.is_err());
        assert!(provider.check(CONTROL, "other").await.is_err());
        provider.target_id = uuid::Uuid::new_v4().to_string();
        assert!(
            provider
                .change(CONTROL, change(ReplicationState::Handover as i32))
                .await
                .is_err()
        );
        provider.target_id = SID.into();
        provider.control_id = uuid::Uuid::new_v4().to_string();
        assert!(
            provider
                .change(CONTROL, change(ReplicationState::Handover as i32))
                .await
                .is_err()
        );
    }
}
