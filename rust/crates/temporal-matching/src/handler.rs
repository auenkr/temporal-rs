//! Matching RPCs. Methods without a port return the generated UNIMPLEMENTED status.

use std::sync::Arc;

use temporal_common::headers::scope;
use temporal_common::tqid::TaskQueueFamily;
use temporal_dynamicconfig::{Collection, keys};
use temporal_membership::ServiceResolver;
use temporal_proto::temporal::api::enums::v1::TaskQueueType;
use temporal_proto::temporal::api::taskqueue::v1::TaskQueuePartitionMetadata;
use temporal_proto::temporal::server::api::matchingservice::v1::matching_service_server::MatchingService;
use temporal_proto::temporal::server::api::matchingservice::v1::{
    GetBuildIdTaskQueueMappingRequest, GetBuildIdTaskQueueMappingResponse,
    ListTaskQueuePartitionsRequest, ListTaskQueuePartitionsResponse,
};
use tonic::{Request, Response, Status};

use crate::error::{Error, Result};
use crate::services::NodeServices;

pub struct Handler {
    pub services: NodeServices,
    pub resolver: Arc<dyn ServiceResolver>,
    pub config: Arc<Collection>,
}

fn partitions(
    config: &Arc<Collection>,
    namespace: &str,
    family: &TaskQueueFamily,
    kind: TaskQueueType,
    lookup: impl Fn(&str) -> Result<String>,
) -> Result<Vec<TaskQueuePartitionMetadata>> {
    let queue = family.task_queue(kind);
    let count = keys::MATCHING_NUM_TASKQUEUE_WRITE_PARTITIONS
        .get(config)
        .value((namespace, family.name(), kind));
    (0..count)
        .map(|id| {
            let key = queue.normal_partition(id).rpc_name();
            let owner_host_name = lookup(&key)?;
            Ok(TaskQueuePartitionMetadata {
                key,
                owner_host_name,
            })
        })
        .collect()
}

#[tonic::async_trait]
impl MatchingService for Handler {
    async fn list_task_queue_partitions(
        &self,
        request: Request<ListTaskQueuePartitionsRequest>,
    ) -> Result<Response<ListTaskQueuePartitionsResponse>, Status> {
        let (metadata, _, request) = request.into_parts();
        scope::scope(metadata, async {
            let namespace = self
                .services
                .queues
                .namespaces
                .by_name(&request.namespace)
                .await?;
            let queue = request.task_queue.unwrap_or_default();
            let family = TaskQueueFamily::new(namespace.id(), &queue.name)?;
            let list = |kind| {
                partitions(&self.config, &request.namespace, &family, kind, |key| {
                    self.resolver
                        .lookup(key)
                        .map(|host| host.address().to_owned())
                        .map_err(|e| Error::unavailable(e.to_string()))
                })
            };
            Ok(Response::new(ListTaskQueuePartitionsResponse {
                activity_task_queue_partitions: list(TaskQueueType::Activity)?,
                workflow_task_queue_partitions: list(TaskQueueType::Workflow)?,
            }))
        })
        .await
    }

    async fn get_build_id_task_queue_mapping(
        &self,
        request: Request<GetBuildIdTaskQueueMappingRequest>,
    ) -> Result<Response<GetBuildIdTaskQueueMappingResponse>, Status> {
        let (metadata, _, request) = request.into_parts();
        let lookup = self
            .services
            .user_data_store
            .get_task_queues_by_build_id(&request.namespace_id, &request.build_id);
        let task_queues = scope::scope(metadata, lookup).await.map_err(Error::from)?;
        Ok(Response::new(GetBuildIdTaskQueueMappingResponse {
            task_queues,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use temporal_dynamicconfig::MemoryClient;

    #[test]
    fn partition_owners_use_rpc_names_and_configured_write_count() {
        let settings = MemoryClient::new();
        let _guard = settings.override_setting(&keys::MATCHING_NUM_TASKQUEUE_WRITE_PARTITIONS, 3);
        let config = Collection::new(settings);
        let family = TaskQueueFamily::new("id", "orders").unwrap();
        let list = |lookup| partitions(&config, "ns", &family, TaskQueueType::Workflow, lookup);
        let owner: fn(&str) -> Result<String> = |key| Ok(format!("host:{key}"));
        let info = list(owner).unwrap();
        assert_eq!(info.len(), 3);
        assert_eq!(info[0].key, "orders");
        assert_eq!(info[1].owner_host_name, "host:/_sys/orders/1");
        assert_eq!(info[2].key, "/_sys/orders/2");
        let error = list(|_| Err(Error::unavailable("no owner"))).unwrap_err();
        assert_eq!(error.code(), tonic::Code::Unavailable);
    }
}
