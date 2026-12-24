//! When a root partition is loaded, it loads all its child partitions.
//!
//! A child partition may have a backlog but no poller. Once it is loaded, it forwards its tasks to
//! the poller that caused the root to be loaded.

use futures_util::future::join_all;
use temporal_common::metrics::{Handler, defs};
use temporal_common::tqid::Partition;
use temporal_proto::temporal::server::api::matchingservice::v1::ForceLoadTaskQueuePartitionRequest;
use temporal_proto::temporal::server::api::taskqueue::v1::TaskQueuePartition;
use temporal_proto::temporal::server::api::taskqueue::v1::task_queue_partition::PartitionId;

use crate::client::MatchingClient;

/// Loads the children of `root`, which has `partitions` partitions including itself.
pub(crate) async fn load_children(
    root: &Partition,
    partitions: i32,
    client: &dyn MatchingClient,
    metrics: &Handler,
) {
    if !root.is_root() || partitions <= 1 {
        return;
    }
    defs::FORCE_LOADED_TASK_QUEUE_PARTITIONS
        .with(metrics)
        .record(i64::from(partitions) - 1);
    let load = |id| async move {
        let request = ForceLoadTaskQueuePartitionRequest {
            namespace_id: root.namespace_id().to_owned(),
            task_queue_partition: Some(TaskQueuePartition {
                task_queue: root.task_queue().name().to_owned(),
                task_queue_type: root.task_type(),
                partition_id: Some(PartitionId::NormalPartitionId(id)),
            }),
        };
        match client.force_load_task_queue_partition(request, None).await {
            Ok(response) if response.was_unloaded => {}
            // Shows how many of these calls are wasted.
            Ok(_) => defs::FORCE_LOADED_TASK_QUEUE_PARTITION_UNNECESSARILY_COUNTER
                .with(metrics)
                .record(1),
            Err(error) => tracing::error!(
                task_queue = root.task_queue().name(),
                partition = id,
                %error,
                "failed to load child partition after root partition was loaded"
            ),
        }
    };
    join_all((1..partitions).map(load)).await;
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use futures_util::FutureExt;
    use temporal_common::metrics::Capture;
    use temporal_common::tqid::TaskQueueFamily;
    use temporal_proto::temporal::api::enums::v1::TaskQueueType;
    use temporal_proto::temporal::server::api::matchingservice::v1::ForceLoadTaskQueuePartitionResponse;

    use super::*;
    use crate::error::Error;
    use crate::lock;
    use crate::matcher::tests::TestClient;
    use crate::testing::NoCalls;

    fn partition(id: i64) -> Partition {
        let family = TaskQueueFamily::new("nsid", "tq").unwrap();
        family
            .task_queue(TaskQueueType::Activity)
            .normal_partition(id)
    }

    #[tokio::test]
    async fn root_loads_all_children_even_if_one_fails() {
        let requests = Arc::new(Mutex::new(Vec::new()));
        let seen = requests.clone();
        let client = TestClient {
            force_load: Some(Box::new(move |request, _| {
                let partition = request.task_queue_partition.clone().unwrap();
                lock(&seen).push(request);
                let result = match partition.partition_id {
                    Some(PartitionId::NormalPartitionId(1)) => Err(Error::unavailable("moving")),
                    Some(PartitionId::NormalPartitionId(id)) => {
                        Ok(ForceLoadTaskQueuePartitionResponse {
                            was_unloaded: id == 2,
                        })
                    }
                    other => panic!("unexpected {other:?}"),
                };
                async { result }.boxed()
            })),
            ..TestClient::default()
        };
        let capture = Arc::new(Capture::default());
        load_children(&partition(0), 4, &client, &capture.handler()).await;

        let children: Vec<_> = lock(&requests)
            .iter()
            .map(|r| {
                let proto = r.task_queue_partition.as_ref().unwrap();
                Partition::from_partition_proto(proto, &r.namespace_id).key()
            })
            .collect();
        assert_eq!(children, [1, 2, 3].map(|id| partition(id).key()));
        let total = capture.named("force_loaded_task_queue_partitions_count");
        assert_eq!(total.len(), 1);
        let wasted = capture.named("force_loaded_task_queue_partition_unnecessarily_count");
        assert_eq!(wasted.len(), 1);
    }

    #[tokio::test]
    async fn only_roots_with_children_load_others() {
        let metrics = Arc::new(Capture::default()).handler();
        load_children(&partition(2), 4, &NoCalls, &metrics).await;
        load_children(&partition(0), 1, &NoCalls, &metrics).await;
    }
}
