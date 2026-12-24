//! Placement and SDK options of namespace workers (`service/worker/pernamespaceworker.go`).

use temporal_common::primitives::PER_NS_WORKER_TASK_QUEUE;
use temporal_dynamicconfig::keys::SdkWorkerOptions;
use temporal_membership::{HostInfo, ServiceResolver};
use temporal_namespace::Namespace;
use temporal_proto::temporal::api::enums::v1::NamespaceState;

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum AllocationError {
    #[error("invalid dynamic configuration")]
    InvalidConfiguration,
    #[error("Not enough hosts to serve the request")]
    InsufficientHosts,
}

/// Passed to every registered component as TotalWorkers and Multiplicity.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Allocation {
    pub total: i64,
    pub local: i64,
}

impl Allocation {
    pub fn resolve(
        count: i64,
        namespace_id: &str,
        local: &HostInfo,
        resolver: &dyn ServiceResolver,
    ) -> Result<Self, AllocationError> {
        let n = usize::try_from(count).map_err(|_| AllocationError::InvalidConfiguration)?;
        if n == 0 {
            return Ok(Self::default());
        }
        Self::from_hosts(count, local.address(), &resolver.lookup_n(namespace_id, n))
    }

    /// Go repeats the ordered owners and takes the first `count` entries. Counting whole
    /// repetitions and the remaining prefix avoids building an array as large as the setting.
    pub fn from_hosts(
        count: i64,
        local: &str,
        hosts: &[HostInfo],
    ) -> Result<Self, AllocationError> {
        if count < 0 {
            return Err(AllocationError::InvalidConfiguration);
        }
        if count == 0 {
            return Ok(Self::default());
        }
        if hosts.is_empty() {
            return Err(AllocationError::InsufficientHosts);
        }
        let size = hosts.len() as i64;
        let local = hosts
            .iter()
            .enumerate()
            .filter(|(_, host)| host.address() == local)
            .map(|(i, _)| count / size + i64::from((i as i64) < count % size))
            .sum();
        Ok(Self {
            total: count,
            local,
        })
    }
}

pub fn eligible(namespace: &Namespace, cluster: &str) -> bool {
    !matches!(
        namespace.state(),
        NamespaceState::Deleted | NamespaceState::SoftDeleted
    ) && namespace.is_active_in(cluster)
}

/// Settings supplied to a Go-compatible SDK runtime. Only the options copied by
/// `startWorker` participate. Rate limits remain per worker even on a host with several slots.
#[derive(Clone, Debug, PartialEq)]
pub struct WorkerPlan {
    pub namespace: String,
    pub task_queue: &'static str,
    pub allocation: Allocation,
    pub options: SdkWorkerOptions,
}

impl WorkerPlan {
    pub fn new(
        namespace: &str,
        hostname: &str,
        allocation: Allocation,
        configured: &SdkWorkerOptions,
    ) -> Option<Self> {
        let n = allocation.local;
        if n <= 0 {
            return None;
        }
        let executions = |value: i64| if value == 0 { 1000_i64 } else { value }.wrapping_mul(n);
        let pollers = |value: i64| value.max(2).wrapping_mul(n);
        let options = SdkWorkerOptions {
            identity: format!("temporal-system@{hostname}@{namespace}"),
            max_concurrent_activity_execution_size: executions(
                configured.max_concurrent_activity_execution_size,
            ),
            max_concurrent_local_activity_execution_size: executions(
                configured.max_concurrent_local_activity_execution_size,
            ),
            max_concurrent_workflow_task_execution_size: executions(
                configured.max_concurrent_workflow_task_execution_size,
            ),
            max_concurrent_activity_task_pollers: pollers(
                configured.max_concurrent_activity_task_pollers,
            ),
            max_concurrent_workflow_task_pollers: pollers(
                configured.max_concurrent_workflow_task_pollers,
            ),
            worker_activities_per_second: configured.worker_activities_per_second,
            worker_local_activities_per_second: configured.worker_local_activities_per_second,
            sticky_schedule_to_start_timeout: configured.sticky_schedule_to_start_timeout,
            ..Default::default()
        };
        Some(Self {
            namespace: namespace.into(),
            task_queue: PER_NS_WORKER_TASK_QUEUE,
            allocation,
            options,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scales_only_concurrency_and_respects_sdk_poller_minimum() {
        let settings = SdkWorkerOptions {
            max_concurrent_workflow_task_pollers: 1,
            max_concurrent_activity_task_pollers: 5,
            max_concurrent_activity_execution_size: 10,
            worker_activities_per_second: 12.5,
            ..Default::default()
        };
        let allocation = Allocation { total: 8, local: 3 };
        let plan = WorkerPlan::new("ns", "host", allocation, &settings).unwrap();
        assert_eq!(plan.options.identity, "temporal-system@host@ns");
        assert_eq!(plan.options.max_concurrent_workflow_task_pollers, 6);
        assert_eq!(plan.options.max_concurrent_activity_task_pollers, 15);
        assert_eq!(plan.options.max_concurrent_activity_execution_size, 30);
        assert_eq!(
            plan.options.max_concurrent_local_activity_execution_size,
            3000
        );
        assert_eq!(plan.options.worker_activities_per_second, 12.5);
        assert!(WorkerPlan::new("ns", "host", Allocation::default(), &settings).is_none());
    }

    #[test]
    fn empty_ring_only_matters_for_positive_counts() {
        assert_eq!(
            Allocation::from_hosts(-1, "a", &[]),
            Err(AllocationError::InvalidConfiguration)
        );
        assert_eq!(
            Allocation::from_hosts(0, "a", &[]),
            Ok(Allocation::default())
        );
        assert_eq!(
            Allocation::from_hosts(1, "a", &[]),
            Err(AllocationError::InsufficientHosts)
        );
    }
}
