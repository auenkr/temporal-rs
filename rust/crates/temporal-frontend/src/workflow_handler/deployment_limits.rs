//! DescribeWorkerDeployment and DescribeWorkerDeploymentVersion share a namespace budget.
use std::sync::Arc;

use chrono::Utc;
use temporal_common::{
    error::ServiceError,
    quotas::{
        DynamicRateLimiter, ForRequests, MapRequestRateLimiter, RateBurstFn, Request,
        RequestRateLimiter,
        calculator::{MemberCounter, cluster_aware_quota},
    },
};
use temporal_dynamicconfig::{Collection, keys};
use temporal_proto::temporal::api::enums::v1::{ResourceExhaustedCause, ResourceExhaustedScope};

use super::WorkflowHandler;

pub(super) fn limiter(
    config: &Arc<Collection>,
    members: Arc<dyn MemberCounter>,
) -> MapRequestRateLimiter<String> {
    let quota = keys::FRONTEND_GLOBAL_WORKER_DEPLOYMENT_READ_RPS.get(config);
    let burst = keys::FRONTEND_GLOBAL_WORKER_DEPLOYMENT_READ_BURST_RATIO.get(config);
    MapRequestRateLimiter::per_caller(move |request| {
        let members = members.clone();
        let quota = quota.clone();
        let burst = burst.clone();
        let limits = RateBurstFn::for_namespace(
            &request.caller,
            move |ns| cluster_aware_quota(Some(members.as_ref()), 0, quota.value(ns)),
            move |ns| burst.value(ns),
        );
        Arc::new(ForRequests(DynamicRateLimiter::new(limits)))
    })
}

impl WorkflowHandler {
    pub fn with_deployment_members(
        mut self,
        config: &Arc<Collection>,
        members: Arc<dyn MemberCounter>,
    ) -> Self {
        self.deployment_reads = limiter(config, members);
        self
    }

    pub(super) fn check_deployment_read(
        &self,
        namespace: &str,
        api: &str,
    ) -> Result<(), ServiceError> {
        let request = Request {
            caller: namespace.to_owned(),
            api: api.to_owned(),
            tokens: 1,
            ..Default::default()
        };
        if self.deployment_reads.allow(Utc::now(), &request) {
            return Ok(());
        }
        Err(ServiceError::resource_exhausted(
            ResourceExhaustedCause::RpsLimit,
            ResourceExhaustedScope::Namespace,
            format!("Worker Deployment Read API rate limit exceeded for namespace {namespace:?}"),
        ))
    }
}

#[test]
fn deployment_reads_share_the_namespace_burst_across_methods() {
    use temporal_dynamicconfig::Value;
    let config = crate::chain::testing::config(&[
        (
            keys::FRONTEND_GLOBAL_WORKER_DEPLOYMENT_READ_RPS.key(),
            Value::from(2),
        ),
        (
            keys::FRONTEND_GLOBAL_WORKER_DEPLOYMENT_READ_BURST_RATIO.key(),
            Value::from(1.0),
        ),
    ]);
    let reads = limiter(&config, Arc::new(|| 2));
    let now = Utc::now();
    let mut request = Request {
        caller: "one".into(),
        api: "DescribeWorkerDeployment".into(),
        tokens: 1,
        ..Default::default()
    };
    assert!(reads.allow(now, &request));
    request.api = "DescribeWorkerDeploymentVersion".into();
    assert!(!reads.allow(now, &request));
    request.caller = "two".into();
    assert!(reads.allow(now, &request));
}
