//! Deployments of the first version, which worker deployments replaced. Only their errors are left.

use temporal_common::error::ServiceError;
use temporal_proto::temporal::api::workflowservice::v1::*;
use tonic::Status;

use super::{Context, WorkflowHandler};

fn deprecated<T>() -> Result<T, Status> {
    Err(ServiceError::unimplemented(
        "Deployments are deprecated and no longer supported, use Worker Deployments instead",
    )
    .into())
}

macro_rules! deprecated {
    ($($name:ident: $request:ident => $response:ident,)*) => {
        impl WorkflowHandler {
            $(pub(super) async fn $name(
                &self,
                _: Context,
                _: $request,
            ) -> Result<$response, Status> {
                deprecated()
            })*
        }
    };
}

deprecated! {
    describe_deployment: DescribeDeploymentRequest => DescribeDeploymentResponse,
    get_current_deployment: GetCurrentDeploymentRequest => GetCurrentDeploymentResponse,
    get_deployment_reachability: GetDeploymentReachabilityRequest => GetDeploymentReachabilityResponse,
    list_deployments: ListDeploymentsRequest => ListDeploymentsResponse,
    set_current_deployment: SetCurrentDeploymentRequest => SetCurrentDeploymentResponse,
}
