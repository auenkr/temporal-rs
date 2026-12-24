//! The concurrency service, which the history hosts serve besides the history service. A limiter
//! belongs to a shard like a workflow with its key as workflow ID. Port of what Go generates in
//! `chasm/lib/flowcontrol/gen/flowcontrolpb/v1/concurrency_client.pb.go`.

use temporal_proto::temporal::server::chasm::lib::flowcontrol::proto::v1::concurrency_service_server::ConcurrencyService;
use temporal_proto::temporal::server::chasm::lib::flowcontrol::proto::v1::{
    ConcurrencyServiceBatchRequest as BatchRequest,
    ConcurrencyServiceBatchResponse as BatchResponse, ConcurrencyServiceWaitRequest as WaitRequest,
    ConcurrencyServiceWaitResponse as WaitResponse,
};
use tonic::{Request, Response, Status};

use crate::call::Limit;
use crate::history::RoutedHistoryClient;
use crate::metered::Metered;
use crate::retryable::Retryable;

macro_rules! method {
    ($name:literal) => {
        concat!(
            "/temporal.server.chasm.lib.flowcontrol.proto.v1.ConcurrencyService/",
            $name
        )
    };
}

#[tonic::async_trait]
impl ConcurrencyService for RoutedHistoryClient {
    async fn batch(
        &self,
        request: Request<BatchRequest>,
    ) -> Result<Response<BatchResponse>, Status> {
        let limiter = request.get_ref();
        let shard = self.workflow_shard(&limiter.namespace_id, &limiter.key);
        self.unary(method!("Batch"), shard, request, Limit::Default)
            .await
    }

    async fn wait(&self, request: Request<WaitRequest>) -> Result<Response<WaitResponse>, Status> {
        let limiter = request.get_ref();
        let shard = self.workflow_shard(&limiter.namespace_id, &limiter.key);
        self.unary(method!("Wait"), shard, request, Limit::Default)
            .await
    }
}

#[tonic::async_trait]
impl<S: ConcurrencyService + ?Sized> ConcurrencyService for Metered<S> {
    async fn batch(
        &self,
        request: Request<BatchRequest>,
    ) -> Result<Response<BatchResponse>, Status> {
        let recording = self.start("ConcurrencyService.Batch", request.metadata());
        recording.finish(self.inner.batch(request).await)
    }

    async fn wait(&self, request: Request<WaitRequest>) -> Result<Response<WaitResponse>, Status> {
        let recording = self.start("ConcurrencyService.Wait", request.metadata());
        recording.finish(self.inner.wait(request).await)
    }
}

#[tonic::async_trait]
impl<S: ConcurrencyService + ?Sized> ConcurrencyService for Retryable<S> {
    async fn batch(
        &self,
        request: Request<BatchRequest>,
    ) -> Result<Response<BatchResponse>, Status> {
        self.run(false, request, |request| self.inner.batch(request))
            .await
    }

    async fn wait(&self, request: Request<WaitRequest>) -> Result<Response<WaitResponse>, Status> {
        self.run(false, request, |request| self.inner.wait(request))
            .await
    }
}
