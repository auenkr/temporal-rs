//! Preserve the deadline status of a History query when its caller is still listening.

use std::task::{Context, Poll};

use futures_util::future::{BoxFuture, Either};
use http::{Request, Response};
use tonic::Status;
use tonic::body::Body;
use tower::{Layer, Service};

const QUERY: &str = "/temporal.server.api.historyservice.v1.HistoryService/QueryWorkflow";

#[derive(Clone, Copy)]
pub struct QueryTimeoutLayer;

impl<S> Layer<S> for QueryTimeoutLayer {
    type Service = QueryTimeout<S>;

    fn layer(&self, inner: S) -> Self::Service {
        QueryTimeout(inner)
    }
}

#[derive(Clone)]
pub struct QueryTimeout<S>(S);

impl<S, B> Service<Request<Body>> for QueryTimeout<S>
where
    S: Service<Request<Body>, Response = Response<B>>,
    S::Future: Send + 'static,
    B: Default,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = Either<S::Future, BoxFuture<'static, Result<Self::Response, Self::Error>>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.0.poll_ready(cx)
    }

    fn call(&mut self, request: Request<Body>) -> Self::Future {
        let timeout = request
            .headers()
            .get("grpc-timeout")
            .filter(|_| request.uri().path() == QUERY)
            .and_then(|v| v.to_str().ok())
            .and_then(crate::inbound::parse_timeout);
        let Some(timeout) = timeout else {
            return Either::Left(self.0.call(request));
        };
        // Tonic starts its outer timer after Service::call and polls the inner
        // future first. Arm at receipt with the same budget so local expiry
        // yields DeadlineExceeded before tonic synthesizes Cancelled.
        let deadline = tokio::time::Instant::now() + timeout.to_std();
        let response = tokio::time::timeout_at(deadline, self.0.call(request));
        Either::Right(Box::pin(async move {
            match response.await {
                Ok(result) => result,
                Err(_) => Ok(Status::deadline_exceeded("context deadline exceeded").into_http()),
            }
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::convert::Infallible;
    use tower::{ServiceExt, service_fn};

    #[tokio::test]
    async fn only_local_query_expiry_becomes_deadline_exceeded() {
        let pending = service_fn(|_: Request<Body>| {
            std::future::pending::<Result<Response<Body>, Infallible>>()
        });
        let request = |path: &str| {
            Request::post(path)
                .header("grpc-timeout", "0m")
                .body(Body::empty())
                .unwrap()
        };
        let layer = QueryTimeoutLayer;
        let expired = layer.layer(pending).oneshot(request(QUERY)).await.unwrap();
        assert_eq!(expired.headers()["grpc-status"], "4");
        let cancelled = service_fn(|_: Request<Body>| async {
            Ok::<Response<Body>, Infallible>(Status::cancelled("Timeout expired").into_http())
        });
        let reply = layer
            .layer(cancelled)
            .oneshot(request(QUERY))
            .await
            .unwrap();
        assert_eq!(reply.headers()["grpc-status"], "1");
        for request in [
            request("/other.Service/QueryWorkflow"),
            Request::post(QUERY).body(Body::empty()).unwrap(),
        ] {
            let future = layer.layer(pending).call(request);
            assert!(matches!(future, Either::Left(_)));
        }
    }
}
