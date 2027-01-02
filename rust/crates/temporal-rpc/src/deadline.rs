//! Keeps the deadline of each request for the code that handles it
//! ([`temporal_common::deadline`]).

use std::task::{Context, Poll};

use futures_util::future::{BoxFuture, Either};
use http::{Request, Response};
use tonic::body::Body;
use tower::{Layer, Service};

#[derive(Clone, Copy)]
pub struct DeadlineLayer;

impl<S> Layer<S> for DeadlineLayer {
    type Service = WithDeadline<S>;

    fn layer(&self, inner: S) -> Self::Service {
        WithDeadline(inner)
    }
}

/// See [`DeadlineLayer`].
#[derive(Clone)]
pub struct WithDeadline<S>(S);

impl<S, B> Service<Request<Body>> for WithDeadline<S>
where
    S: Service<Request<Body>, Response = Response<B>>,
    S::Future: Send + 'static,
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
            .and_then(|v| v.to_str().ok())
            .and_then(crate::inbound::parse_timeout);
        // An endless timeout is the same as none.
        let deadline = timeout.and_then(|t| tokio::time::Instant::now().checked_add(t.to_std()));
        let response = self.0.call(request);
        match deadline {
            Some(at) => Either::Right(Box::pin(temporal_common::deadline::scope(at, response))),
            None => Either::Left(response),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;
    use std::time::Duration;

    use tower::{ServiceExt, service_fn};

    use super::*;

    #[tokio::test]
    async fn handlers_see_the_rest_of_the_timeout() {
        let handler = service_fn(|_: Request<Body>| async {
            let left = temporal_common::deadline::remaining();
            Ok::<_, Infallible>(Response::new(left))
        });
        let service = DeadlineLayer.layer(handler);
        for (timeout, expected) in [(None, None), (Some("5S"), Some(5)), (Some("bad"), None)] {
            let mut request = Request::post("/any");
            if let Some(timeout) = timeout {
                request = request.header("grpc-timeout", timeout);
            }
            let request = request.body(Body::empty()).unwrap();
            let response = service.clone().oneshot(request).await.unwrap();
            let expected = expected.map(Duration::from_secs);
            let left = response.into_body();
            assert_eq!(left.is_some(), expected.is_some(), "{timeout:?}");
            assert!(left <= expected, "{timeout:?} {left:?}");
        }
    }
}
