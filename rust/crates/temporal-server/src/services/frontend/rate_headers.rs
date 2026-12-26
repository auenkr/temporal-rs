//! Go calls grpc.SetHeader for the exhaustion cause and scope. Tonic's unary errors
//! use a single trailers-only response, which makes grpc-go expose both as trailers.

use axum::{body::Body, http::HeaderMap, response::Response};
use http_body_util::BodyExt;
use temporal_frontend::chain::{RESOURCE_EXHAUSTED_CAUSE, RESOURCE_EXHAUSTED_SCOPE};
use tonic::Status;

/// Keep the quota metadata in initial headers and send the original encoded gRPC
/// status separately, preserving the typed failure for clients decoding details.
pub(super) async fn split_status(mut response: Response) -> Response {
    let headers = response.headers_mut();
    if !headers.contains_key(RESOURCE_EXHAUSTED_CAUSE)
        || !headers.contains_key(RESOURCE_EXHAUSTED_SCOPE)
        || !headers.get(Status::GRPC_STATUS).is_some_and(|v| v == "8")
    {
        return response;
    }
    let mut trailers = HeaderMap::new();
    for name in [
        Status::GRPC_STATUS,
        Status::GRPC_MESSAGE,
        Status::GRPC_STATUS_DETAILS,
    ] {
        if let Some(value) = headers.remove(&name) {
            trailers.insert(name, value);
        }
    }
    response.map(|body| Body::new(body.with_trailers(std::future::ready(Some(Ok(trailers))))))
}
