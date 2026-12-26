//! Public documents from the same API revision as the Go Frontend.
use super::Gateway;
use axum::{
    body::Bytes,
    http::{HeaderMap, Method, StatusCode},
    response::{IntoResponse, Response},
};
use flate2::read::GzDecoder;
use std::{io::Read, sync::OnceLock};
use temporal_frontend::configs::quotas::{OPENAPI_V2, OPENAPI_V3};
use tonic::metadata::MetadataMap;

static V2: OnceLock<Option<Bytes>> = OnceLock::new();
static V3: OnceLock<Option<Bytes>> = OnceLock::new();

pub(super) fn serve(
    gateway: &Gateway,
    method: &Method,
    path: &str,
    headers: &HeaderMap,
) -> Option<Response> {
    if method != Method::GET {
        return None;
    }
    // Go registers PathPrefix against the encoded path, ignoring query options.
    let (api, cache, compressed): (_, _, &[u8]) = if path.starts_with("/swagger.json") {
        (
            OPENAPI_V2,
            &V2,
            include_bytes!("../../../../openapi/swagger.json.gz"),
        )
    } else if path.starts_with("/openapi.yaml") {
        (
            OPENAPI_V3,
            &V3,
            include_bytes!("../../../../openapi/openapi.yaml.gz"),
        )
    } else {
        return None;
    };
    if !gateway
        .chain
        .allow_openapi(api, &MetadataMap::from_headers(headers.clone()))
    {
        return Some(StatusCode::TOO_MANY_REQUESTS.into_response());
    }
    let body = cache.get_or_init(|| {
        let mut bytes = Vec::new();
        GzDecoder::new(compressed).read_to_end(&mut bytes).ok()?;
        Some(Bytes::from(bytes))
    });
    // Go's net/http sniffs both documents as UTF-8 text.
    Some(match body {
        Some(bytes) => (
            [("content-type", "text/plain; charset=utf-8")],
            bytes.clone(),
        )
            .into_response(),
        None => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    })
}
