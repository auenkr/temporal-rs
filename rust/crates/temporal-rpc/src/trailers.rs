//! Sends [`Baggage`] to the caller in the trailers of a response, in the same form as Go.

use std::collections::HashMap;
use std::sync::Arc;
use std::task::{Context, Poll};

use http::{HeaderMap, HeaderName, HeaderValue, Request, Response};
use http_body_util::BodyExt;
use prost::Message;
use temporal_common::baggage::{Baggage, WORKFLOW_TASK_QUEUE, WORKFLOW_TYPE, scope, sync_scope};
use temporal_proto::temporal::server::api::{
    contextpropagation::v1::ContextMetadata, metrics::v1::Baggage as Counters,
};
use tonic::body::Body;
use tonic::codegen::{Body as HttpBody, Bytes, StdError};
use tonic::metadata::{BinaryMetadataValue, MetadataMap};
use tower::{Layer, Service};

const COUNTERS: &str = "metrics-trailer-bin";
const METADATA: &str = "contextmetadata-bin";
/// For readers and writers of older versions, with one trailer for every key.
const METADATA_PREFIX: &str = "contextmetadata-";
/// Older versions use these without the prefix.
const UNPREFIXED: [&str; 2] = [WORKFLOW_TYPE, WORKFLOW_TASK_QUEUE];

fn is_response_end(headers: &HeaderMap) -> bool {
    headers.contains_key("grpc-status")
}

/// Streams have no baggage in Go.
fn is_streaming(path: &str) -> bool {
    path.ends_with("/StreamWorkflowReplicationMessages")
        || path == "/grpc.health.v1.Health/Watch"
        || path.starts_with("/grpc.reflection.")
}

fn insert_binary(trailers: &mut HeaderMap, name: &'static str, value: &[u8]) {
    let value = BinaryMetadataValue::from_bytes(value);
    if let Ok(value) = HeaderValue::from_bytes(value.as_encoded_bytes()) {
        trailers.insert(HeaderName::from_static(name), value);
    }
}

pub(crate) fn write(baggage: &Baggage, trailers: &mut HeaderMap) {
    let counters = Counters {
        counters_int: baggage.counters().into_iter().collect(),
    };
    insert_binary(trailers, COUNTERS, &counters.encode_to_vec());
    for (name, value) in baggage.trailers() {
        insert_binary(trailers, name, &value);
    }

    let entries = baggage.all_metadata();
    if entries.is_empty() {
        return;
    }
    for (key, value) in &entries {
        // Line breaks and other control characters are only in the binary form.
        let Ok(value) = HeaderValue::from_bytes(value.as_bytes()) else {
            continue;
        };
        if let Ok(name) = HeaderName::try_from(format!("{METADATA_PREFIX}{key}")) {
            trailers.insert(name, value.clone());
        }
        if let Some(name) = UNPREFIXED.iter().find(|name| *name == key) {
            trailers.insert(HeaderName::from_static(name), value);
        }
    }
    let all = ContextMetadata {
        entries: entries.into_iter().collect(),
    };
    insert_binary(trailers, METADATA, &all.encode_to_vec());
}

fn decode<T: Message + Default>(trailers: &MetadataMap, name: &'static str) -> Vec<T> {
    let decode = |value: &BinaryMetadataValue| {
        let bytes = value.to_bytes().map_err(|e| e.to_string())?;
        T::decode(bytes).map_err(|e| e.to_string())
    };
    let values = trailers.get_all_bin(name);
    values
        .iter()
        .filter_map(|value| {
            decode(value)
                .inspect_err(|error| tracing::error!(error, name, "invalid trailer"))
                .ok()
        })
        .collect()
}

pub(crate) fn read(baggage: &Baggage, trailers: &HeaderMap) {
    let binary = MetadataMap::from_headers(
        trailers
            .iter()
            .filter(|(name, _)| *name == COUNTERS || *name == METADATA)
            .map(|(name, value)| (name.clone(), value.clone()))
            .collect(),
    );
    for counters in decode::<Counters>(&binary, COUNTERS) {
        for (name, value) in counters.counters_int {
            baggage.add_counter(&name, value);
        }
    }
    if let Some(all) = decode::<ContextMetadata>(&binary, METADATA).first() {
        for (key, value) in &all.entries {
            baggage.set_metadata(key, value);
        }
        return;
    }
    let mut old = HashMap::new();
    for (name, value) in trailers {
        let name = name.as_str();
        let value = String::from_utf8_lossy(value.as_bytes());
        match name.strip_prefix(METADATA_PREFIX) {
            _ if name == METADATA => {}
            Some(key) => {
                old.insert(key, value);
            }
            None if UNPREFIXED.contains(&name) => {
                old.entry(name).or_insert(value);
            }
            None => {}
        }
    }
    for (key, value) in old {
        baggage.set_metadata(key, &value);
    }
}

/// Adds what the server of `response` sent to `baggage`.
pub(crate) fn receive(baggage: Arc<Baggage>, response: Response<Body>) -> Response<Body> {
    // An error without a message has its trailers in the headers.
    if is_response_end(response.headers()) {
        read(&baggage, response.headers());
        return response;
    }
    response.map(|body| {
        Body::new(body.map_frame(move |frame| {
            if let Some(trailers) = frame.trailers_ref() {
                read(&baggage, trailers);
            }
            frame
        }))
    })
}

/// Runs handlers with a new [`Baggage`] and sends it to the caller. For the history and matching
/// services; the frontend sends none unless told so in its configuration.
#[derive(Clone, Copy, Debug, Default)]
pub struct BaggageLayer;

impl<S> Layer<S> for BaggageLayer {
    type Service = WithBaggage<S>;

    fn layer(&self, inner: S) -> WithBaggage<S> {
        WithBaggage(inner)
    }
}

/// See [`BaggageLayer`].
#[derive(Clone, Debug)]
pub struct WithBaggage<S>(S);

impl<S, B> Service<Request<Body>> for WithBaggage<S>
where
    S: Service<Request<Body>, Response = Response<B>>,
    S::Future: Send + 'static,
    B: HttpBody<Data = Bytes> + Send + 'static,
    B::Error: Into<StdError>,
{
    type Response = Response<Body>;
    type Error = S::Error;
    type Future = crate::client::BoxFuture<Result<Response<Body>, S::Error>>;

    fn poll_ready(&mut self, context: &mut Context<'_>) -> Poll<Result<(), S::Error>> {
        self.0.poll_ready(context)
    }

    fn call(&mut self, request: Request<Body>) -> Self::Future {
        if is_streaming(request.uri().path()) {
            let response = self.0.call(request);
            return Box::pin(async { Ok(response.await?.map(Body::new)) });
        }
        let baggage = Arc::new(Baggage::default());
        let response = sync_scope(baggage.clone(), || self.0.call(request));
        Box::pin(async move {
            let mut response = scope(baggage.clone(), response).await?;
            if is_response_end(response.headers()) {
                write(&baggage, response.headers_mut());
                return Ok(response.map(Body::new));
            }
            Ok(response.map(|body| {
                Body::new(body.map_frame(move |mut frame| {
                    if let Some(trailers) = frame.trailers_mut() {
                        write(&baggage, trailers);
                    }
                    frame
                }))
            }))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sent(entries: &[(&str, &str)]) -> HeaderMap {
        let baggage = Baggage::default();
        baggage.add_counter("latency", 7);
        for (key, value) in entries {
            baggage.set_metadata(key, value);
        }
        let mut trailers = HeaderMap::new();
        write(&baggage, &mut trailers);
        trailers
    }

    #[test]
    fn survives_the_trailers() {
        let entries = [(WORKFLOW_TYPE, "a\nb"), (WORKFLOW_TASK_QUEUE, "ä")];
        let trailers = sent(&entries);
        assert!(!trailers.contains_key(WORKFLOW_TYPE));
        assert_eq!(trailers[WORKFLOW_TASK_QUEUE].as_bytes(), "ä".as_bytes());
        let received = Baggage::default();
        received.add_counter("latency", 1);
        read(&received, &trailers);
        assert_eq!(received.counter("latency"), Some(8));
        assert_eq!(received.metadata(WORKFLOW_TYPE).unwrap(), "a\nb");
        assert_eq!(received.metadata(WORKFLOW_TASK_QUEUE).unwrap(), "ä");
    }

    #[test]
    fn reads_the_old_form() {
        let mut trailers = sent(&[("activity-type-5", "a"), (WORKFLOW_TYPE, "b")]);
        for damaged in [None, Some(HeaderValue::from_static("AQ"))] {
            trailers.remove(METADATA);
            if let Some(value) = damaged {
                trailers.insert(METADATA, value);
            }
            let received = Baggage::default();
            read(&received, &trailers);
            assert_eq!(received.all_metadata().len(), 2);
            assert_eq!(received.metadata("activity-type-5").unwrap(), "a");
        }
        // Without entries there is no metadata at all.
        assert_eq!(sent(&[]).len(), 1);
    }

    #[test]
    fn sends_other_trailers() {
        let baggage = Arc::new(Baggage::default());
        sync_scope(baggage.clone(), || {
            temporal_common::baggage::set_trailer("some-bin", vec![1, 2]);
            temporal_common::baggage::set_trailer("empty-bin", vec![]);
        });
        let mut trailers = HeaderMap::new();
        write(&baggage, &mut trailers);
        let trailers = MetadataMap::from_headers(trailers);
        for (name, want) in [("some-bin", &[1, 2][..]), ("empty-bin", &[])] {
            assert_eq!(trailers.get_bin(name).unwrap().to_bytes().unwrap(), want);
        }
    }
}
