//! Single requests to a connection.

use std::marker::PhantomData;
use std::sync::Arc;
use std::time::Duration;

use prost::Message;
use temporal_common::headers;
use temporal_rpc::client::{Connection, MAX_RECEIVE_MESSAGE_SIZE};
use tokio::time::Instant;
use tonic::client::Grpc;
use tonic::codec::{Codec, EncodeBuf, Encoder};
use tonic::codegen::http::uri::PathAndQuery;
use tonic::metadata::MetadataMap;
use tonic::{Extensions, Request, Response, Status};
use tonic_prost::ProstDecoder;

use crate::Timeouts;

const TIMEOUT_HEADER: &str = "grpc-timeout";
/// Only a backstop for requests that carry the state of a workflow to another cluster. Callers set the
/// real limit.
const STATE_SYNC_TIMEOUT: Duration = Duration::from_secs(600);

/// The default time limit of a method.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Limit {
    Default,
    Long,
    StateSync,
    Unlimited,
}

impl Timeouts {
    pub(crate) fn of(&self, limit: Limit) -> Option<Duration> {
        match limit {
            Limit::Default => Some(self.default),
            Limit::Long => Some(self.long),
            Limit::StateSync => Some(STATE_SYNC_TIMEOUT),
            Limit::Unlimited => None,
        }
    }
}

/// A request that can be sent more than once.
pub(crate) struct Call<T> {
    pub metadata: MetadataMap,
    /// Shared with the transport, so that sending a large message again needs no copy.
    pub message: Arc<T>,
    /// When the caller stops waiting.
    pub deadline: Option<Instant>,
}

impl<T> Call<T> {
    pub fn new(request: Request<T>) -> Self {
        let (mut metadata, _, message) = request.into_parts();
        Self {
            deadline: take_deadline(&mut metadata),
            metadata,
            message: Arc::new(message),
        }
    }
}

/// Removes the time limit from the metadata, because later attempts have less time.
pub(crate) fn take_deadline(metadata: &mut MetadataMap) -> Option<Instant> {
    let timeout = parse_timeout(&headers::get(metadata, TIMEOUT_HEADER));
    metadata.remove(TIMEOUT_HEADER);
    Instant::now().checked_add(timeout?)
}

fn parse_timeout(value: &str) -> Option<Duration> {
    let (digits, unit) = value.split_at_checked(value.len().checked_sub(1)?)?;
    if digits.is_empty() || digits.len() > 8 || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let count: u64 = digits.parse().ok()?;
    Some(match unit {
        "H" => Duration::from_secs(count * 3600),
        "M" => Duration::from_secs(count * 60),
        "S" => Duration::from_secs(count),
        "m" => Duration::from_millis(count),
        "u" => Duration::from_micros(count),
        "n" => Duration::from_nanos(count),
        _ => return None,
    })
}

pub(crate) fn expired() -> Status {
    Status::deadline_exceeded("context deadline exceeded")
}

/// Fails if the caller does not wait anymore.
pub(crate) fn check_deadline(deadline: Option<Instant>) -> Result<(), Status> {
    match deadline {
        Some(deadline) if deadline <= Instant::now() => Err(expired()),
        _ => Ok(()),
    }
}

/// Calls a method, such as `/package.Service/Method`.
pub(crate) async fn unary<T, R>(
    connection: &Connection,
    method: &'static str,
    call: &Call<T>,
    timeout: Option<Duration>,
) -> Result<Response<R>, Status>
where
    T: Message + 'static,
    R: Message + Default + 'static,
{
    let now = Instant::now();
    let limit = timeout.and_then(|timeout| now.checked_add(timeout));
    let deadline = match (call.deadline, limit) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    };
    check_deadline(deadline)?;
    let mut request = Request::from_parts(
        call.metadata.clone(),
        Extensions::default(),
        call.message.clone(),
    );
    if let Some(deadline) = deadline {
        request.set_timeout(deadline.saturating_duration_since(now));
    }
    let mut grpc = client(connection);
    let send = async {
        grpc.ready().await?;
        let path = PathAndQuery::from_static(method);
        grpc.unary(request, path, SharedCodec(PhantomData)).await
    };
    match deadline {
        Some(deadline) => tokio::time::timeout_at(deadline, send)
            .await
            .unwrap_or_else(|_| Err(expired())),
        None => send.await,
    }
}

pub(crate) fn client(connection: &Connection) -> Grpc<Connection> {
    Grpc::new(connection.clone()).max_decoding_message_size(MAX_RECEIVE_MESSAGE_SIZE)
}

/// Like `ProstCodec`, for shared messages.
struct SharedCodec<T, R>(PhantomData<fn(T) -> R>);

struct SharedEncoder<T>(PhantomData<fn(T)>);

impl<T, R> Codec for SharedCodec<T, R>
where
    T: Message + 'static,
    R: Message + Default + 'static,
{
    type Encode = Arc<T>;
    type Decode = R;
    type Encoder = SharedEncoder<T>;
    type Decoder = ProstDecoder<R>;

    fn encoder(&mut self) -> Self::Encoder {
        SharedEncoder(PhantomData)
    }

    fn decoder(&mut self) -> Self::Decoder {
        ProstDecoder::default()
    }
}

impl<T: Message> Encoder for SharedEncoder<T> {
    type Item = Arc<T>;
    type Error = Status;

    fn encode(&mut self, message: Arc<T>, buffer: &mut EncodeBuf<'_>) -> Result<(), Status> {
        message
            .encode(buffer)
            .map_err(|error| Status::internal(format!("cannot encode the request: {error}")))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn timeouts() {
        for (value, expected) in [
            ("1H", Some(Duration::from_secs(3600))),
            ("2M", Some(Duration::from_secs(120))),
            ("3S", Some(Duration::from_secs(3))),
            ("4m", Some(Duration::from_millis(4))),
            ("5u", Some(Duration::from_micros(5))),
            ("99999999n", Some(Duration::from_nanos(99_999_999))),
            ("", None),
            ("S", None),
            ("5", None),
            ("5x", None),
            ("-5S", None),
            ("123456789S", None),
        ] {
            assert_eq!(parse_timeout(value), expected, "{value}");
        }
    }
}
