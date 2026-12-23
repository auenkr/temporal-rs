use std::net::SocketAddr;

use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};

use crate::{
    Error, ErrorCode, SystemError,
    frame::{Frame, kind},
    message::{Init, PROTOCOL_VERSION, Tracing, read_error, write_error},
};

pub const EPHEMERAL_HOST_PORT: &str = "0.0.0.0:0";
const HOST_PORT: &str = "host_port";
const PROCESS_NAME: &str = "process_name";
const INIT_ID: u32 = 1;

pub trait Stream: AsyncRead + AsyncWrite + Send + Unpin {}
impl<T: AsyncRead + AsyncWrite + Send + Unpin> Stream for T {}

/// What we tell peers about ourselves.
pub struct LocalPeer<'a> {
    pub host_port: &'a str,
    pub process_name: &'a str,
}

impl LocalPeer<'_> {
    fn init(&self) -> Result<Vec<u8>, Error> {
        let params = [
            (HOST_PORT, self.host_port),
            (PROCESS_NAME, self.process_name),
            ("tchannel_language", "rust"),
            ("tchannel_language_version", env!("CARGO_PKG_RUST_VERSION")),
            ("tchannel_version", env!("CARGO_PKG_VERSION")),
        ];
        Init {
            version: PROTOCOL_VERSION,
            params: params.map(|(k, v)| (k.into(), v.into())).into(),
        }
        .write()
    }
}

/// Performs the client side and returns the peer's host:port.
pub async fn outbound<S: Stream + ?Sized>(
    stream: &mut S,
    local: &LocalPeer<'_>,
    remote: SocketAddr,
) -> Result<String, Error> {
    let result = async {
        send(stream, kind::INIT_REQ, INIT_ID, local.init()?).await?;
        let frame = Frame::read(stream).await?;
        let init = expect(&frame, kind::INIT_RES)?;
        if frame.id != INIT_ID {
            let message = format!("init response has id {}, wanted {INIT_ID}", frame.id);
            return Err(Error::Protocol(message));
        }
        if init.version != PROTOCOL_VERSION {
            return Err(unsupported(init.version));
        }
        peer_host_port(&init, remote)
    }
    .await;
    if let Err(err) = &result {
        reject(stream, INIT_ID, err).await;
    }
    result
}

/// Performs the server side up to the response. Returns the peer's host:port and the response, which must be
/// the first frame sent.
pub async fn inbound<S: Stream + ?Sized>(
    stream: &mut S,
    local: &LocalPeer<'_>,
    remote: SocketAddr,
) -> Result<(String, Frame), Error> {
    let mut id = u32::MAX;
    let result = async {
        let frame = Frame::read(stream).await?;
        id = frame.id;
        let init = expect(&frame, kind::INIT_REQ)?;
        if init.version < PROTOCOL_VERSION {
            return Err(unsupported(init.version));
        }
        let host_port = peer_host_port(&init, remote)?;
        Ok((host_port, Frame::new(kind::INIT_RES, id, local.init()?)))
    }
    .await;
    if let Err(err) = &result {
        reject(stream, id, err).await;
    }
    result
}

async fn send<S: Stream + ?Sized>(
    stream: &mut S,
    kind: u8,
    id: u32,
    payload: Vec<u8>,
) -> Result<(), Error> {
    Frame::new(kind, id, payload).write(stream).await?;
    Ok(stream.flush().await?)
}

async fn reject<S: Stream + ?Sized>(stream: &mut S, id: u32, err: &Error) {
    let code = match err {
        Error::Io(_) => ErrorCode::Network,
        Error::System(err) => err.code,
        _ => ErrorCode::Protocol,
    };
    let err = SystemError::new(code, err.to_string());
    let payload = write_error(&err, Tracing::default());
    // The connection is given up either way.
    let _ = send(stream, kind::ERROR, id, payload).await;
    let _ = stream.shutdown().await;
}

fn expect(frame: &Frame, kind: u8) -> Result<Init, Error> {
    if frame.kind == kind {
        return Init::read(&frame.payload);
    }
    if frame.kind == kind::ERROR {
        return Err(read_error(&frame.payload)?.into());
    }
    Err(Error::Protocol(format!(
        "expected message type {kind:#x}, got {:#x}",
        frame.kind
    )))
}

fn unsupported(got: u16) -> Error {
    Error::Protocol(format!(
        "unsupported protocol version {got} from peer, expected {PROTOCOL_VERSION}"
    ))
}

fn peer_host_port(init: &Init, remote: SocketAddr) -> Result<String, Error> {
    let required = |name| {
        init.param(name)
            .ok_or_else(|| Error::Protocol(format!("header {name} is required")))
    };
    required(PROCESS_NAME)?;
    let host_port = required(HOST_PORT)?;
    Ok(if is_ephemeral(host_port) {
        remote.to_string()
    } else {
        host_port.to_owned()
    })
}

pub fn is_ephemeral(host_port: &str) -> bool {
    host_port.is_empty() || host_port.ends_with(":0")
}
