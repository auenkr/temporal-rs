//! Forward only to the namespace owner's configured Frontend. Preserve Nexus
//! payloads and repeated links, including on non-success responses.
use super::*;

fn inactive() -> Error {
    Error(
        StatusCode::SERVICE_UNAVAILABLE,
        "cluster inactive".into(),
        None,
    )
}

fn forwarding_failed() -> Error {
    Error(
        StatusCode::INTERNAL_SERVER_ERROR,
        "request forwarding failed".into(),
        None,
    )
}

// Once a destination has been selected, the Nexus HTTP library hides
// transport errors, including certificate details, behind an untyped 500.
fn transport_failure() -> Response {
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        [("content-type", "application/json")],
        r#"{"message":"internal server error"}"#,
    )
        .into_response()
}

fn strip_transport_headers(headers: &mut HeaderMap) {
    let extra: Vec<_> = headers
        .get_all("connection")
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|s| s.split(','))
        .filter_map(|s| axum::http::HeaderName::from_bytes(s.trim().as_bytes()).ok())
        .collect();
    for key in extra {
        headers.remove(key);
    }
    for key in [
        "host",
        "content-length",
        "connection",
        "keep-alive",
        "proxy-authenticate",
        "proxy-authorization",
        "te",
        "trailer",
        "transfer-encoding",
        "upgrade",
    ] {
        headers.remove(key);
    }
}

impl Call<'_> {
    pub(super) async fn forward(
        &self,
        name: &str,
        global: bool,
        owner: &str,
        mut path: String,
    ) -> Result<Response> {
        use temporal_common::go::strconv::parse_bool;
        let shared = &self.gateway.shared;
        if !global
            || parse_bool(self.header("xdc-redirection")) == Some(false)
            || parse_bool(self.header("xdc-redirection-api")) == Some(true)
            || !keys::ENABLE_NAMESPACE_NOT_ACTIVE_AUTO_FORWARDING
                .get(&shared.dynamic_config)
                .value(name)
        {
            return Err(inactive());
        }
        let clusters = shared.cluster.all_cluster_info();
        let remote = clusters
            .get(owner)
            .filter(|c| c.enabled)
            .ok_or_else(forwarding_failed)?;
        let authority = remote
            .http_address
            .parse::<axum::http::uri::Authority>()
            .map_err(|_| forwarding_failed())?;
        if authority.port_u16().is_none() || authority.as_str().contains('@') {
            return Err(forwarding_failed());
        }
        let host = authority
            .host()
            .trim_start_matches('[')
            .trim_end_matches(']');
        let tls = shared
            .tls
            .remote_cluster_client(host)
            .map_err(|_| forwarding_failed())?;
        if let Some(query) = self.uri.query() {
            path.push('?');
            path.push_str(query);
        }
        let mut headers = self.headers.clone();
        strip_transport_headers(&mut headers);
        headers.insert(
            "xdc-redirection-api",
            axum::http::HeaderValue::from_static("true"),
        );
        headers.insert(
            "xdc-redirection-source-cell",
            shared
                .cluster
                .current_cluster_name()
                .parse()
                .map_err(|_| internal())?,
        );
        if let Some(tls) = tls {
            return Ok(
                match tokio::time::timeout(
                    Duration::from_secs(60),
                    forward_tls(tls, &authority, &path, headers, self.body.clone()),
                )
                .await
                {
                    Ok(Ok(response)) => response,
                    _ => transport_failure(),
                },
            );
        }
        let Ok(mut remote) = self
            .gateway
            .forwarding
            .post(format!("http://{authority}{path}"))
            .headers(headers)
            .body(self.body.clone())
            .send()
            .await
        else {
            return Ok(transport_failure());
        };
        let mut headers = std::mem::take(remote.headers_mut());
        strip_transport_headers(&mut headers);
        let mut body = Vec::new();
        while let Some(chunk) = remote.chunk().await.map_err(|_| forwarding_failed())? {
            if body.len() + chunk.len() > 4 * 1024 * 1024 {
                return Err(forwarding_failed());
            }
            body.extend_from_slice(&chunk);
        }
        // A Vec response would synthesize application/octet-stream even on empty 202s.
        let mut response = Response::new(axum::body::Body::from(body));
        *response.status_mut() = remote.status();
        *response.headers_mut() = headers;
        Ok(response)
    }
}

// Connect to the cluster metadata address. The TLS server-name override
// controls identity verification and SNI only, never the destination.
async fn forward_tls(
    mut tls: temporal_rpc::tls::ClientSide,
    authority: &axum::http::uri::Authority,
    path: &str,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response> {
    use axum::body::Body;
    use hyper::client::conn::{http1, http2};
    use hyper_util::rt::{TokioExecutor, TokioIo};
    let tcp = tokio::net::TcpStream::connect(authority.as_str())
        .await
        .map_err(|_| forwarding_failed())?;
    // Retain the RPC provider's verifier and client identity, but allow
    // HTTP/1.1 on gateways that don't advertise HTTP/2.
    Arc::make_mut(&mut tls.config).alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    let stream = tls
        .connect(authority.host(), tcp)
        .await
        .map_err(|_| forwarding_failed())?;
    let h2 = stream.get_ref().1.alpn_protocol() == Some(b"h2");
    let io = TokioIo::new(stream);
    let mut request = axum::http::Request::post(path)
        .body(Body::from(body))
        .map_err(|_| forwarding_failed())?;
    *request.headers_mut() = headers;
    if h2 {
        *request.uri_mut() = format!("https://{authority}{path}")
            .parse()
            .map_err(|_| forwarding_failed())?;
        *request.version_mut() = hyper::Version::HTTP_2;
        let (mut sender, connection) = http2::handshake(TokioExecutor::new(), io)
            .await
            .map_err(|_| forwarding_failed())?;
        return drive(connection, sender.send_request(request)).await;
    }
    request.headers_mut().insert(
        "host",
        authority
            .as_str()
            .parse()
            .map_err(|_| forwarding_failed())?,
    );
    let (mut sender, connection) = http1::handshake(io)
        .await
        .map_err(|_| forwarding_failed())?;
    drive(connection, sender.send_request(request)).await
}

// Drive the transport for the lifetime of this call, including body reads.
async fn drive(
    connection: impl Future<Output = std::result::Result<(), hyper::Error>>,
    response: impl Future<
        Output = std::result::Result<hyper::Response<hyper::body::Incoming>, hyper::Error>,
    >,
) -> Result<Response> {
    use axum::body::{Body, to_bytes};
    let exchange = async {
        let response = response.await.map_err(|_| forwarding_failed())?;
        let (mut parts, body) = response.into_parts();
        strip_transport_headers(&mut parts.headers);
        let bytes = to_bytes(Body::new(body), 4 * 1024 * 1024)
            .await
            .map_err(|_| forwarding_failed())?;
        Ok(Response::from_parts(parts, Body::from(bytes)))
    };
    tokio::pin!(exchange);
    tokio::select! {
        result = &mut exchange => result,
        _ = connection => exchange.await,
    }
}
