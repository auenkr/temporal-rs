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
                    self.gateway.tls_pool.forward(
                        owner,
                        tls,
                        &authority,
                        &path,
                        headers,
                        self.body.clone(),
                    ),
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

use axum::{
    body::{Body, to_bytes},
    http::uri::Authority,
};
use hyper_util::{
    client::legacy::{Client, connect::HttpConnector},
    rt::{TokioExecutor, TokioTimer},
};
type TlsClient = Client<hyper_rustls::HttpsConnector<HttpConnector>, Body>;

#[derive(Default)]
pub(in crate::services::frontend::http_api) struct TlsPool(
    std::sync::Mutex<std::collections::BTreeMap<String, (Authority, TlsClient)>>,
);

impl TlsPool {
    // Replace the cluster pool on address changes. The SNI override never
    // changes the destination, and no lock is held during network operations.
    fn client(
        &self,
        owner: &str,
        authority: &Authority,
        tls: temporal_rpc::tls::ClientSide,
    ) -> Result<TlsClient> {
        let mut pools = self.0.lock().map_err(|_| forwarding_failed())?;
        if let Some((address, client)) = pools.get(owner)
            && address == authority
        {
            return Ok(client.clone());
        }
        let mut config = Arc::unwrap_or_clone(tls.config);
        config.alpn_protocols.clear();
        let mut connector = hyper_rustls::HttpsConnectorBuilder::new()
            .with_tls_config(config)
            .https_only();
        if let Some(name) = tls.server_name {
            connector =
                connector.with_server_name_resolver(hyper_rustls::FixedServerNameResolver::new(
                    name.try_into().map_err(|_| forwarding_failed())?,
                ));
        }
        let client = Client::builder(TokioExecutor::new())
            .timer(TokioTimer::new())
            .pool_timer(TokioTimer::new())
            .pool_idle_timeout(Duration::from_secs(90))
            .pool_max_idle_per_host(100)
            .http2_keep_alive_interval(Duration::from_secs(15))
            .http2_keep_alive_timeout(Duration::from_secs(5))
            .build(connector.enable_http1().enable_http2().build());
        pools.insert(owner.to_owned(), (authority.clone(), client.clone()));
        Ok(client)
    }

    async fn forward(
        &self,
        owner: &str,
        tls: temporal_rpc::tls::ClientSide,
        authority: &Authority,
        path: &str,
        headers: HeaderMap,
        body: Bytes,
    ) -> Result<Response> {
        let client = self.client(owner, authority, tls)?;
        let mut request = axum::http::Request::post(format!("https://{authority}{path}"))
            .body(Body::from(body))
            .map_err(|_| forwarding_failed())?;
        *request.headers_mut() = headers;
        let (mut parts, body) = client
            .request(request)
            .await
            .map_err(|_| forwarding_failed())?
            .into_parts();
        strip_transport_headers(&mut parts.headers);
        let bytes = to_bytes(Body::new(body), 4 * 1024 * 1024)
            .await
            .map_err(|_| forwarding_failed())?;
        Ok(Response::from_parts(parts, Body::from(bytes)))
    }
}
