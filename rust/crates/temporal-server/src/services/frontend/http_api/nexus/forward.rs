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
        // Never downgrade a peer that requires a TLS identity to plain HTTP.
        if shared
            .tls
            .remote_cluster_client(host)
            .map_err(|_| forwarding_failed())?
            .is_some()
        {
            return Err(forwarding_failed());
        }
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
        let mut remote = self
            .gateway
            .forwarding
            .post(format!("http://{authority}{path}"))
            .headers(headers)
            .body(self.body.clone())
            .send()
            .await
            .map_err(|_| forwarding_failed())?;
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
