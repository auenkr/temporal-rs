//! Read a replica only after checking the configured peer's identity.
use super::*;
use get_remote_cluster_namespace_request::Selector;
use temporal_namespace::cluster::Metadata;

pub(super) struct Peers {
    clusters: Arc<Metadata>,
    clients: Arc<dyn temporal_client::Bean>,
}

impl AdminHandler {
    pub fn with_remote_clusters(
        mut self,
        clusters: Arc<Metadata>,
        clients: Arc<dyn temporal_client::Bean>,
    ) -> Self {
        self.remote = Some(Peers { clusters, clients });
        self
    }

    pub(super) async fn get_remote_cluster_namespace(
        &self,
        context: Context,
        request: GetRemoteClusterNamespaceRequest,
    ) -> Result<GetRemoteClusterNamespaceResponse, Status> {
        let name = request.cluster_name;
        if name.is_empty() {
            return Err(ServiceError::invalid_argument("cluster name is required").into());
        }
        let attributes = match request.selector {
            Some(Selector::RemoteNamespaceName(n)) if n.is_empty() => {
                return Err(ServiceError::invalid_argument("namespace name is empty").into());
            }
            Some(Selector::RemoteNamespaceId(id)) if id.is_empty() => {
                return Err(ServiceError::invalid_argument("namespace ID is empty").into());
            }
            Some(Selector::RemoteNamespaceName(n)) => Attributes::Namespace(n),
            Some(Selector::RemoteNamespaceId(id)) => Attributes::Id(id),
            None => {
                return Err(ServiceError::invalid_argument(
                    "exactly one of namespace name or ID is required",
                )
                .into());
            }
        };
        let quoted = quote(&name);
        if name == self.parts.current_cluster {
            return Err(ServiceError::invalid_argument(format!(
                "cluster {quoted} is the current cluster; call it directly"
            ))
            .into());
        }
        let peers = self
            .remote
            .as_ref()
            .ok_or_else(|| Status::unavailable("remote cluster clients unavailable"))?;
        let clusters = peers.clusters.all_cluster_info();
        let peer = clusters.get(&name).ok_or_else(|| {
            ServiceError::failed_precondition(format!("unknown remote cluster {quoted}"))
        })?;
        if !peer.enabled {
            return Err(ServiceError::failed_precondition(format!(
                "connection to remote cluster {quoted} is disabled"
            ))
            .into());
        }
        if peer.rpc_address.is_empty() {
            return Err(ServiceError::failed_precondition(format!(
                "remote cluster {quoted} has no frontend address"
            ))
            .into());
        }
        let client = peers.clients.admin(&name)?;
        let described = client
            .describe_cluster(context.call(DescribeClusterRequest::default()))
            .await
            .map_err(|err| {
                if err.code() == tonic::Code::NotFound {
                    Status::unavailable(format!(
                        "describe remote cluster {quoted}: {}",
                        err.message()
                    ))
                } else {
                    err
                }
            })?
            .into_inner();
        if described.cluster_name != name {
            return Err(ServiceError::failed_precondition(format!(
                "remote cluster identity mismatch: expected {quoted}, got {}",
                quote(&described.cluster_name)
            ))
            .into());
        }
        let namespace = client
            .get_namespace(context.call(GetNamespaceRequest {
                attributes: Some(attributes),
            }))
            .await?
            .into_inner();
        Ok(GetRemoteClusterNamespaceResponse {
            cluster_name: name,
            namespace: Some(namespace),
        })
    }
}
