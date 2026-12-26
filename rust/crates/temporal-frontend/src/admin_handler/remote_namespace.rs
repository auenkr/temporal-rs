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
        let client = self.verified_peer(&context, &name).await?;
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

    async fn verified_peer(
        &self,
        context: &Context,
        name: &str,
    ) -> Result<Arc<dyn temporal_client::AdminClient>, Status> {
        let quoted = quote(name);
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
        let peer = clusters.get(name).ok_or_else(|| {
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
        let client = peers.clients.admin(name)?;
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
        Ok(client)
    }
}

impl AdminHandler {
    pub(super) async fn apply_remote_cluster_namespace_repair(
        &self,
        ctx: Context,
        req: ApplyRemoteClusterNamespaceRepairRequest,
    ) -> Result<ApplyRemoteClusterNamespaceRepairResponse, Status> {
        if req.cluster_name.is_empty() {
            return Err(ServiceError::invalid_argument("cluster name is required").into());
        }
        let mutation = req
            .mutation
            .ok_or_else(|| ServiceError::invalid_argument("mutation is required"))?;
        if mutation.shadow {
            return Err(ServiceError::invalid_argument("shadow mutations are not relayed").into());
        }
        if !mutation.attribution.as_ref().is_some_and(|a| a.origin == 1) {
            return Err(ServiceError::invalid_argument(
                "only operator-repair mutations are relayed",
            )
            .into());
        }
        // The default repair policy allows all namespaces. The peer also validates attribution.
        let peer = self.verified_peer(&ctx, &req.cluster_name).await?;
        let response = peer
            .apply_namespace_mutation(ctx.call(mutation))
            .await?
            .into_inner();
        Ok(ApplyRemoteClusterNamespaceRepairResponse {
            cluster_name: req.cluster_name,
            response: Some(response),
        })
    }

    pub(super) async fn apply_namespace_mutation(
        &self,
        _: Context,
        req: ApplyNamespaceMutationRequest,
    ) -> Result<ApplyNamespaceMutationResponse, Status> {
        use apply_namespace_mutation_response::Outcome;
        use prost::Message;
        use temporal_namespace_store::replication::ApplyOutcome;
        use temporal_proto::temporal::server::api::replication::v1::NamespaceTaskAttributes;
        let invalid = |msg: &str| Status::from(ServiceError::invalid_argument(msg.to_owned()));
        let attribution = req.attribution.unwrap_or_default();
        let repair = match attribution.origin {
            0 if !attribution.repair_id.is_empty() || !attribution.reason.is_empty() => {
                return Err(invalid("namespace mutation attribution origin is required"));
            }
            0 => false,
            1 if req.shadow => return Err(invalid("operator repair cannot use shadow apply")),
            1 if attribution.repair_id.is_empty() || attribution.reason.is_empty() => {
                return Err(invalid(
                    "operator repair attribution requires repair_id and reason",
                ));
            }
            1 => true,
            _ => return Err(invalid("unknown namespace mutation attribution origin")),
        };
        if !self
            .remote
            .as_ref()
            .is_some_and(|p| p.clusters.is_global_namespace_enabled())
        {
            return Err(ServiceError::failed_precondition(
                "global namespace replication is disabled on this cluster",
            )
            .into());
        }
        if req.removed_peer && req.shadow {
            return Err(invalid(
                "removed_peer is only valid for authoritative updates",
            ));
        }
        if req.namespace_task_payload.is_empty() {
            return Err(invalid("namespace_task_payload is required"));
        }
        let legacy = if req.shadow {
            if req.shadow_legacy_task_payload.is_empty() {
                return Err(invalid("shadow_legacy_task_payload is required"));
            }
            Some(shadow_task(
                &req.shadow_legacy_task_payload,
                "shadow_legacy_task_payload",
            )?)
        } else {
            None
        };
        let task =
            NamespaceTaskAttributes::decode(&req.namespace_task_payload[..]).map_err(|_| {
                invalid(
                    "decode namespace_task_payload: proto: cannot parse invalid wire-format data",
                )
            })?;
        if !req.target_cluster.is_empty() && req.target_cluster != self.parts.current_cluster {
            return Err(ServiceError::failed_precondition(format!(
                "namespace mutation addressed to cluster {} reached cluster {}",
                quote(&req.target_cluster),
                quote(&self.parts.current_cluster)
            ))
            .into());
        }
        let outcome = if let Some(reference) = legacy {
            if reference == shadow_task(&req.namespace_task_payload, "namespace_task_payload")? {
                Outcome::ShadowMatch
            } else {
                Outcome::ShadowMismatch
            }
        } else {
            let executor = self
                .namespace_executor
                .as_ref()
                .ok_or_else(|| Status::unavailable("namespace executor unavailable"))?;
            let mut delay = 20;
            loop {
                match executor
                    .apply_mutation(&task, repair, req.removed_peer)
                    .await
                {
                    Err(e) if e.code() == tonic::Code::Unavailable && delay <= 40 => {
                        tokio::time::sleep(std::time::Duration::from_millis(delay)).await;
                        delay *= 2;
                    }
                    Err(e) => return Err(e.into()),
                    Ok(value) => {
                        break match value {
                            ApplyOutcome::Created => Outcome::Created,
                            ApplyOutcome::Applied => Outcome::Applied,
                            ApplyOutcome::Duplicate => Outcome::Duplicate,
                            ApplyOutcome::NoOpStale => Outcome::NoOpStale,
                            ApplyOutcome::NotAdmitted => Outcome::NotAdmitted,
                        };
                    }
                }
            }
        };
        Ok(ApplyNamespaceMutationResponse {
            outcome: outcome as i32,
        })
    }
}

// Generated prost messages discard unknown fields. Shadow comparison must
// detect fields lost by a converter even when this receiver predates them.
fn shadow_task(bytes: &[u8], field: &str) -> Result<prost_reflect::DynamicMessage, Status> {
    use prost_reflect::{DescriptorPool, DynamicMessage, MessageDescriptor};
    use std::sync::LazyLock;
    static TASK: LazyLock<Option<MessageDescriptor>> = LazyLock::new(|| {
        DescriptorPool::decode(temporal_proto::FILE_DESCRIPTOR_SET)
            .ok()?
            .get_message_by_name("temporal.server.api.replication.v1.NamespaceTaskAttributes")
    });
    let descriptor = TASK
        .as_ref()
        .ok_or_else(|| Status::internal("namespace task descriptor unavailable"))?;
    DynamicMessage::decode(descriptor.clone(), bytes).map_err(|_| {
        ServiceError::invalid_argument(format!(
            "decode {field}: proto: cannot parse invalid wire-format data"
        ))
        .into()
    })
}
