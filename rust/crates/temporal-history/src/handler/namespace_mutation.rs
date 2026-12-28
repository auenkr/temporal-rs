use super::HistoryHandler;
use crate::error::{Error, Result};
use prost::Message;
use temporal_persistence::manager::metadata::SYSTEM_NAMESPACE_ID;
use temporal_proto::temporal::server::{
    api::{enums::v1::NamespaceOperation, replication::v1::NamespaceTaskAttributes},
    chasm::lib::namespacereplication::proto::v1::{
        NamespaceMutation, TriggerNamespaceMutationRequest, TriggerNamespaceMutationResponse,
        namespace_replication_service_server::NamespaceReplicationService,
    },
};
use tonic::{Request, Response, Status};

fn validate(req: &TriggerNamespaceMutationRequest) -> Result<&NamespaceMutation> {
    let invalid = Error::invalid_argument;
    let mutation = req
        .mutation
        .as_ref()
        .ok_or_else(|| invalid("mutation is required"))?;
    if !mutation.is_global_namespace {
        return Err(invalid("mutation.is_global_namespace must be true"));
    }
    if mutation.replicate_only && mutation.shadow {
        return Err(invalid(
            "mutation.replicate_only and mutation.shadow are mutually exclusive",
        ));
    }
    if mutation.replicate_only && mutation.operation() != NamespaceOperation::Update {
        return Err(invalid(
            "mutation.replicate_only requires an update operation",
        ));
    }
    if mutation.shadow {
        if mutation.shadow_legacy_task_payload.is_empty() {
            return Err(invalid("mutation.shadow_legacy_task_payload is required"));
        }
        NamespaceTaskAttributes::decode(mutation.shadow_legacy_task_payload.clone()).map_err(|_| {
            invalid("decode mutation.shadow_legacy_task_payload: proto: cannot parse invalid wire-format data")
        })?;
    }
    if req.namespace_id.is_empty() {
        return Err(invalid("namespace_id is required"));
    }
    if req.system_namespace_id.is_empty() {
        return Err(invalid("system_namespace_id is required"));
    }
    if req.system_namespace_id != SYSTEM_NAMESPACE_ID {
        return Err(invalid(
            "system_namespace_id must be the Temporal system namespace ID",
        ));
    }
    if req.business_id.is_empty() {
        return Err(invalid("business_id is required"));
    }
    let detail = mutation
        .namespace_detail
        .as_ref()
        .ok_or_else(|| invalid("mutation.namespace_detail is required"))?;
    let info = detail
        .info
        .as_ref()
        .ok_or_else(|| invalid("mutation.namespace_detail.info is required"))?;
    if detail.config.is_none() {
        return Err(invalid("mutation.namespace_detail.config is required"));
    }
    if detail.replication_config.is_none() {
        return Err(invalid(
            "mutation.namespace_detail.replication_config is required",
        ));
    }
    if info.id.is_empty() {
        return Err(invalid("mutation.namespace_detail.info.id is required"));
    }
    if req.namespace_id != info.id {
        return Err(invalid(
            "namespace_id must match mutation.namespace_detail.info.id",
        ));
    }
    if mutation.operation() == NamespaceOperation::Unspecified {
        return Err(invalid("mutation.operation must be create or update"));
    }
    Ok(mutation)
}

#[tonic::async_trait]
impl NamespaceReplicationService for HistoryHandler {
    async fn trigger_namespace_mutation(
        &self,
        request: Request<TriggerNamespaceMutationRequest>,
    ) -> std::result::Result<Response<TriggerNamespaceMutationResponse>, Status> {
        let req = request.into_inner();
        let mutation = validate(&req).map_err(|err| self.status(err))?;
        if !mutation.peer_cells.is_empty() {
            return Err(Status::unimplemented("namespace mutation peer fan-out"));
        }
        let engine = self
            .engine(&req.system_namespace_id, &req.business_id)
            .await
            .map_err(|err| self.status(err))?;
        let api = engine
            .workflows()
            .ok_or_else(|| Status::unavailable("History engine unavailable"))?;
        api.apply_namespace_mutation(&self.metadata, &req.business_id, mutation)
            .await
            .map_err(|err| self.status(err))?;
        Ok(Response::new(TriggerNamespaceMutationResponse {}))
    }
}
