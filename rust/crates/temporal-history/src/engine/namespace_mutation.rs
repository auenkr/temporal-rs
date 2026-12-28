use super::*;
use crate::time::to_proto_timestamp;
use temporal_chasm::type_id::generate_type_id;
use temporal_persistence::{
    Stored,
    manager::metadata::{MetadataManager, Namespace, SYSTEM_NAMESPACE_ID},
    types::GetNamespaceRequest,
};
use temporal_proto::temporal::{
    api::enums::v1::EventType,
    server::{
        api::enums::v1::NamespaceOperation,
        chasm::lib::namespacereplication::proto::v1::{
            ComponentStatus, LocalApplyOutcome, LocalApplyStatus, NamespaceMutation,
            NamespaceMutationState,
        },
    },
};

impl WorkflowApi {
    pub(crate) async fn apply_namespace_mutation(
        &self,
        metadata: &MetadataManager,
        business: &str,
        mutation: &NamespaceMutation,
    ) -> Result<()> {
        let archetype = generate_type_id("namespacereplication.namespacereplication");
        let shard = self.shard()?;
        let (pointer, mut lease, write) = self
            .lock_component(SYSTEM_NAMESPACE_ID, business, true, archetype)
            .await?;
        let state = lease.state().expect("loaded namespace mutation");
        let mut component = if matches!(write, Write::Create { .. }) {
            let component = Stored::new(NamespaceMutationState {
                mutation: Some(mutation.clone()),
                status: ComponentStatus::Running.into(),
                local_apply: Some(LocalApplyStatus {
                    outcome: LocalApplyOutcome::Pending.into(),
                    ..Default::default()
                }),
                started_at: Some(to_proto_timestamp(state.now())),
                ..Default::default()
            });
            state.attach_request_id(business, EventType::WorkflowExecutionStarted, 0);
            state.store_namespace_mutation(archetype, &component)?;
            lease = lease
                .persist(
                    shard.as_ref(),
                    write,
                    TransactionPolicy::Active,
                    None,
                    WriteEffects::default(),
                )
                .await?;
            component
        } else {
            let component = state.namespace_mutation()?;
            if component.mutation.as_ref() != Some(mutation) {
                return Err(Error::invalid_argument(
                    "namespace mutation business ID reused",
                ));
            }
            if component.status() == ComponentStatus::Completed {
                lease.release()?;
                return pointer.release();
            }
            if component.status() != ComponentStatus::Running || state.root_archetype() != archetype
            {
                return Err(Error::internal("unexpected namespace mutation state"));
            }
            component
        };
        if !mutation.shadow && !mutation.replicate_only {
            apply_local(metadata, mutation).await?;
        }
        let state = lease.state().expect("persisted namespace mutation");
        component.status = ComponentStatus::Completed.into();
        component.local_apply = Some(LocalApplyStatus {
            outcome: if mutation.shadow {
                LocalApplyOutcome::SkippedShadow
            } else {
                LocalApplyOutcome::Committed
            }
            .into(),
            resolved_at: Some(to_proto_timestamp(state.now())),
            ..Default::default()
        });
        state.store_namespace_mutation(archetype, &component)?;
        self.persist_update(&shard, lease).await?;
        pointer.release()
    }
}

async fn apply_local(metadata: &MetadataManager, mutation: &NamespaceMutation) -> Result<()> {
    let detail = mutation
        .namespace_detail
        .as_ref()
        .expect("validated detail");
    let namespace = Namespace {
        detail: Stored::new(detail.clone()),
        is_global: true,
        notification_version: mutation.expected_version,
    };
    let result = match mutation.operation() {
        NamespaceOperation::Create => metadata.create_namespace(&namespace.detail, true).await,
        NamespaceOperation::Update => metadata.update_namespace(&namespace).await,
        NamespaceOperation::Unspecified => {
            return Err(Error::invalid_argument("invalid operation"));
        }
    };
    if let Err(error) = result {
        if mutation.operation() == NamespaceOperation::Update
            && metadata.get_metadata().await? <= mutation.expected_version
        {
            return Err(error.into());
        }
        let current = metadata
            .get_namespace(&GetNamespaceRequest {
                id: detail.info.as_ref().expect("validated info").id.clone(),
                name: String::new(),
            })
            .await;
        if !current.is_ok_and(|row| row.is_global && *row.detail == *detail) {
            return Err(error.into());
        }
    }
    Ok(())
}
