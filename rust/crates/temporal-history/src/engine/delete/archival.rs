use temporal_common::archival::ArchiveRequest;
use temporal_dynamicconfig::keys::{
    DISABLE_FETCH_RELOCATABLE_ATTRIBUTES_FROM_VISIBILITY,
    ENABLE_VISIBILITY_ARCHIVAL_RECORD_DEDUPLICATION,
};
use temporal_persistence::archival::{HistoryProvider, VisibilityProvider};
use temporal_persistence::manager::ExecutionManager;
use temporal_persistence_visibility_manager::{GetWorkflowExecutionRequest, VisibilityManager};
use temporal_proto::temporal::api::common::v1::{Memo, SearchAttributes};
use temporal_proto::temporal::api::enums::v1::ArchivalState;
use temporal_proto::temporal::server::api::archiver::v1::VisibilityRecord;

use crate::time::{Duration, Time, sub, time_value, to_proto_duration, to_proto_timestamp};

use super::{
    Error, MutableState, Result, Settings, WorkflowApi, WorkflowExecutionState, WorkflowKey,
};

#[cfg(test)]
mod tests;

impl WorkflowApi {
    pub fn with_visibility_provider(mut self, provider: VisibilityProvider) -> Self {
        self.visibility_provider = Some(provider);
        self
    }

    pub fn with_history_provider(mut self, provider: HistoryProvider) -> Self {
        self.history_provider = Some(provider);
        self
    }
}

#[derive(Clone, PartialEq)]
pub(super) struct ArchivePlan {
    namespace: String,
    history_uri: Option<String>,
    visibility: Option<(String, VisibilityRecord)>,
    deduplicate: bool,
    branch: Vec<u8>,
    version: i64,
    next_event_id: i64,
    record_version: i64,
}

impl ArchivePlan {
    pub(super) async fn capture(
        api: &WorkflowApi,
        state: &MutableState,
        settings: &Settings,
        close: Time,
        manager: Option<&dyn VisibilityManager>,
    ) -> Result<Self> {
        if state.execution_state().state() != WorkflowExecutionState::Completed {
            return Err(Error::unavailable("run no longer closed during archival"));
        }
        let namespace = state.namespace();
        let history = namespace.history_archival();
        let history_uri = (settings.history_archival_configured
            && history.state == ArchivalState::Enabled)
            .then_some(history.uri);
        let target = namespace.visibility_archival();
        let visibility = if settings.visibility_archival_configured
            && target.state == ArchivalState::Enabled
        {
            let info = state.execution_info();
            let key = state.workflow_key();
            let (memo, attributes) = if !info.relocatable_attributes_removed {
                (
                    Some(Memo {
                        fields: info.memo.clone(),
                    }),
                    SearchAttributes {
                        indexed_fields: info.search_attributes.clone(),
                    },
                )
            } else if DISABLE_FETCH_RELOCATABLE_ATTRIBUTES_FROM_VISIBILITY
                .get(&api.dynamic)
                .value(namespace.name())
            {
                (None, SearchAttributes::default())
            } else {
                let request = GetWorkflowExecutionRequest {
                    namespace_id: key.namespace_id.clone(),
                    namespace: namespace.name().into(),
                    workflow_id: key.workflow_id.clone(),
                    run_id: key.run_id.clone(),
                };
                let stored = manager
                    .ok_or_else(|| Error::unavailable("missing visibility manager"))?
                    .get_workflow_execution(&request)
                    .await
                    .map_err(|error| Error::unavailable(format!("visibility archival: {error}")))?;
                (stored.memo, stored.search_attributes.unwrap_or_default())
            };
            let types = match &api.search {
                Some(search) => Some(search.translator.types().await?),
                None => None,
            };
            let (values, error) = temporal_searchattribute::stringify(&attributes, types.as_ref());
            if let Some(error) = error {
                return Err(Error::unavailable(format!("visibility archival: {error}")));
            }
            let duration = info
                .execution_time
                .as_ref()
                .map_or(Duration::ZERO, |time| sub(close, time_value(Some(time))));
            let record = VisibilityRecord {
                namespace_id: key.namespace_id,
                namespace: namespace.name().into(),
                workflow_id: key.workflow_id,
                run_id: key.run_id,
                workflow_type_name: info.workflow_type_name.clone(),
                start_time: state.execution_state().start_time,
                execution_time: info.execution_time,
                close_time: Some(to_proto_timestamp(close)),
                execution_duration: Some(to_proto_duration(duration)),
                status: state.execution_state().status,
                history_length: state.next_event_id() - 1,
                memo,
                search_attributes: values,
                history_archival_uri: history_uri.clone().unwrap_or_default(),
            };
            Some((target.uri, record))
        } else {
            None
        };
        if history_uri.is_none() && visibility.is_none() {
            return Err(Error::unavailable("archive targets changed"));
        }
        Ok(Self {
            namespace: namespace.name().into(),
            history_uri,
            visibility,
            deduplicate: ENABLE_VISIBILITY_ARCHIVAL_RECORD_DEDUPLICATION
                .get(&api.dynamic)
                .value(namespace.name()),
            branch: state.current_branch_token()?.to_vec(),
            version: state.close_version()?,
            next_event_id: state.next_event_id(),
            record_version: state.update_condition().1,
        })
    }

    pub(super) async fn write(
        &self,
        provider: Option<&HistoryProvider>,
        visibility_provider: Option<&VisibilityProvider>,
        manager: &ExecutionManager,
        shard_id: i32,
        key: &WorkflowKey,
    ) -> Result<()> {
        if let Some(uri) = &self.history_uri {
            let provider = provider.ok_or(Error::NotPorted("history archival provider"))?;
            let request = ArchiveRequest {
                namespace: &self.namespace,
                namespace_id: &key.namespace_id,
                workflow_id: &key.workflow_id,
                run_id: &key.run_id,
                close_failover_version: self.version,
                next_event_id: self.next_event_id,
            };
            provider
                .archive(uri, manager, &request, shard_id, self.branch.clone(), 250)
                .await
                .map_err(|error| Error::unavailable(format!("history archival: {error}")))?;
        }
        if let Some((uri, record)) = &self.visibility {
            visibility_provider
                .ok_or(Error::NotPorted("visibility archival"))?
                .archive_with_deduplication(uri, record.clone(), self.deduplicate)
                .await
                .map_err(|error| Error::unavailable(format!("visibility archival: {error}")))?;
        }
        Ok(())
    }

    pub(super) fn revalidate(&self, current: Self) -> Result<()> {
        if *self != current {
            return Err(Error::unavailable("closed run changed during archival"));
        }
        Ok(())
    }
}
