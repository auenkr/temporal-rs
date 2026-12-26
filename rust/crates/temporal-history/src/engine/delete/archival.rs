use temporal_common::archival::ArchiveRequest;
use temporal_persistence::{archival::HistoryProvider, manager::ExecutionManager};
use temporal_proto::temporal::api::enums::v1::ArchivalState;

use super::{
    Error, MutableState, Result, Settings, WorkflowApi, WorkflowExecutionState, WorkflowKey,
};

#[cfg(test)]
mod tests;

impl WorkflowApi {
    pub fn with_history_provider(mut self, provider: HistoryProvider) -> Self {
        self.history_provider = Some(provider);
        self
    }
}

#[derive(Clone, PartialEq)]
pub(super) struct ArchivePlan {
    history_uri: Option<String>,
    visibility: bool,
    branch: Vec<u8>,
    version: i64,
    next_event_id: i64,
    record_version: i64,
}

impl ArchivePlan {
    pub(super) fn capture(state: &MutableState, settings: &Settings) -> Result<Self> {
        if state.execution_state().state() != WorkflowExecutionState::Completed {
            return Err(Error::unavailable("run no longer closed during archival"));
        }
        let namespace = state.namespace();
        let history = namespace.history_archival();
        let history_uri = (settings.history_archival_configured
            && history.state == ArchivalState::Enabled)
            .then_some(history.uri);
        let visibility = settings.visibility_archival_configured
            && namespace.visibility_archival().state == ArchivalState::Enabled;
        if history_uri.is_none() && !visibility {
            return Err(Error::unavailable("archive targets changed"));
        }
        Ok(Self {
            history_uri,
            visibility,
            branch: state.current_branch_token()?.to_vec(),
            version: state.close_version()?,
            next_event_id: state.next_event_id(),
            record_version: state.update_condition().1,
        })
    }

    pub(super) async fn write(
        &self,
        provider: Option<HistoryProvider>,
        manager: &ExecutionManager,
        shard_id: i32,
        key: &WorkflowKey,
    ) -> Result<()> {
        if let Some(uri) = &self.history_uri {
            let provider = provider.ok_or(Error::NotPorted("history archival provider"))?;
            let request = ArchiveRequest {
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
        if self.visibility {
            return Err(Error::NotPorted("visibility archival"));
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
